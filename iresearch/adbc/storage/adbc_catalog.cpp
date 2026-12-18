////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/adbc/storage/adbc_catalog.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/adbc/adbc_scan.hpp"
#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kNoSchema = "main";

bool IsNull(const ArrowArray& array, int64_t row) {
  if (array.null_count == 0 || !array.buffers[0]) {
    return false;
  }
  const auto bit = row + array.offset;
  const auto* validity = static_cast<const uint8_t*>(array.buffers[0]);
  return ((validity[bit / 8] >> (bit % 8)) & 1) == 0;
}

std::string_view Text(const ArrowArray& array, int64_t row) {
  if (IsNull(array, row)) {
    return {};
  }
  const auto* offsets = static_cast<const int32_t*>(array.buffers[1]);
  const auto* data = static_cast<const char*>(array.buffers[2]);
  const auto index = row + array.offset;
  return {data + offsets[index],
          static_cast<size_t>(offsets[index + 1] - offsets[index])};
}

struct Range {
  int64_t begin = 0;
  int64_t end = 0;
};

Range Items(const ArrowArray& list, int64_t row) {
  if (IsNull(list, row)) {
    return {};
  }
  const auto* offsets = static_cast<const int32_t*>(list.buffers[1]);
  const auto index = row + list.offset;
  return {offsets[index], offsets[index + 1]};
}

bool HasFormat(const ArrowSchema* schema, std::string_view format) {
  return schema && absl::NullSafeStringView(schema->format) == format;
}

// The layout the ADBC specification gives the result of GetObjects, as far
// as the names of schemas and tables go.
bool IsObjectsLayout(const ArrowSchema& root, bool tables) {
  if (root.n_children < 2 || !HasFormat(root.children[0], "u") ||
      !HasFormat(root.children[1], "+l") || root.children[1]->n_children != 1) {
    return false;
  }
  const auto* schemas = root.children[1]->children[0];
  if (!HasFormat(schemas, "+s") || schemas->n_children < 2 ||
      !HasFormat(schemas->children[0], "u")) {
    return false;
  }
  if (!tables) {
    return true;
  }
  const auto* list = schemas->children[1];
  if (!HasFormat(list, "+l") || list->n_children != 1) {
    return false;
  }
  const auto* entry = list->children[0];
  return HasFormat(entry, "+s") && entry->n_children >= 1 &&
         HasFormat(entry->children[0], "u");
}

// visit(schema, table) for every table the driver lists, visit(schema, {})
// for every schema when tables is false.
template<typename Visit>
void ForEachObject(AdbcSession& session, const char* catalog,
                   const char* schema, const char* table, bool tables,
                   Visit&& visit) {
  auto& driver = session.Driver();
  if (!driver.ConnectionGetObjects) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver cannot list the database's "
                            "schemas and tables"));
  }
  ArrowArrayStreamWrapper stream;
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(
    driver.ConnectionGetObjects(
      &session.Connection(),
      tables ? ADBC_OBJECT_DEPTH_TABLES : ADBC_OBJECT_DEPTH_DB_SCHEMAS, catalog,
      schema, table, nullptr, nullptr, &stream.arrow_array_stream, &error),
    error, "list the database's objects");
  ArrowSchemaWrapper layout;
  if (stream.arrow_array_stream.get_schema(&stream.arrow_array_stream,
                                           &layout.arrow_schema) != 0 ||
      !IsObjectsLayout(layout.arrow_schema, tables)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver lists the database's objects in "
                            "a layout the ADBC specification does not "
                            "define"));
  }
  for (;;) {
    const auto batch = stream.GetNextChunk();
    const auto& root = batch->arrow_array;
    if (!root.release) {
      return;
    }
    const auto& schema_lists = *root.children[1];
    const auto& schemas = *schema_lists.children[0];
    const auto& schema_names = *schemas.children[0];
    for (int64_t row = 0; row < root.length; ++row) {
      const auto schema_range = Items(schema_lists, row);
      for (auto i = schema_range.begin; i < schema_range.end; ++i) {
        const auto name = Text(schema_names, i + schemas.offset);
        if (!tables) {
          visit(name, std::string_view{});
          continue;
        }
        const auto& table_lists = *schemas.children[1];
        const auto& entries = *table_lists.children[0];
        const auto table_range = Items(table_lists, i + schemas.offset);
        for (auto j = table_range.begin; j < table_range.end; ++j) {
          visit(name, Text(*entries.children[0], j + entries.offset));
        }
      }
    }
  }
}

[[noreturn]] void Unsupported(std::string_view what) {
  throw NotImplementedException("%s is not supported in an ADBC database",
                                std::string{what});
}

}  // namespace

AdbcCatalog::AdbcCatalog(AttachedDatabase& db, AdbcSource source,
                         std::string path, std::string delimiter,
                         size_t pool_size)
  : Catalog{db},
    _pool{std::make_shared<AdbcPool>(std::move(source), pool_size)},
    _path{std::move(path)},
    _delimiter{std::move(delimiter)} {
  std::optional<std::string> current;
  {
    auto session = _pool->Acquire();
    _remote_catalog = session->Option(ADBC_CONNECTION_OPTION_CURRENT_CATALOG);
    current = session->Option(ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA);
  }
  if (_remote_catalog && _remote_catalog->empty()) {
    _remote_catalog.reset();
  }
  const auto names = SchemaNames();
  _no_schemas = absl::c_all_of(
    names, [](const std::string& name) { return name == kNoSchema; });
  _default_schema = kNoSchema;
  if (!_no_schemas) {
    if (current && absl::c_linear_search(names, *current)) {
      _default_schema = *current;
    } else if (absl::c_linear_search(names, "public")) {
      _default_schema = "public";
    } else if (!absl::c_linear_search(names, kNoSchema)) {
      _default_schema = names.front();
    }
  }
}

std::vector<std::string> AdbcCatalog::SchemaNames() {
  {
    absl::MutexLock lock{&_mutex};
    if (_listed) {
      return _names;
    }
  }
  std::vector<std::string> names;
  {
    auto session = _pool->Acquire();
    ForEachObject(
      *session, _remote_catalog ? _remote_catalog->c_str() : nullptr, nullptr,
      nullptr, false, [&](std::string_view schema, std::string_view) {
        auto name = std::string{schema.empty() ? kNoSchema : schema};
        if (!absl::c_linear_search(names, name)) {
          names.push_back(std::move(name));
        }
      });
  }
  if (names.empty()) {
    names.emplace_back(kNoSchema);
  }
  absl::MutexLock lock{&_mutex};
  _names = names;
  _listed = true;
  return names;
}

std::string AdbcCatalog::RemoteSchema(std::string_view schema) const {
  return _no_schemas ? std::string{} : std::string{schema};
}

std::string AdbcCatalog::RemoteName(std::string_view schema,
                                    std::string_view table) const {
  if (_no_schemas) {
    return AdbcQuote(table, _delimiter);
  }
  return absl::StrCat(AdbcQuote(schema, _delimiter), ".",
                      AdbcQuote(table, _delimiter));
}

std::vector<std::string> AdbcCatalog::TableNames(std::string_view schema,
                                                 std::string_view table) {
  const auto remote = RemoteSchema(schema);
  const std::string pattern{table};
  std::vector<std::string> names;
  auto session = _pool->Acquire();
  ForEachObject(*session, _remote_catalog ? _remote_catalog->c_str() : nullptr,
                _no_schemas ? nullptr : remote.c_str(),
                table.empty() ? nullptr : pattern.c_str(), true,
                [&](std::string_view found_schema, std::string_view found) {
                  if ((_no_schemas || found_schema == remote) &&
                      (table.empty() || found == table)) {
                    names.emplace_back(found);
                  }
                });
  return names;
}

void AdbcCatalog::ReadColumns(ClientContext& context, std::string_view schema,
                              std::string_view table, ColumnList& columns) {
  ArrowSchemaWrapper declared;
  ArrowTableSchema layout;
  bool known = false;
  {
    auto session = _pool->Acquire();
    if (auto* read = session->Driver().ConnectionGetTableSchema) {
      const auto remote = RemoteSchema(schema);
      const std::string name{table};
      AdbcError error = ADBC_ERROR_INIT;
      const auto status =
        read(&session->Connection(),
             _remote_catalog ? _remote_catalog->c_str() : nullptr,
             _no_schemas ? nullptr : remote.c_str(), name.c_str(),
             &declared.arrow_schema, &error);
      if (status != ADBC_STATUS_NOT_IMPLEMENTED) {
        AdbcCheck(status, error, "read the columns of ", table);
        known = true;
      } else if (error.release) {
        error.release(&error);
      }
    }
  }
  if (known) {
    ArrowTableFunction::PopulateArrowTableSchema(context, layout,
                                                 declared.arrow_schema);
  } else {
    const auto data = BindAdbcScan(
      context,
      std::make_shared<AdbcScanFactory>(
        _pool, absl::StrCat("SELECT * FROM ", RemoteName(schema, table))));
    for (idx_t i = 0; i < data->all_types.size(); ++i) {
      columns.AddColumn(ColumnDefinition{
        Identifier{data->arrow_table.GetNames()[i]}, data->all_types[i]});
    }
    return;
  }
  const auto& names = layout.GetNames();
  const auto& types = layout.GetTypes();
  for (idx_t i = 0; i < names.size(); ++i) {
    columns.AddColumn(ColumnDefinition{Identifier{names[i]}, types[i]});
  }
}

AdbcSchemaEntry& AdbcCatalog::Schema(std::string_view name) {
  absl::MutexLock lock{&_mutex};
  auto& entry = _schemas[name];
  if (!entry) {
    CreateSchemaInfo info;
    info.SetSchema(Identifier{std::string{name}});
    entry = std::make_unique<AdbcSchemaEntry>(*this, info);
  }
  return *entry;
}

void AdbcCatalog::ClearCache() {
  absl::MutexLock lock{&_mutex};
  _listed = false;
  for (auto& [name, schema] : _schemas) {
    schema->ClearCache();
  }
}

void AdbcCatalog::ScanSchemas(
  ClientContext&, std::function<void(SchemaCatalogEntry&)> callback) {
  for (const auto& name : SchemaNames()) {
    callback(Schema(name));
  }
}

optional_ptr<SchemaCatalogEntry> AdbcCatalog::LookupSchema(
  CatalogTransaction, const EntryLookupInfo& schema_lookup,
  OnEntryNotFound if_not_found) {
  const auto& name = schema_lookup.GetEntryName();
  if (absl::c_linear_search(SchemaNames(), name)) {
    return &Schema(name);
  }
  if (if_not_found == OnEntryNotFound::RETURN_NULL) {
    return nullptr;
  }
  throw BinderException("Schema with name \"%s\" not found", name);
}

optional_ptr<CatalogEntry> AdbcCatalog::CreateSchema(CatalogTransaction,
                                                     CreateSchemaInfo&) {
  Unsupported("CREATE SCHEMA");
}

void AdbcCatalog::DropSchema(ClientContext&, DropInfo&) {
  Unsupported("DROP SCHEMA");
}

PhysicalOperator& AdbcCatalog::PlanDelete(ClientContext&,
                                          PhysicalPlanGenerator&,
                                          LogicalDelete&, PhysicalOperator&) {
  Unsupported("DELETE");
}

PhysicalOperator& AdbcCatalog::PlanUpdate(ClientContext&,
                                          PhysicalPlanGenerator&,
                                          LogicalUpdate&, PhysicalOperator&) {
  Unsupported("UPDATE");
}

PhysicalOperator& AdbcCatalog::PlanMergeInto(ClientContext&,
                                             PhysicalPlanGenerator&,
                                             LogicalMergeInto&,
                                             PhysicalOperator&) {
  Unsupported("MERGE INTO");
}

std::unique_ptr<LogicalOperator> AdbcCatalog::BindCreateIndex(
  Binder&, CreateStatement&, TableCatalogEntry&,
  std::unique_ptr<LogicalOperator>) {
  Unsupported("CREATE INDEX");
}

DatabaseSize AdbcCatalog::GetDatabaseSize(ClientContext&) { return {}; }

}  // namespace duckdb
