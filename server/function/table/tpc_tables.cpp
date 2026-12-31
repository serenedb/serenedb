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

#include "server/function/table/tpc_tables.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <limits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/view.hpp"
#include "server/parser/statement/create.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

const Value& ArgumentOf(const Identifier& name, const Value& value) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Cannot use NULL as argument for ", name));
  }
  return value;
}

QualifiedName WrittenPlace(const catalog::Lookup& lookup, const Value* database,
                           const Value* schema) {
  QualifiedName written;
  if (schema) {
    auto parts = QualifiedName::SplitParts(StringValue::Get(*schema));
    if (!parts) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                      ERR_MSG("invalid name syntax"));
    }
    const auto named = QualifiedName::SchemaFromParts(std::move(*parts));
    written.temporary = named.temporary;
    written.place = named.place;
    written.schema = named.name;
  }
  if (!database) {
    return written;
  }
  written.place = QualifiedName::Parse(StringValue::Get(*database)).name;
  if (!schema) {
    auto path = lookup.SchemasOnPath(false);
    if (path.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                      ERR_MSG("no schema has been selected to create in"));
    }
    written.schema = std::move(path.front().name);
  }
  return written;
}

QualifiedName PlaceOf(const catalog::Lookup& lookup,
                      const catalog::CreateTarget& target) {
  if (target.server) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot generate tables on server \"",
                            target.server->header.name, "\""));
  }
  QualifiedName place;
  const auto& view = lookup.View();
  const auto& schema = view.Find(target.schema);
  const auto& database =
    view.Find(schema ? view.PlaceOf(*schema) : catalog::Oid{0});
  if (database) {
    place.schema = schema->header.name;
    place.place = database->header.name;
  } else {
    place.temporary = true;
  }
  return place;
}

void RequireColumns(std::string_view benchmark, const catalog::Object& table,
                    std::span<const ParsedColumn> expected) {
  const auto refuse = [&](const auto&... reason) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG(benchmark, " table \"", table.header.name,
                            "\" has an incompatible schema: ", reason...));
  };
  const auto& columns = table.As<catalog::TableDefinition>().columns;
  if (columns.size() != expected.size()) {
    refuse("expected ", expected.size(), " columns but found ", columns.size());
  }
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto& column = columns[i];
    if (column.name != expected[i].name) {
      refuse("expected column \"", expected[i].name, "\" at position ", i,
             " but found \"", column.name, "\"");
    }
    if (column.type != expected[i].type) {
      refuse("column \"", column.name, "\" has type ", column.type.ToString(),
             " but expected ", expected[i].type.ToString());
    }
    if (column.IsGenerated()) {
      refuse("column \"", column.name, "\" is a generated column");
    }
  }
}

}  // namespace

QualifiedName TpcOptions::TableNamed(std::string_view table) const {
  auto name = place;
  name.name = absl::StrCat(table, suffix);
  return name;
}

TpcOptions BindTpcOptions(ClientContext& context,
                          const TableFunctionBindInput& input) {
  TpcOptions options;
  const Value* database = nullptr;
  const Value* schema = nullptr;
  for (const auto& [name, given] : input.named_parameters) {
    const auto& value = ArgumentOf(name, given);
    if (name == "sf") {
      options.sf = DoubleValue::Get(value);
    } else if (name == "catalog") {
      database = &value;
    } else if (name == "schema") {
      schema = &value;
    } else if (name == "suffix") {
      options.suffix = StringValue::Get(value);
    } else if (name == "overwrite") {
      options.overwrite = BooleanValue::Get(value);
    } else if (name == "keys") {
      options.keys = BooleanValue::Get(value);
    } else if (name == "children") {
      options.children = UIntegerValue::Get(value);
    } else if (name == "step") {
      options.step = UIntegerValue::Get(value);
    }
  }
  if (options.children == 0 ||
      options.children > std::numeric_limits<int32_t>::max()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("children must be between 1 and ",
                            std::numeric_limits<int32_t>::max()));
  }
  if (options.children != 1 && !options.step) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Step must be defined when children are defined"));
  }
  const auto bind_place = [&](const catalog::Lookup& lookup) {
    auto name = WrittenPlace(lookup, database, schema);
    name.name = "_";
    options.place =
      PlaceOf(lookup, lookup.WhereToCreate({.name = name}, false));
  };
  if (input.binder) {
    bind_place(input.binder->GetLookup());
    input.binder->GetStatementProperties().Writes(0);
  } else {
    bind_place(catalog::SessionLookup(context));
  }
  return options;
}

idx_t ThreadsForRowsOf(ClientContext& context,
                       std::span<const std::optional<TpcTable>> tables) {
  const bool one_by_one = absl::c_any_of(tables, [](const auto& table) {
    return table && table->rules.parallel_unsafe;
  });
  return one_by_one ? 1 : TaskScheduler::QueryThreads(context);
}

std::unique_ptr<CreateTableInfo> NewTpcTable(
  QualifiedName name, std::span<const char* const> columns,
  std::span<const LogicalType> types, OnCreateConflict on_conflict) {
  auto table = std::make_unique<CreateTableInfo>();
  table->name = std::move(name);
  table->on_conflict = on_conflict;
  table->columns.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    table->columns.push_back({
      .name = columns[i],
      .type = types[i],
    });
  }
  return table;
}

void CreateTpcTable(ClientContext& context, std::string_view benchmark,
                    std::unique_ptr<CreateTableInfo> table) {
  if (table->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
      catalog::SessionLookup(context).FindRelation({.name = table->name})) {
    RequireColumns(benchmark, TpcTableNamed(context, table->name),
                   table->columns);
    return;
  }
  RunStatement(context, nullptr, CreateStatement{std::move(table)});
}

const catalog::Object& TpcTableNamed(ClientContext& context,
                                     const QualifiedName& name) {
  const auto relation = catalog::SessionLookup(context).GetRelation(
    {.name = name, .use = catalog::AclMode::Insert});
  const auto* found = std::get_if<catalog::LocalRelation>(&relation);
  if (!found || found->part != 0 || found->directory ||
      !found->object->If<catalog::TableDefinition>()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", name.name, "\" is not a table"));
  }
  return *found->object;
}

}  // namespace duckdb
