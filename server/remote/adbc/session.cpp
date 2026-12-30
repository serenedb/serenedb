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

#include "server/remote/sql/session.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/table_schema.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/parser/statement/create.hpp"
#include "server/remote/adbc/dialect.hpp"
#include "server/remote/adbc/driver.hpp"
#include "server/remote/adbc/source.hpp"
#include "server/remote/sql/statement.hpp"
#include "server/remote/sql/writer.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::remote {
namespace {

using catalog::RemoteCall;
using catalog::RemoteObject;
using catalog::RemotePath;
using Found = absl::FunctionRef<void(RemoteObject)>;

constexpr std::string_view kNoSchema = "main";
constexpr duckdb::idx_t kBatchRows = 60 * STANDARD_VECTOR_SIZE;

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

void ForEachObject(
  AdbcLink& link, const char* catalog, const char* schema, const char* table,
  bool tables,
  absl::FunctionRef<void(std::string_view schema, std::string_view table)>
    visit) {
  auto& driver = link.Driver();
  if (!driver.ConnectionGetObjects) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver cannot list the database's "
                            "schemas and tables"));
  }
  duckdb::ArrowArrayStreamWrapper stream;
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(
    driver.ConnectionGetObjects(
      &link.Connection(),
      tables ? ADBC_OBJECT_DEPTH_TABLES : ADBC_OBJECT_DEPTH_DB_SCHEMAS, catalog,
      schema, table, nullptr, nullptr, &stream.arrow_array_stream, &error),
    error, "list the database's objects");
  duckdb::ArrowSchemaWrapper layout;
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
          visit(name, {});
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

void AddColumns(duckdb::ClientContext& context, const ArrowSchema& schema,
                RemoteObject& object, SqlOwn& own) {
  duckdb::ArrowTableSchema layout;
  duckdb::ArrowTableFunction::PopulateArrowTableSchema(context, layout, schema);
  const auto& names = layout.GetNames();
  const auto& types = layout.GetTypes();
  object.columns.reserve(names.size());
  own.columns.reserve(names.size());
  for (size_t i = 0; i != names.size(); ++i) {
    auto remote_type = types[i].ToString();
    object.version = absl::HashOf(object.version, names[i], remote_type);
    object.columns.push_back({
      .name = names[i],
      .remote_type = std::move(remote_type),
      .type = types[i],
    });
    auto quoted = QuotedName(kAdbcDialect, names[i]);
    own.columns.push_back({.name = quoted, .select = quoted});
  }
}

class Cursor final : public SqlCursor {
 public:
  Cursor(AdbcSource& source, const SqlRead& read)
    : _source{source}, _read{read} {}

  void Start(std::string_view sql) final {
    const std::string text{sql};
    auto link = _source.Take(_read.context);
    if (!_read.object.columns.empty()) {
      const auto types = TypesOf(_read);
      _result.emplace(_read.context, std::move(link), text, types);
      return;
    }
    AdbcQuery query{*link};
    query.SetSql(text);
    _written = std::max<int64_t>(query.Execute(nullptr), 0);
  }

  bool Next(duckdb::DataChunk& out) final {
    if (_result) {
      return _result->Next(out);
    }
    if (!_written) {
      return false;
    }
    SetRowCount(_read, *_written, out);
    _written.reset();
    return true;
  }

 private:
  AdbcSource& _source;
  const SqlRead& _read;
  std::optional<AdbcResult> _result;
  std::optional<uint64_t> _written;
};

class Insert final : public catalog::RemoteSink {
 public:
  Insert(catalog::RemoteSession& session, AdbcPool::Lease link,
         duckdb::ClientContext& context, const RemoteObject& object,
         std::string schema)
    : _session{session},
      _context{context},
      _object{object},
      _link{std::move(link)},
      _schema{std::move(schema)} {
    _types.reserve(object.columns.size());
    _names.reserve(object.columns.size());
    for (const auto& column : object.columns) {
      _types.push_back(column.type);
      _names.push_back(column.name);
    }
  }

  void Write(duckdb::DataChunk& in) final {
    const auto count = in.size();
    if (count == 0) {
      return;
    }
    if (!_appender) {
      _appender = std::make_unique<duckdb::ArrowAppender>(
        _types, kBatchRows, Properties(),
        duckdb::ArrowTypeExtensionData::GetExtensionTypes(_context, _types));
    }
    _appender->Append(in, 0, count, count);
    _rows += count;
    if (_appender->RowCount() >= kBatchRows) {
      Send();
    }
  }

  uint64_t Finish() final {
    Send();
    return _rows;
  }

 private:
  duckdb::ClientProperties Properties() const {
    return ConnectionContext::Get(_context).GetClientProperties();
  }

  void Send() {
    if (!_appender) {
      return;
    }
    absl::Cleanup failed = [&] {
      catalog::RemoteChanged(_session, _object.path);
    };
    auto batch = _appender->Finalize();
    _appender.reset();
    absl::Cleanup release = [&] {
      if (batch.release) {
        batch.release(&batch);
      }
    };
    duckdb::ArrowSchemaWrapper schema;
    auto properties = Properties();
    duckdb::ArrowConverter::ToArrowSchema(&schema.arrow_schema, _types, _names,
                                          properties);
    AdbcQuery query{*_link};
    query.SetOption(ADBC_INGEST_OPTION_TARGET_TABLE, _object.path.back());
    if (!_schema.empty()) {
      query.SetOption(ADBC_INGEST_OPTION_TARGET_DB_SCHEMA, _schema);
    }
    query.SetOption(ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_APPEND);
    query.Bind(batch, schema.arrow_schema);
    batch.release = nullptr;
    schema.arrow_schema.release = nullptr;
    query.Execute(nullptr);
    std::move(failed).Cancel();
  }

  catalog::RemoteSession& _session;
  duckdb::ClientContext& _context;
  const RemoteObject& _object;
  AdbcPool::Lease _link;
  std::string _schema;
  std::vector<duckdb::LogicalType> _types;
  std::vector<std::string> _names;
  std::unique_ptr<duckdb::ArrowAppender> _appender;
  uint64_t _rows = 0;
};

class AdbcSession final : public SqlSession {
 public:
  explicit AdbcSession(AdbcSource& source) noexcept
    : SqlSession{kAdbcDialect}, _source{source} {}

  void List(RemoteCall& call, const RemotePath& parent, std::string_view like,
            Found found) final {
    auto link = _source.Take(call.session);
    const auto& layout = LayoutOf(*link);
    if (parent.empty()) {
      for (const auto& schema : layout.schemas) {
        found({.path = {schema}, .kind = catalog::RemoteKind::Namespace});
      }
      return;
    }
    ForEachTable(*link, layout, parent.front(), {},
                 [&](std::string_view table) {
                   if (like.empty() || absl::EqualsIgnoreCase(like, table)) {
                     found({
                       .path = {parent.front(), std::string{table}},
                       .named_only = true,
                     });
                   }
                 });
  }

  std::optional<RemoteObject> Describe(RemoteCall& call, catalog::NameSet set,
                                       const RemotePath& path,
                                       const duckdb::BoundAtClause*) final {
    std::optional<RemoteObject> described;
    if (set != catalog::NameSet::Relations &&
        set != catalog::NameSet::Schemas) {
      return described;
    }
    auto link = _source.Take(call.session);
    const auto& layout = LayoutOf(*link);
    if (!absl::c_linear_search(layout.schemas, path.front())) {
      return described;
    }
    if (set == catalog::NameSet::Schemas) {
      described = RemoteObject{
        .path = path,
        .version = 1,
        .kind = catalog::RemoteKind::Namespace,
      };
      return described;
    }
    if (path.size() != 2) {
      return described;
    }
    bool exists = false;
    ForEachTable(
      *link, layout, path.front(), path.back(),
      [&](std::string_view table) { exists |= table == path.back(); });
    if (!exists) {
      return described;
    }
    described = RemoteObject{.path = path, .version = 1};
    auto own = std::make_unique<SqlOwn>();
    AppendPath(kAdbcDialect, own->from, path);
    duckdb::ArrowSchemaWrapper declared;
    if (TableSchema(*link, layout, path, declared.arrow_schema)) {
      AddColumns(call.session, declared.arrow_schema, *described, *own);
    } else {
      DescribeRows(call.session, std::move(link),
                   absl::StrCat("SELECT * FROM ", own->from), *described, *own);
    }
    if (const auto declared = _source.Declared(own->from);
        declared.size() == described->columns.size()) {
      for (size_t i = 0; i != declared.size(); ++i) {
        described->columns[i].type = declared[i];
      }
    }
    described->own = std::move(own);
    return described;
  }

  std::unique_ptr<catalog::RemoteSink> Write(
    RemoteCall& call, const RemoteObject& object,
    const catalog::WriteRequest& request) final {
    if (request.kind != catalog::WriteKind::Insert) {
      catalog::ThrowRemoteCannot(call.server, "update or delete rows");
    }
    auto link = _source.Take(call.session);
    auto schema =
      LayoutOf(*link).schemaless ? std::string{} : object.path.front();
    return std::make_unique<Insert>(*this, std::move(link), call.session,
                                    object, std::move(schema));
  }

  void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
              const RemotePath& target) final {
    const auto sql = StatementText(kAdbcDialect, call, statement, target);
    auto link = _source.Take(call.session);
    AdbcQuery query{*link};
    query.SetSql(sql);
    query.Execute(nullptr);
    _layout.reset();
    std::string table;
    AppendPath(kAdbcDialect, table, target);
    std::vector<duckdb::LogicalType> types;
    if (statement.type == duckdb::StatementType::CREATE_STATEMENT &&
        irs::utils::downCast<duckdb::CreateStatement>(statement).info->kind ==
          catalog::Kind::Table) {
      const auto planned = Planned(call, statement, target);
      types.reserve(planned.columns.size());
      for (const auto& column : planned.columns) {
        types.push_back(column.type);
      }
    }
    _source.Declare(table, std::move(types));
  }

  RemoteObject DescribeQuery(RemoteCall& call, std::string_view text,
                             bool) final {
    RemoteObject query{.text = std::string{text}};
    auto own = std::make_unique<SqlOwn>();
    DescribeRows(call.session, _source.Take(call.session),
                 absl::StrCat("SELECT * FROM (", text, "\n) AS q"), query,
                 *own);
    own->columns.clear();
    SetQueryColumns(kAdbcDialect, query, {}, *own);
    query.own = std::move(own);
    return query;
  }

  std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool) final {
    if (read.object.columns.empty()) {
      catalog::RequireWritable(*this);
    }
    return std::make_unique<Cursor>(_source, read);
  }

 private:
  struct Layout {
    std::string catalog;
    std::vector<std::string> schemas;
    bool schemaless = false;
  };

  const Layout& LayoutOf(AdbcLink& link) {
    if (_layout) {
      return *_layout;
    }
    auto& layout = _layout.emplace();
    layout.catalog = link.Option(ADBC_CONNECTION_OPTION_CURRENT_CATALOG);
    layout.schemaless = true;
    ForEachObject(
      link, layout.catalog.empty() ? nullptr : layout.catalog.c_str(), nullptr,
      nullptr, false, [&](std::string_view schema, std::string_view) {
        layout.schemaless &= schema.empty();
        const auto name = schema.empty() ? kNoSchema : schema;
        if (!absl::c_linear_search(layout.schemas, name)) {
          layout.schemas.emplace_back(name);
        }
      });
    if (layout.schemas.empty()) {
      layout.schemas.emplace_back(kNoSchema);
    }
    return layout;
  }

  static void ForEachTable(AdbcLink& link, const Layout& layout,
                           const std::string& schema, const std::string& table,
                           absl::FunctionRef<void(std::string_view)> visit) {
    ForEachObject(link,
                  layout.catalog.empty() ? nullptr : layout.catalog.c_str(),
                  layout.schemaless ? nullptr : schema.c_str(),
                  table.empty() ? nullptr : table.c_str(), true,
                  [&](std::string_view found, std::string_view name) {
                    if (layout.schemaless || found == schema) {
                      visit(name);
                    }
                  });
  }

  static bool TableSchema(AdbcLink& link, const Layout& layout,
                          const RemotePath& path, ArrowSchema& schema) {
    auto* read = link.Driver().ConnectionGetTableSchema;
    if (!read) {
      return false;
    }
    AdbcError error = ADBC_ERROR_INIT;
    const auto status =
      read(&link.Connection(),
           layout.catalog.empty() ? nullptr : layout.catalog.c_str(),
           layout.schemaless ? nullptr : path.front().c_str(),
           path.back().c_str(), &schema, &error);
    if (status == ADBC_STATUS_NOT_IMPLEMENTED) {
      if (error.release) {
        error.release(&error);
      }
      return false;
    }
    AdbcCheck(status, error, "read the columns of ", path.back());
    return true;
  }

  static void DescribeRows(duckdb::ClientContext& context, AdbcPool::Lease link,
                           const std::string& sql, RemoteObject& object,
                           SqlOwn& own) {
    duckdb::ArrowSchemaWrapper schema;
    {
      AdbcQuery query{*link};
      query.SetSql(sql);
      if (query.Describe(schema.arrow_schema)) {
        AddColumns(context, schema.arrow_schema, object, own);
        return;
      }
    }
    AdbcResult rows{context, std::move(link), sql, {}};
    AddColumns(context, rows.Schema(), object, own);
  }

  SqlParts Split(RemoteCall&, const RemoteObject&, uint32_t) final {
    return {};
  }

  AdbcSource& _source;
  std::optional<Layout> _layout;
};

}  // namespace

std::unique_ptr<catalog::RemoteSession> BeginAdbc(AdbcSource& source) {
  return std::make_unique<AdbcSession>(source);
}

}  // namespace sdb::remote
