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

#include "iresearch/clickhouse/clickhouse_session.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <iresearch/clickhouse/clickhouse_dialect.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/clickhouse/clickhouse_writer.hpp>
#include <iresearch/cloud/aws/sigv4.hpp>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/database_connector/sql_session.hpp>
#include <iresearch/database_connector/sql_statement.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/tracked.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::remote {
namespace {

using catalog::RemoteCall;
using catalog::RemoteObject;
using catalog::RemotePath;
using Found = absl::FunctionRef<void(RemoteObject)>;

constexpr uint64_t kSplitRows = 1 << 18;

struct Field {
  enum : size_t {
    Relation,
    Engine,
    Comment,
    PrimaryKey,
    Rows,
    Column,
    Type,
    InKey,
    DefaultKind,
    Default,
    ColumnComment,
  };
};

const ClickHouseOwn& OwnOf(const RemoteObject& object) noexcept {
  return static_cast<const ClickHouseOwn&>(*object.own);
}

std::string_view TextAt(const duckdb::DataChunk& chunk, size_t column,
                        duckdb::idx_t row) {
  return duckdb::FlatVector::GetData<duckdb::string_t>(chunk.data[column])[row]
    .AsView();
}

std::string RelationsSql(std::string_view database, const NamePattern& name) {
  const auto in = QuotedText(kClickHouseDialect, database);
  return absl::StrCat(
    "SELECT t.name, t.engine, t.comment, t.primary_key, t.total_rows, c.name, "
    "c.type, c.is_in_primary_key, c.default_kind, c.default_expression, "
    "c.comment FROM (SELECT name, engine, comment, primary_key, total_rows "
    "FROM system.tables WHERE database = ",
    in, AndNamed(kClickHouseDialect, "name", name),
    ") AS t LEFT JOIN (SELECT table, name, type, is_in_primary_key, "
    "default_kind, default_expression, comment, position FROM system.columns "
    "WHERE database = ",
    in, AndNamed(kClickHouseDialect, "table", name),
    ") AS c ON c.table = t.name ORDER BY t.name, c.position");
}

bool HoldsNull(std::string_view type) noexcept {
  absl::ConsumePrefix(&type, "LowCardinality(");
  return type.starts_with("Nullable(") || type.starts_with("Variant(") ||
         type.starts_with("Dynamic");
}

bool IsLiteral(std::string_view text) {
  if (text.starts_with('\'')) {
    return text.find_first_of("'\\", 1) == text.size() - 1 &&
           text.ends_with('\'');
  }
  const auto digits = absl::StripPrefix(text, "-");
  double number;
  return text == "NULL" || text == "true" || text == "false" ||
         (!digits.empty() && absl::ascii_isdigit(digits.front()) &&
          absl::SimpleAtod(text, &number));
}

bool FitsRowId(const duckdb::LogicalType& type) noexcept {
  return type.IsIntegral() && type.id() != duckdb::LogicalTypeId::UBIGINT &&
         type.id() != duckdb::LogicalTypeId::HUGEINT &&
         type.id() != duckdb::LogicalTypeId::UHUGEINT;
}

std::string SplitKey(const RemoteObject& object, const ClickHouseOwn& own,
                     std::string_view primary_key) {
  constexpr std::string_view kSplittable[] = {
    "Int8",   "Int16",  "Int32", "Int64",  "UInt8",  "UInt16",
    "UInt32", "UInt64", "Date",  "Date32", "String", "LowCardinality(String)",
  };
  const auto key =
    absl::StripAsciiWhitespace(primary_key.substr(0, primary_key.find(',')));
  for (size_t i = 0; i != object.columns.size(); ++i) {
    const auto& column = object.columns[i];
    if (key == column.name || key == own.columns[i].name) {
      return absl::c_linear_search(kSplittable, column.remote_type) ||
                 column.remote_type.starts_with("DateTime")
               ? own.columns[i].name
               : std::string{};
    }
  }
  return {};
}

class RelationReader final {
 public:
  RelationReader(std::string_view database, bool binary_as_blob,
                 Found found) noexcept
    : _database{database}, _binary_as_blob{binary_as_blob}, _found{found} {}

  void Add(const duckdb::DataChunk& chunk) {
    const auto& rows = chunk.data[Field::Rows];
    const auto* in_key =
      duckdb::FlatVector::GetData<uint8_t>(chunk.data[Field::InKey]);
    for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
      const auto relation = TextAt(chunk, Field::Relation, row);
      if (!_object || _object->path.back() != relation) {
        Finish();
        Start(chunk, row, relation);
        if (!duckdb::FlatVector::IsNull(rows, row)) {
          _object->rows = duckdb::FlatVector::GetData<uint64_t>(rows)[row];
        }
      }
      if (const auto column = TextAt(chunk, Field::Column, row);
          !column.empty()) {
        AddColumn(chunk, row, column, in_key[row] != 0);
      }
    }
  }

  void Finish() {
    if (!_object) {
      return;
    }
    _own->split_key = SplitKey(*_object, *_own, _primary_key);
    if (!_key.empty()) {
      SetKey();
    }
    _object->own = std::move(_own);
    _object->named_only = _object->columns.empty();
    _found(std::move(*_object));
    _object.reset();
  }

 private:
  void Start(const duckdb::DataChunk& chunk, duckdb::idx_t row,
             std::string_view relation) {
    const auto engine = TextAt(chunk, Field::Engine, row);
    const auto comment = TextAt(chunk, Field::Comment, row);
    _primary_key = TextAt(chunk, Field::PrimaryKey, row);
    _object.emplace(RemoteObject{
      .path = {std::string{_database}, std::string{relation}},
      .comment = std::string{comment},
      .version = absl::HashOf(engine, comment, std::string_view{_primary_key}),
      .kind = engine.ends_with("View") ? catalog::RemoteKind::View
                                       : catalog::RemoteKind::Table,
    });
    _own = std::make_unique<ClickHouseOwn>();
    _own->lags = !engine.ends_with("MergeTree");
    AppendPath(kClickHouseDialect, _own->from, _object->path);
  }

  void AddColumn(const duckdb::DataChunk& chunk, duckdb::idx_t row,
                 std::string_view column, bool in_key) {
    const auto type = TextAt(chunk, Field::Type, row);
    const auto kind = TextAt(chunk, Field::DefaultKind, row);
    const auto value = TextAt(chunk, Field::Default, row);
    const auto comment = TextAt(chunk, Field::ColumnComment, row);
    _object->version = absl::HashOf(_object->version, column, type, in_key,
                                    kind, value, comment);
    if (in_key) {
      _key.push_back(static_cast<uint32_t>(_object->columns.size()));
    }
    AddClickHouseColumn(*_object, *_own, std::string{column}, std::string{type},
                        _binary_as_blob);
    auto& described = _object->columns.back();
    described.default_text = value;
    described.comment = comment;
    described.not_null = !HoldsNull(type);
    described.generated = kind == "MATERIALIZED" || kind == "ALIAS";
    described.hidden_default =
      kind.empty() ? described.not_null : !IsLiteral(value);
  }

  void SetKey() {
    if (const auto& first = _object->columns[_key.front()];
        _key.size() == 1 && first.not_null && FitsRowId(first.type)) {
      _own->row_id = _key.front();
      _own->row_id_select =
        absl::StrCat("toInt64(", _own->columns[_own->row_id].name, ")");
      _own->row_id_column = {
        .column = duckdb::COLUMN_IDENTIFIER_ROW_ID,
        .select = _own->row_id_select,
        .filters = &kClickHouseDialect,
        .reads = _own->row_id,
      };
      _own->virtual_columns = {&_own->row_id_column, 1};
      _object->row_identity = catalog::RowIdentity::Stable;
      _object->row_id.push_back(duckdb::LogicalType::BIGINT);
      _object->row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_ROW_ID);
      _object->virtual_columns.try_emplace(duckdb::COLUMN_IDENTIFIER_ROW_ID,
                                           duckdb::Identifier{"rowid"},
                                           duckdb::LogicalType::BIGINT);
    }
    _object->keys.push_back(std::exchange(_key, {}));
    _object->primary_key = true;
  }

  const std::string_view _database;
  const bool _binary_as_blob;
  const Found _found;
  std::optional<RemoteObject> _object;
  std::unique_ptr<ClickHouseOwn> _own;
  std::vector<uint32_t> _key;
  std::string _primary_key;
};

class Cursor final : public SqlCursor {
 public:
  Cursor(const ClickHouseChannel& channel, const SqlRead& read)
    : _channel{channel}, _read{read} {
    if (read.object.columns.empty()) {
      return;
    }
    _types = TypesOf(read);
    _sources.reserve(read.columns.size());
    for (const auto column : read.columns) {
      _sources.push_back(
        duckdb::IsVirtualColumn(column)
          ? nullptr
          : OwnOf(read.object).TypeOf(static_cast<uint32_t>(column)));
    }
  }

  void Start(std::string_view sql) final {
    if (_types.empty()) {
      _written = ClickHouseExecute(_channel, {
                                               .op = "executing statement",
                                               .sql = sql,
                                               .timed = true,
                                               .writes = true,
                                             });
      return;
    }
    _result.emplace(_channel,
                    ClickHouseRequest{
                      .op = "running a scan",
                      .sql = sql,
                      .object = &_read.object,
                      .timed = true,
                      .bulk = true,
                    },
                    _types, _sources);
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
  const ClickHouseChannel _channel;
  const SqlRead& _read;
  std::vector<duckdb::LogicalType> _types;
  std::vector<const ClickHouseType*> _sources;
  std::optional<ClickHouseResult> _result;
  std::optional<uint64_t> _written;
};

class FoundRows final : public catalog::RemoteRows {
 public:
  FoundRows(const ClickHouseChannel& channel, const ClickHouseRequest& request,
            std::span<const duckdb::LogicalType> types,
            std::span<const ClickHouseType* const> sources)
    : _result{channel, request, types, sources} {}

  bool Next(duckdb::DataChunk& out) final { return _result.Next(out); }

 private:
  ClickHouseResult _result;
};

struct KeyTable {
  explicit KeyTable(const duckdb::DataChunk& values) {
    for (size_t i = 0; i != values.ColumnCount(); ++i) {
      const auto& type = values.data[i].GetType();
      auto name = absl::StrCat("k", i);
      absl::StrAppend(&structure, ", ", name, " ",
                      ClickHouseTypeName(type, true));
      types.push_back(ClickHouseSendType(type));
      names.emplace_back(std::move(name));
    }
  }

  std::string structure = "ord Int64";
  std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT};
  std::vector<duckdb::Identifier> names{duckdb::Identifier{"ord"}};
};

std::string FetchSql(const ClickHouseOwn& own, const RemoteObject& object,
                     std::span<const uint32_t> key,
                     std::span<const uint32_t> columns) {
  std::string selected;
  std::string found;
  std::string equal;
  std::string names;
  std::string sent;
  for (size_t i = 0; i != key.size(); ++i) {
    const std::string_view name = own.columns[key[i]].name;
    const std::string_view separator = i == 0 ? "" : ", ";
    absl::StrAppend(&selected, separator, name, " AS __sdb_k", i);
    absl::StrAppend(&equal, i == 0 ? "" : " AND ", "t.__sdb_k", i, " = e.k", i);
    absl::StrAppend(&names, separator, name);
    absl::StrAppend(&sent, separator, "k", i);
  }
  for (size_t i = 0; i != columns.size(); ++i) {
    absl::StrAppend(&selected, ", ", SelectOf(object, columns[i]),
                    " AS __sdb_c", i);
    absl::StrAppend(&found, ", t.__sdb_c", i);
  }
  std::vector<uint32_t> read{key.begin(), key.end()};
  read.insert(read.end(), columns.begin(), columns.end());
  return absl::StrCat(
    "SELECT e.ord", found, " FROM (SELECT ", selected,
    FromText(
      own, read,
      absl::StrCat(" WHERE (", names, ") IN (SELECT ", sent, " FROM lookup)")),
    ") AS t INNER JOIN lookup AS e ON ", equal, " LIMIT 1 BY e.ord");
}

std::vector<std::string_view> BoundsOf(
  std::span<const irs::TrackedString> marks, uint64_t count) {
  std::vector<std::string_view> bounds;
  if (marks.empty()) {
    return bounds;
  }
  bounds.reserve(count - 1);
  for (uint64_t i = 1; i != count; ++i) {
    const std::string_view bound = marks[marks.size() * i / count];
    if (bounds.empty() || bounds.back() != bound) {
      bounds.push_back(bound);
    }
  }
  return bounds;
}

class ClickHouseSession final : public SqlSession {
 public:
  explicit ClickHouseSession(const ClickHouseSettings& settings) noexcept
    : SqlSession{kClickHouseDialect}, _settings{settings} {}

  void List(RemoteCall& call, const RemotePath& parent, std::string_view like,
            Found found) final {
    if (!parent.empty()) {
      ReadRelations(call, parent.front(), {like, true}, found);
      return;
    }
    ReadClickHouse(
      Channel(call.session), "listing databases",
      "SELECT name FROM system.databases WHERE name NOT IN ('system', "
      "'information_schema', 'INFORMATION_SCHEMA') ORDER BY name",
      [&](const duckdb::DataChunk& chunk) {
        for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
          found({
            .path = {std::string{TextAt(chunk, 0, row)}},
            .kind = catalog::RemoteKind::Namespace,
          });
        }
      });
  }

  std::optional<RemoteObject> Describe(RemoteCall& call, catalog::NameSet set,
                                       const RemotePath& path,
                                       const duckdb::BoundAtClause*) final {
    std::optional<RemoteObject> described;
    if (set == catalog::NameSet::Relations) {
      const auto shows_no_columns = [&] {
        described.reset();
        ReadRelations(
          call, path.front(), {path.back()},
          [&](RemoteObject object) { described = std::move(object); });
        return described && described->named_only;
      };
      if (shows_no_columns() && shows_no_columns()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FDW_ERROR),
          ERR_MSG("ClickHouse shows no columns of \"", path.front(), ".",
                  path.back(), "\""),
          ERR_HINT("The user of the server needs the privilege SHOW COLUMNS."));
      }
    } else if (set == catalog::NameSet::Schemas &&
               HasRows(
                 call, "looking for a database",
                 absl::StrCat("SELECT name FROM system.databases WHERE name = ",
                              QuotedText(kClickHouseDialect, path.front())))) {
      described = RemoteObject{
        .path = path,
        .version = 1,
        .kind = catalog::RemoteKind::Namespace,
      };
    }
    return described;
  }

  std::unique_ptr<catalog::RemoteRows> Fetch(
    RemoteCall& call, const RemoteObject& object, std::span<const uint32_t> key,
    duckdb::DataChunk& values, std::span<const uint32_t> columns) final {
    const auto& own = OwnOf(object);
    const auto count = values.size();
    const KeyTable table{values};
    duckdb::DataChunk sent;
    sent.Initialize(call.session, table.types);
    const std::span ordinals{
      duckdb::FlatVector::GetDataMutable<int64_t>(sent.data.front()), count};
    absl::c_iota(ordinals, int64_t{0});
    for (size_t i = 0; i != values.ColumnCount(); ++i) {
      ClickHouseConvert(call.session, nullptr, values.data[i], sent.data[i + 1],
                        count);
    }
    sent.SetChildCardinality(count);
    ClickHouseArrowWriter writer{call.session, table.types, table.names,
                                 _settings.compression};
    writer.Append(sent);
    const auto sql = FetchSql(
      own, object, key.empty() ? std::span{&own.row_id, 1} : key, columns);
    const auto boundary =
      duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
    const auto head =
      absl::StrCat("--", boundary,
                   "\r\nContent-Disposition: form-data; name=\"lookup\"; "
                   "filename=\"lookup\"\r\n"
                   "Content-Type: application/octet-stream\r\n\r\n");
    const auto tail = absl::StrCat("\r\n--", boundary, "--\r\n");
    const auto content_type =
      absl::StrCat("multipart/form-data; boundary=", boundary);
    ClickHouseRequest request{
      .op = "running a lookup",
      .sql = sql,
      .params = "&lookup_format=ArrowStream&query=",
      .content_type = content_type,
      .object = &object,
      .timed = true,
      .bulk = true,
    };
    irs::aws::AppendUriEncoded(request.params, sql, true);
    request.params += "&lookup_structure=";
    irs::aws::AppendUriEncoded(request.params, table.structure, true);
    const auto batches = writer.Body();
    request.body.reserve(batches.size() + 2);
    request.body.emplace_back(head);
    request.body.insert(request.body.end(), batches.begin(), batches.end());
    request.body.emplace_back(tail);
    std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT};
    std::vector<const ClickHouseType*> sources{nullptr};
    irs::containers::ReserveMore(types, columns.size());
    irs::containers::ReserveMore(sources, columns.size());
    for (const auto column : columns) {
      types.push_back(object.columns[column].type);
      sources.push_back(own.TypeOf(column));
    }
    return std::make_unique<FoundRows>(Channel(call.session), request, types,
                                       sources);
  }

  std::unique_ptr<catalog::RemoteSink> Write(
    RemoteCall& call, const RemoteObject& object,
    const catalog::WriteRequest& request) final {
    return ClickHouseWrite(*this, Channel(call.session), object, request);
  }

  void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
              const RemotePath& target) final {
    if (statement.type == duckdb::StatementType::DROP_STATEMENT &&
        target.size() == 1 &&
        !irs::utils::downCast<duckdb::DropStatement>(statement).info.cascade &&
        HasRows(call, "looking into a database",
                absl::StrCat("SELECT name FROM system.tables WHERE database = ",
                             QuotedText(kClickHouseDialect, target.front()),
                             " LIMIT 1"))) {
      catalog::ThrowNotEmpty(
        target.front(),
        "Use DROP ... CASCADE to drop the dependent objects too.");
    }
    const auto sql = StatementText(kClickHouseDialect, call, statement, target);
    ClickHouseExecute(Channel(call.session), {
                                               .op = "running DDL",
                                               .sql = sql,
                                               .writes = true,
                                             });
  }

  RemoteObject DescribeQuery(RemoteCall& call, std::string_view text,
                             bool) final {
    auto own = std::make_unique<ClickHouseOwn>();
    RemoteObject query{.text = std::string{text}};
    own->from = absl::StrCat("(", text, "\n)");
    try {
      ReadClickHouse(Channel(call.session), "describing a query",
                     absl::StrCat("DESCRIBE ", own->from),
                     [&](const duckdb::DataChunk& chunk) {
                       for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
                         AddClickHouseColumn(query, *own,
                                             std::string{TextAt(chunk, 0, row)},
                                             std::string{TextAt(chunk, 1, row)},
                                             _settings.binary_as_blob);
                       }
                     });
    } catch (const irs::SqlException& e) {
      if (e.error().errcode != ERRCODE_SYNTAX_ERROR) {
        throw;
      }
    }
    query.own = std::move(own);
    return query;
  }

  std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool) final {
    if (read.object.columns.empty()) {
      catalog::RequireWritable(*this);
    }
    return std::make_unique<Cursor>(Channel(read.context), read);
  }

 private:
  ClickHouseChannel Channel(duckdb::ClientContext& context) const {
    return {context, *State().server, _settings};
  }

  void ReadRelations(RemoteCall& call, std::string_view database,
                     const NamePattern& name, Found found) const {
    RelationReader reader{database, _settings.binary_as_blob, found};
    ReadClickHouse(Channel(call.session), "reading table columns",
                   RelationsSql(database, name),
                   [&](const duckdb::DataChunk& chunk) { reader.Add(chunk); });
    reader.Finish();
  }

  bool HasRows(RemoteCall& call, std::string_view op,
               std::string_view sql) const {
    bool found = false;
    ReadClickHouse(
      Channel(call.session), op, sql,
      [&](const duckdb::DataChunk& chunk) { found |= chunk.size() != 0; });
    return found;
  }

  SqlParts Split(RemoteCall& call, const RemoteObject& object,
                 uint32_t readers) final {
    SqlParts parts;
    const auto& key = OwnOf(object).split_key;
    const auto count =
      std::min<uint64_t>(readers, object.rows.value_or(0) / kSplitRows);
    if (count < 2 || key.empty()) {
      return parts;
    }
    irs::TrackedVector<irs::TrackedString> marks;
    try {
      ReadClickHouse(
        Channel(call.session), "splitting a scan",
        absl::StrCat("SELECT toString(", key, ") FROM mergeTreeIndex(",
                     QuotedText(kClickHouseDialect, object.path.front()), ", ",
                     QuotedText(kClickHouseDialect, object.path.back()),
                     ") ORDER BY ", key),
        [&](const duckdb::DataChunk& chunk) {
          irs::containers::ReserveMore(marks, chunk.size());
          for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
            marks.emplace_back(TextAt(chunk, 0, row));
          }
        });
    } catch (const irs::SqlException& e) {
      if (e.error().errcode == ERRCODE_QUERY_CANCELED) {
        throw;
      }
      return parts;
    }
    std::string from;
    for (const auto bound : BoundsOf(marks, count)) {
      const auto end = QuotedText(kClickHouseDialect, bound);
      parts.conditions.push_back(
        absl::StrCat(from, from.empty() ? "" : " AND ", key, " < ", end));
      from = absl::StrCat(key, " >= ", end);
    }
    if (!from.empty()) {
      parts.conditions.push_back(std::move(from));
    }
    return parts;
  }

  const ClickHouseSettings& _settings;
};

}  // namespace

std::unique_ptr<catalog::RemoteSession> BeginClickHouse(
  const ClickHouseSettings& settings) {
  return std::make_unique<ClickHouseSession>(settings);
}

}  // namespace sdb::remote
