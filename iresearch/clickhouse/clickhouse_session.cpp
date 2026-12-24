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
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <iresearch/clickhouse/clickhouse_statement.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/clickhouse/clickhouse_writer.hpp>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>

namespace sdb::remote {
namespace {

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

const ClickHouseOwn& OwnOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const ClickHouseOwn&>(*object.own);
}

std::string_view TextAt(const duckdb::DataChunk& chunk, size_t column,
                        duckdb::idx_t row) {
  return duckdb::FlatVector::GetData<duckdb::string_t>(chunk.data[column])[row]
    .AsView();
}

std::string RelationsSql(std::string_view database, std::string_view name) {
  const auto in = ClickHouseText(database);
  const auto only = [&](std::string_view column) {
    return name.empty() ? std::string{}
                        : absl::StrCat(" AND ", column, " = ",
                                       ClickHouseText(name));
  };
  return absl::StrCat(
    "SELECT t.name, t.engine, t.comment, t.primary_key, t.total_rows, c.name, "
    "c.type, c.is_in_primary_key, c.default_kind, c.default_expression, "
    "c.comment FROM (SELECT name, engine, comment, primary_key, total_rows "
    "FROM system.tables WHERE database = ",
    in, only("name"),
    ") AS t LEFT JOIN (SELECT table, name, type, is_in_primary_key, "
    "default_kind, default_expression, comment, position FROM system.columns "
    "WHERE database = ",
    in, only("table"),
    ") AS c ON c.table = t.name ORDER BY t.name, c.position");
}

bool HoldsNull(std::string_view type) noexcept {
  absl::ConsumePrefix(&type, "LowCardinality(");
  return type.starts_with("Nullable(") || type.starts_with("Variant(") ||
         type.starts_with("Dynamic");
}

bool IdentifiesRows(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
      return true;
    default:
      return false;
  }
}

std::string SplitKey(const catalog::RemoteObject& object,
                     const ClickHouseOwn& own, std::string_view primary_key) {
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

void FinishRelation(catalog::RemoteObject& object, ClickHouseOwn& own,
                    std::vector<uint32_t> key, std::string_view primary_key) {
  own.split_key = SplitKey(object, own, primary_key);
  if (key.empty()) {
    return;
  }
  if (const auto& first = object.columns[key.front()];
      key.size() == 1 && first.not_null && IdentifiesRows(first.type)) {
    own.row_id = key.front();
    own.row_id_select =
      absl::StrCat("toInt64(", own.columns[own.row_id].name, ")");
    own.row_id_column = {
      .column = duckdb::COLUMN_IDENTIFIER_ROW_ID,
      .select = own.row_id_select,
    };
    own.virtual_columns = {&own.row_id_column, 1};
    object.row_identity = catalog::RowIdentity::Stable;
    object.row_id.push_back(duckdb::LogicalType::BIGINT);
    object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_ROW_ID);
    object.virtual_columns.try_emplace(duckdb::COLUMN_IDENTIFIER_ROW_ID,
                                       duckdb::Identifier{"rowid"},
                                       duckdb::LogicalType::BIGINT);
  }
  object.keys.push_back(std::move(key));
  object.primary_key = true;
}

class Cursor final : public SqlCursor {
 public:
  Cursor(ClickHouseChannel channel, const SqlRead& read)
    : _channel{std::move(channel)}, _read{read} {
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
  ClickHouseChannel _channel;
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
  std::string structure = "ord Int64";
  std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT};
  std::vector<duckdb::Identifier> names{duckdb::Identifier{"ord"}};
};

KeyTable KeyTableOf(const duckdb::DataChunk& values) {
  KeyTable table;
  for (size_t i = 0; i != values.ColumnCount(); ++i) {
    const auto& type = values.data[i].GetType();
    auto name = absl::StrCat("k", i);
    absl::StrAppend(&table.structure, ", ", name, " ",
                    ClickHouseTypeName(type, true));
    table.types.push_back(ClickHouseSendType(type));
    table.names.emplace_back(std::move(name));
  }
  return table;
}

std::string FetchSql(const ClickHouseOwn& own,
                     const catalog::RemoteObject& object,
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
  return absl::StrCat("SELECT e.ord", found, " FROM (SELECT ", selected,
                      " FROM ", own.from, " WHERE (", names, ") IN (SELECT ",
                      sent, " FROM lookup)) AS t INNER JOIN lookup AS e ON ",
                      equal, " LIMIT 1 BY e.ord");
}

}  // namespace

void ClickHouseSession::AddRelations(
  duckdb::ClientContext& context, std::string_view database,
  std::string_view name,
  absl::FunctionRef<void(catalog::RemoteObject)> found) {
  std::optional<catalog::RemoteObject> object;
  std::shared_ptr<ClickHouseOwn> own;
  std::vector<uint32_t> key;
  std::string primary_key;
  const auto finish = [&] {
    if (object) {
      FinishRelation(*object, *own, std::move(key), primary_key);
      object->own = std::move(own);
      found(std::move(*object));
    }
  };
  ReadClickHouse(
    Channel(context), "reading table columns", RelationsSql(database, name),
    [&](const duckdb::DataChunk& chunk) {
      const auto& rows = chunk.data[Field::Rows];
      const auto* in_key =
        duckdb::FlatVector::GetData<uint8_t>(chunk.data[Field::InKey]);
      for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
        const auto relation = TextAt(chunk, Field::Relation, row);
        if (!object || object->path.back() != relation) {
          finish();
          const auto engine = TextAt(chunk, Field::Engine, row);
          const auto comment = TextAt(chunk, Field::Comment, row);
          primary_key = TextAt(chunk, Field::PrimaryKey, row);
          key.clear();
          object.emplace(catalog::RemoteObject{
            .path = {std::string{database}, std::string{relation}},
            .comment = std::string{comment},
            .version = absl::HashOf(engine, comment,
                                    std::string_view{primary_key}),
            .kind = engine.ends_with("View") ? catalog::RemoteKind::View
                                             : catalog::RemoteKind::Table,
          });
          if (!duckdb::FlatVector::IsNull(rows, row)) {
            object->rows = duckdb::FlatVector::GetData<uint64_t>(rows)[row];
          }
          own = std::make_shared<ClickHouseOwn>();
          AppendPath(kClickHouseDialect, own->from, object->path);
        }
        const auto column = TextAt(chunk, Field::Column, row);
        if (column.empty()) {
          continue;
        }
        const auto type = TextAt(chunk, Field::Type, row);
        const auto kind = TextAt(chunk, Field::DefaultKind, row);
        const auto value = TextAt(chunk, Field::Default, row);
        const auto comment = TextAt(chunk, Field::ColumnComment, row);
        object->version =
          absl::HashOf(object->version, column, type, in_key[row], kind, value,
                       comment);
        if (in_key[row] != 0) {
          key.push_back(static_cast<uint32_t>(object->columns.size()));
        }
        AddClickHouseColumn(*object, *own, std::string{column},
                            std::string{type}, _settings->binary_as_blob);
        auto& described = object->columns.back();
        described.default_text = value;
        described.comment = comment;
        described.not_null = !HoldsNull(type);
        described.generated = kind == "MATERIALIZED" || kind == "ALIAS";
      }
    });
  finish();
}

void ClickHouseSession::List(
  catalog::RemoteCall& call, const catalog::RemotePath& parent,
  absl::FunctionRef<void(catalog::RemoteObject)> found) {
  if (!parent.empty()) {
    AddRelations(call.session, parent.front(), {}, found);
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

std::shared_ptr<catalog::RemoteObject> ClickHouseSession::Describe(
  catalog::RemoteCall& call, catalog::NameSet set,
  const catalog::RemotePath& path, const duckdb::BoundAtClause*) {
  std::shared_ptr<catalog::RemoteObject> described;
  const auto keep = [&](catalog::RemoteObject object) {
    described = std::make_shared<catalog::RemoteObject>(std::move(object));
  };
  if (set == catalog::NameSet::Relations) {
    AddRelations(call.session, path.front(), path.back(), keep);
  } else if (set == catalog::NameSet::Schemas) {
    ReadClickHouse(Channel(call.session), "looking for a database",
                   absl::StrCat("SELECT name FROM system.databases WHERE "
                                "name = ",
                                ClickHouseText(path.front())),
                   [&](const duckdb::DataChunk&) {
                     keep({
                       .path = path,
                       .version = 1,
                       .kind = catalog::RemoteKind::Namespace,
                     });
                   });
  }
  return described;
}

std::shared_ptr<catalog::RemoteObject> ClickHouseSession::Planned(
  catalog::RemoteCall&, const duckdb::SQLStatement& create,
  const catalog::RemotePath& target) {
  return PlannedClickHouseTable(create, target);
}

std::unique_ptr<catalog::RemoteRows> ClickHouseSession::Fetch(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  std::span<const uint32_t> key, duckdb::DataChunk& values,
  std::span<const uint32_t> columns) {
  const auto& own = OwnOf(object);
  const auto channel = Channel(call.session);
  const auto count = values.size();
  const auto table = KeyTableOf(values);
  duckdb::DataChunk sent;
  sent.Initialize(call.session, table.types);
  auto* ordinals =
    duckdb::FlatVector::GetDataMutable<int64_t>(sent.data.front());
  for (duckdb::idx_t i = 0; i != count; ++i) {
    ordinals[i] = static_cast<int64_t>(i);
  }
  for (size_t i = 0; i != values.ColumnCount(); ++i) {
    ClickHouseConvert(call.session, nullptr, values.data[i], sent.data[i + 1],
                      count);
  }
  sent.SetChildCardinality(count);
  ClickHouseArrowWriter writer{call.session, table.types, table.names,
                               _settings->compression};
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
  const auto batches = writer.Body();
  std::vector<std::span<const char>> body;
  body.reserve(batches.size() + 2);
  body.emplace_back(head);
  body.insert(body.end(), batches.begin(), batches.end());
  body.emplace_back(tail);
  std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT};
  std::vector<const ClickHouseType*> sources{nullptr};
  irs::containers::ReserveMore(types, columns.size());
  irs::containers::ReserveMore(sources, columns.size());
  for (const auto column : columns) {
    types.push_back(object.columns[column].type);
    sources.push_back(own.TypeOf(column));
  }
  return std::make_unique<FoundRows>(
    channel,
    ClickHouseRequest{
      .op = "running a lookup",
      .sql = sql,
      .params = absl::StrCat(
        "&query=", duckdb::StringUtil::URLEncode(sql),
        "&lookup_format=ArrowStream&lookup_structure=",
        duckdb::StringUtil::URLEncode(table.structure)),
      .body = std::move(body),
      .content_type = content_type,
      .timed = true,
      .bulk = true,
    },
    types, sources);
}

std::unique_ptr<catalog::RemoteSink> ClickHouseSession::Write(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  const catalog::WriteRequest& request) {
  return ClickHouseWrite(Channel(call.session), object, request);
}

void ClickHouseSession::Change(catalog::RemoteCall& call,
                               const duckdb::SQLStatement& statement,
                               const catalog::RemotePath& target) {
  const auto channel = Channel(call.session);
  if (statement.type == duckdb::StatementType::DROP_STATEMENT &&
      target.size() == 1 &&
      !statement.Cast<duckdb::DropStatement>().info.cascade) {
    ReadClickHouse(
      channel, "looking into a database",
      absl::StrCat("SELECT name FROM system.tables WHERE database = ",
                   ClickHouseText(target.front()), " LIMIT 1"),
      [&](const duckdb::DataChunk&) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
          ERR_MSG("cannot drop schema \"", target.front(),
                  "\" because other objects depend on it"),
          ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
      });
  }
  const auto object = statement.type == duckdb::StatementType::ALTER_STATEMENT
                        ? catalog::DescribeRemote(call.session, State().server,
                                                  target, nullptr)
                        : nullptr;
  const auto sql = ClickHouseStatement(call.session, call.server, statement,
                                       target, object.get());
  ClickHouseExecute(channel, {
                               .op = "running DDL",
                               .sql = sql,
                               .writes = true,
                             });
}

std::shared_ptr<catalog::RemoteObject> ClickHouseSession::DescribeQuery(
  catalog::RemoteCall& call, const std::string& text, bool) {
  auto own = std::make_shared<ClickHouseOwn>();
  auto query = std::make_shared<catalog::RemoteObject>(
    catalog::RemoteObject{.text = text});
  own->from = absl::StrCat("(", text, "\n)");
  try {
    ReadClickHouse(Channel(call.session), "describing a query",
                   absl::StrCat("DESCRIBE ", own->from),
                   [&](const duckdb::DataChunk& chunk) {
                     for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
                       AddClickHouseColumn(*query, *own,
                                           std::string{TextAt(chunk, 0, row)},
                                           std::string{TextAt(chunk, 1, row)},
                                           _settings->binary_as_blob);
                     }
                   });
  } catch (const irs::SqlException& e) {
    if (e.error().errcode != ERRCODE_SYNTAX_ERROR) {
      throw;
    }
  }
  query->own = std::move(own);
  return query;
}

SqlParts ClickHouseSession::Split(catalog::RemoteCall& call,
                                  const catalog::RemoteObject& object,
                                  uint32_t readers) {
  const auto& key = OwnOf(object).split_key;
  const auto count =
    std::min<uint64_t>(readers, object.rows.value_or(0) / kSplitRows);
  if (count < 2 || key.empty()) {
    return {};
  }
  std::vector<std::string> marks;
  try {
    ReadClickHouse(
      Channel(call.session), "splitting a scan",
      absl::StrCat("SELECT toString(", key, ") FROM mergeTreeIndex(",
                   ClickHouseText(object.path.front()), ", ",
                   ClickHouseText(object.path.back()), ") ORDER BY ", key),
      [&](const duckdb::DataChunk& chunk) {
        irs::containers::ReserveMore(marks, chunk.size());
        for (duckdb::idx_t row = 0; row != chunk.size(); ++row) {
          marks.emplace_back(TextAt(chunk, 0, row));
        }
      });
  } catch (const irs::SqlException&) {
    return {};
  }
  std::vector<std::string_view> bounds;
  bounds.reserve(count - 1);
  for (uint64_t i = 1; i != count && !marks.empty(); ++i) {
    const std::string_view bound = marks[marks.size() * i / count];
    if (bounds.empty() || bounds.back() != bound) {
      bounds.push_back(bound);
    }
  }
  if (bounds.empty()) {
    return {};
  }
  SqlParts parts;
  parts.conditions.reserve(bounds.size() + 1);
  std::string from;
  for (const auto bound : bounds) {
    const auto end = ClickHouseText(bound);
    parts.conditions.push_back(absl::StrCat(from, from.empty() ? "" : " AND ",
                                            key, " < ", end));
    from = absl::StrCat(key, " >= ", end);
  }
  parts.conditions.push_back(std::move(from));
  return parts;
}

std::unique_ptr<SqlCursor> ClickHouseSession::Open(const SqlRead& read, bool) {
  if (read.object.columns.empty()) {
    catalog::RequireWritable(*this);
  }
  return std::make_unique<Cursor>(Channel(read.context), read);
}

}  // namespace sdb::remote
