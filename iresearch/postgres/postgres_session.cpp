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

#include "iresearch/postgres/postgres_session.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <utility>

#include "iresearch/postgres/postgres_reader.hpp"
#include "iresearch/postgres/postgres_statement.hpp"
#include "iresearch/postgres/postgres_writer.hpp"

namespace sdb::remote {
namespace {

constexpr uint64_t kLastPage = 4294967295;
constexpr uint64_t kPagesPerTask = 1000;
constexpr int kGeneratedColumns = 12;
constexpr int kFastPageRanges = 14;

struct Field {
  enum : size_t {
    Relation,
    Kind,
    HasChildren,
    Pages,
    Rows,
    Column,
    Number,
    NotNull,
    Generated,
    Modifier,
    Dimensions,
    TypeSchema,
    Type,
    TypeKind,
    ElementKind,
    TypeText,
    Default,
    ColumnComment,
    Comment,
  };
};

std::span<const SqlVirtualColumn> RowIds(bool parts) {
  static const SqlVirtualColumn kColumns[] = {
    {.column = duckdb::COLUMN_IDENTIFIER_CTID, .select = "ctid"},
    {.column = duckdb::COLUMN_IDENTIFIER_ROW_ID, .select = "ctid"},
    {.column = duckdb::COLUMN_IDENTIFIER_TABLE_OID, .select = "tableoid"},
  };
  return std::span{kColumns}.first(parts ? 3 : 2);
}

std::string Named(std::string_view column, std::string_view name) {
  return name.empty() ? std::string{}
                      : absl::StrCat(" AND ", column, " = ", QuotedText(name));
}

std::string SchemasSql(const std::vector<std::string>& shown, bool standard) {
  const std::string_view column = standard ? "schema_name" : "nspname";
  return absl::StrCat(
    "SELECT ", column, " FROM ",
    standard ? "information_schema.schemata" : "pg_catalog.pg_namespace",
    " WHERE ", column,
    shown.empty()
      ? absl::StrCat(" NOT LIKE 'pg\\_%' AND ", column,
                     " <> 'information_schema'")
      : absl::StrCat(" IN (",
                     absl::StrJoin(shown, ", ",
                                   [](std::string* out, const auto& name) {
                                     kPostgresDialect.AppendText(*out, name);
                                   }),
                     ")"),
    " ORDER BY ", column);
}

std::string SchemaSql(std::string_view schema, bool standard) {
  return absl::StrCat("SELECT 1 FROM ",
                      standard
                        ? "information_schema.schemata WHERE schema_name = "
                        : "pg_catalog.pg_namespace WHERE nspname = ",
                      QuotedText(schema));
}

std::string StandardColumnsSql(std::string_view schema, std::string_view name) {
  return absl::StrCat(
    "SELECT table_name, '', 'f', 0, -1, column_name, ordinal_position, "
    "CASE WHEN is_nullable = 'NO' THEN 't' ELSE 'f' END, 'f', -1, 0, NULL, "
    "data_type, NULL, NULL, data_type, column_default, NULL, NULL "
    "FROM information_schema.columns WHERE table_schema = ",
    QuotedText(schema), Named("table_name", name),
    " ORDER BY table_name, ordinal_position");
}

std::string ColumnsSql(std::string_view schema, std::string_view name,
                       int version) {
  return absl::StrCat(
    "SELECT c.relname, c.relkind, c.relhassubclass, c.relpages, c.reltuples, "
    "a.attname, a.attnum, a.attnotnull, ",
    version >= kGeneratedColumns ? "a.attgenerated <> ''" : "false",
    ", a.atttypmod, a.attndims, tn.nspname, t.typname, t.typtype, e.typtype, "
    "pg_catalog.format_type(a.atttypid, a.atttypmod), "
    "pg_catalog.pg_get_expr(d.adbin, d.adrelid), ca.description, "
    "cc.description\n"
    "FROM pg_catalog.pg_class c\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > "
    "0 AND NOT a.attisdropped\n"
    "LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid\n"
    "LEFT JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace\n"
    "LEFT JOIN pg_catalog.pg_type e ON e.oid = t.typelem\n"
    "LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = c.oid AND d.adnum = "
    "a.attnum\n"
    "LEFT JOIN pg_catalog.pg_description ca ON ca.objoid = c.oid AND "
    "ca.classoid = 'pg_catalog.pg_class'::regclass AND ca.objsubid = "
    "a.attnum\n"
    "LEFT JOIN pg_catalog.pg_description cc ON cc.objoid = c.oid AND "
    "cc.classoid = 'pg_catalog.pg_class'::regclass AND cc.objsubid = 0\n"
    "WHERE c.relkind IN ('r', 'v', 'm', 'f', 'p') AND n.nspname = ",
    QuotedText(schema), Named("c.relname", name),
    "\nORDER BY c.relname, a.attnum");
}

std::string KeysSql(std::string_view schema, std::string_view name) {
  return absl::StrCat(
    "SELECT c.relname, k.contype, k.conkey\n"
    "FROM pg_catalog.pg_constraint k\n"
    "JOIN pg_catalog.pg_class c ON c.oid = k.conrelid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE k.contype IN ('p', 'u') AND n.nspname = ",
    QuotedText(schema), Named("c.relname", name),
    "\nORDER BY c.relname, k.contype, k.oid");
}

std::string EnumsSql(std::string_view schema, std::string_view name) {
  return absl::StrCat(
    "SELECT t.typname, e.enumlabel\n"
    "FROM pg_catalog.pg_enum e\n"
    "JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace\n"
    "WHERE n.nspname = ",
    QuotedText(schema), Named("t.typname", name),
    "\nORDER BY t.typname, e.enumsortorder");
}

std::string CompositesSql(std::string_view schema, std::string_view name) {
  return absl::StrCat(
    "SELECT t.typname, a.attname, a.atttypmod, a.attndims, sn.nspname, "
    "s.typname, s.typtype, e.typtype\n"
    "FROM pg_catalog.pg_type t\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace\n"
    "JOIN pg_catalog.pg_class c ON c.oid = t.typrelid\n"
    "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND "
    "NOT a.attisdropped\n"
    "JOIN pg_catalog.pg_type s ON s.oid = a.atttypid\n"
    "JOIN pg_catalog.pg_namespace sn ON sn.oid = s.typnamespace\n"
    "LEFT JOIN pg_catalog.pg_type e ON e.oid = s.typelem\n"
    "WHERE t.typtype = 'c' AND n.nspname = ",
    QuotedText(schema),
    name.empty() ? " AND c.relkind = 'c'" : Named("t.typname", name),
    "\nORDER BY t.typname, a.attnum");
}

std::string IndexesSql(std::string_view schema) {
  return absl::StrCat(
    "SELECT c.relname\n"
    "FROM pg_catalog.pg_class c\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE c.relkind IN ('i', 'I') AND n.nspname = ",
    QuotedText(schema), "\nORDER BY c.relname");
}

template<typename T>
T NumberOf(std::string_view text, T otherwise) {
  T number;
  return absl::SimpleAtoi(text, &number) ? number : otherwise;
}

char LetterOf(std::string_view text) noexcept {
  return text.empty() ? '\0' : text.front();
}

std::string TypeNameOf(std::string_view schema, std::string_view name) {
  return schema == "public"
           ? duckdb::SQLIdentifier::ToString(name)
           : absl::StrCat(duckdb::SQLIdentifier::ToString(schema), ".",
                          duckdb::SQLIdentifier::ToString(name));
}

duckdb::virtual_column_map_t VirtualColumns(bool parts) {
  duckdb::virtual_column_map_t columns;
  const auto add = [&](duckdb::column_t column, std::string_view name,
                       duckdb::LogicalType type) {
    columns.try_emplace(column, duckdb::Identifier{name}, std::move(type));
  };
  add(duckdb::COLUMN_IDENTIFIER_CTID, "ctid", irs::pg::TID());
  add(duckdb::COLUMN_IDENTIFIER_ROW_ID, "rowid", duckdb::LogicalType::BIGINT);
  if (parts) {
    add(duckdb::COLUMN_IDENTIFIER_TABLE_OID, "tableoid", irs::pg::OID());
  }
  return columns;
}

uint64_t PagesPerTask(duckdb::ClientContext& context) {
  duckdb::Value value;
  if (!context.TryGetCurrentSetting("pg_pages_per_task", value) ||
      value.IsNull()) {
    return kPagesPerTask;
  }
  const uint64_t pages = duckdb::UBigIntValue::Get(value);
  return pages == 0 ? kPagesPerTask : pages;
}

bool SplitsByPages(duckdb::ClientContext& context) {
  duckdb::Value value;
  return context.TryGetCurrentSetting("pg_use_ctid_scan", value) &&
         !value.IsNull() && duckdb::BooleanValue::Get(value);
}

}  // namespace

std::vector<irs::pg::Result> PostgresSession::Ask(catalog::RemoteCall& call,
                                                  std::string_view sql) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&_transaction.Mutex()};
  return _transaction.Use(call.session, nullptr).RunAll(sql);
}

bool PostgresSession::Shows(std::string_view schema) const {
  const auto& shown = _source.Settings().schemas;
  return shown.empty() || absl::c_linear_search(shown, schema);
}

duckdb::LogicalType PostgresSession::TypeOf(catalog::RemoteCall& call,
                                            const PostgresTypeRow& row,
                                            PostgresType& type,
                                            uint64_t& version) {
  return FromPostgres(
    row, type, [&](std::string_view schema, std::string_view name) {
      auto found = catalog::DescribeRemote(
        call.session, State().server,
        {std::string{schema}, std::string{name}}, nullptr,
        catalog::NameSet::Types);
      if (found) {
        version = absl::HashOf(version, found->version);
      }
      return found;
    });
}

void PostgresSession::AddEnums(
  const irs::pg::Result& rows, std::string_view schema,
  absl::FunctionRef<void(catalog::RemoteObject)> found) const {
  for (size_t row = 0; row != rows.Rows();) {
    const auto name = rows.Value(row, 0);
    const auto begin = row;
    while (row != rows.Rows() && rows.Value(row, 0) == name) {
      ++row;
    }
    duckdb::Vector labels{duckdb::LogicalType::VARCHAR, row - begin};
    uint64_t version = 1;
    for (auto i = begin; i != row; ++i) {
      const auto label = rows.Value(i, 1);
      labels.SetValue(i - begin, duckdb::Value{std::string{label}});
      version = absl::HashOf(version, label);
    }
    auto own = std::make_shared<PostgresOwn>();
    own->types.emplace_back();
    catalog::RemoteObject type{
      .path = {std::string{schema}, std::string{name}},
      .own = std::move(own),
      .version = version,
      .kind = catalog::RemoteKind::Type,
    };
    type.columns.push_back({
      .type = duckdb::LogicalType::ENUM(labels, row - begin)
                .WithServer(_source.Number(), TypeNameOf(schema, name)),
    });
    found(std::move(type));
  }
}

void PostgresSession::AddComposites(
  catalog::RemoteCall& call, const irs::pg::Result& rows,
  std::string_view schema,
  absl::FunctionRef<void(catalog::RemoteObject)> found) {
  for (size_t row = 0; row != rows.Rows();) {
    const auto name = rows.Value(row, 0);
    duckdb::child_list_t<duckdb::LogicalType> fields;
    PostgresType remote;
    uint64_t version = 2;
    for (; row != rows.Rows() && rows.Value(row, 0) == name; ++row) {
      for (size_t i = 1; i != rows.Columns(); ++i) {
        version = absl::HashOf(version, rows.Value(row, i));
      }
      auto type = TypeOf(call,
                         {
                           .schema = rows.Value(row, 4),
                           .name = rows.Value(row, 5),
                           .modifier = NumberOf<int32_t>(rows.Value(row, 2), -1),
                           .dimensions =
                             NumberOf<uint32_t>(rows.Value(row, 3), 0),
                           .kind = LetterOf(rows.Value(row, 6)),
                           .element_kind = LetterOf(rows.Value(row, 7)),
                         },
                         remote.children.emplace_back(), version);
      fields.emplace_back(duckdb::Identifier{rows.Value(row, 1)},
                          std::move(type));
    }
    auto own = std::make_shared<PostgresOwn>();
    own->types.push_back(std::move(remote));
    catalog::RemoteObject type{
      .path = {std::string{schema}, std::string{name}},
      .own = std::move(own),
      .version = version,
      .kind = catalog::RemoteKind::Type,
    };
    type.columns.push_back({
      .type = duckdb::LogicalType::STRUCT(std::move(fields))
                .WithServer(_source.Number(), TypeNameOf(schema, name)),
    });
    found(std::move(type));
  }
}

void PostgresSession::AddRelations(
  catalog::RemoteCall& call, const irs::pg::Result& columns,
  const irs::pg::Result& keys, std::string_view schema,
  absl::FunctionRef<void(catalog::RemoteObject)> found) {
  const bool standard = _source.Settings().information_schema;
  size_t key = 0;
  for (size_t row = 0; row != columns.Rows();) {
    const auto name = columns.Value(row, Field::Relation);
    const char kind = LetterOf(columns.Value(row, Field::Kind));
    const bool has_children = columns.Value(row, Field::HasChildren) == "t";
    const auto pages = NumberOf<int64_t>(columns.Value(row, Field::Pages), 0);
    double rows = -1;
    if (!absl::SimpleAtod(columns.Value(row, Field::Rows), &rows)) {
      rows = -1;
    }
    auto own = std::make_shared<PostgresOwn>();
    catalog::RemoteObject object{
      .path = {std::string{schema}, std::string{name}},
      .comment = std::string{columns.Value(row, Field::Comment)},
    };
    AppendPath(kPostgresDialect, own->from, object.path);
    if (kind == 'v') {
      object.kind = catalog::RemoteKind::View;
    } else {
      const bool stored = kind == 'r' || kind == 'm';
      const bool parts = kind != 0 && (!stored || has_children);
      own->virtual_columns = RowIds(parts);
      own->plain_table = stored && !parts;
      own->pages = stored && pages > 0 ? static_cast<uint64_t>(pages) : 0;
      object.virtual_columns = VirtualColumns(parts);
      object.row_identity = catalog::RowIdentity::InTransaction;
      object.row_id.push_back(irs::pg::TID());
      object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_CTID);
      if (parts) {
        object.row_id.push_back(irs::pg::OID());
        object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_TABLE_OID);
      }
      if (rows >= 0 && pages > 0) {
        object.rows = static_cast<uint64_t>(rows);
      }
    }
    object.version = absl::HashOf(uint64_t{3}, kind, has_children,
                                  std::string_view{object.comment});
    irs::containers::FlatHashMap<int32_t, uint32_t> positions;
    for (; row != columns.Rows() &&
           columns.Value(row, Field::Relation) == name;
         ++row) {
      if (columns.IsNull(row, Field::Column)) {
        continue;
      }
      for (size_t i = Field::Column; i != Field::Comment; ++i) {
        object.version =
          absl::HashOf(object.version, columns.Value(row, i));
      }
      positions.emplace(
        NumberOf<int32_t>(columns.Value(row, Field::Number), 0),
        static_cast<uint32_t>(object.columns.size()));
      const auto type_name = columns.Value(row, Field::Type);
      auto& remote = own->types.emplace_back();
      auto& column = object.columns.emplace_back(catalog::RemoteColumn{
        .name = std::string{columns.Value(row, Field::Column)},
        .remote_type = std::string{columns.Value(row, Field::TypeText)},
        .default_text = std::string{columns.Value(row, Field::Default)},
        .comment = std::string{columns.Value(row, Field::ColumnComment)},
        .type = TypeOf(
          call,
          {
            .schema = columns.Value(row, Field::TypeSchema),
            .name = standard ? PostgresTypeName(type_name) : type_name,
            .modifier =
              NumberOf<int32_t>(columns.Value(row, Field::Modifier), -1),
            .dimensions =
              NumberOf<uint32_t>(columns.Value(row, Field::Dimensions), 0),
            .kind = LetterOf(columns.Value(row, Field::TypeKind)),
            .element_kind = LetterOf(columns.Value(row, Field::ElementKind)),
          },
          remote, object.version),
        .not_null = columns.Value(row, Field::NotNull) == "t",
        .generated = columns.Value(row, Field::Generated) == "t",
      });
      column.comparable =
        column.type.id() != duckdb::LogicalTypeId::VARCHAR ||
        ComparesAsText(remote.oid);
      auto quoted = QuotedName(column.name);
      const auto cast = PostgresReadCast(column.type, remote);
      auto select = cast ? absl::StrCat(quoted, *cast) : std::string{};
      own->columns.push_back(
        {.name = std::move(quoted), .select = std::move(select)});
    }
    for (; key < keys.Rows() && keys.Value(key, 0) <= name; ++key) {
      if (keys.Value(key, 0) != name) {
        continue;
      }
      const bool primary = keys.Value(key, 1) == "p";
      std::vector<uint32_t> positions_of_key;
      const auto numbers = keys.Value(key, 2);
      for (const std::string_view number : absl::StrSplit(
             numbers, absl::ByAnyChar("{,}"), absl::SkipEmpty{})) {
        if (const auto it = positions.find(NumberOf<int32_t>(number, 0));
            it != positions.end()) {
          positions_of_key.push_back(it->second);
        }
      }
      object.primary_key |= primary;
      object.version = absl::HashOf(object.version, primary, numbers);
      object.keys.push_back(std::move(positions_of_key));
    }
    object.own = std::move(own);
    found(std::move(object));
  }
}

void PostgresSession::List(
  catalog::RemoteCall& call, const catalog::RemotePath& parent,
  absl::FunctionRef<void(catalog::RemoteObject)> found) {
  const auto& settings = _source.Settings();
  const bool standard = settings.information_schema;
  if (parent.empty()) {
    const auto results = Ask(call, SchemasSql(settings.schemas, standard));
    for (size_t row = 0; row != results.front().Rows(); ++row) {
      found({
        .path = {std::string{results.front().Value(row, 0)}},
        .kind = catalog::RemoteKind::Namespace,
      });
    }
    return;
  }
  const std::string_view schema = parent.front();
  if (!Shows(schema)) {
    return;
  }
  if (standard) {
    AddRelations(call, Ask(call, StandardColumnsSql(schema, {})).front(), {},
                 schema, found);
    return;
  }
  const auto results =
    Ask(call, absl::StrCat(EnumsSql(schema, {}), ";\n",
                           CompositesSql(schema, {}), ";\n",
                           ColumnsSql(schema, {}, _source.Version()), ";\n",
                           KeysSql(schema, {}), ";\n", IndexesSql(schema)));
  AddEnums(results[0], schema, found);
  AddComposites(call, results[1], schema, found);
  AddRelations(call, results[2], results[3], schema, found);
  for (size_t row = 0; row != results[4].Rows(); ++row) {
    found({
      .path = {std::string{schema}, std::string{results[4].Value(row, 0)}},
      .kind = catalog::RemoteKind::Index,
    });
  }
}

std::shared_ptr<catalog::RemoteObject> PostgresSession::Describe(
  catalog::RemoteCall& call, catalog::NameSet set,
  const catalog::RemotePath& path, const duckdb::BoundAtClause*) {
  const std::string_view schema = path.front();
  if (!Shows(schema)) {
    return nullptr;
  }
  const bool standard = _source.Settings().information_schema;
  std::shared_ptr<catalog::RemoteObject> described;
  const auto keep = [&](catalog::RemoteObject object) {
    described = std::make_shared<catalog::RemoteObject>(std::move(object));
  };
  switch (set) {
    case catalog::NameSet::Schemas:
      if (Ask(call, SchemaSql(schema, standard)).front().Rows() != 0) {
        keep({
          .path = path,
          .version = 1,
          .kind = catalog::RemoteKind::Namespace,
        });
      }
      break;
    case catalog::NameSet::Relations: {
      if (standard) {
        AddRelations(call,
                     Ask(call, StandardColumnsSql(schema, path.back())).front(),
                     {}, schema, keep);
        break;
      }
      const auto results =
        Ask(call, absl::StrCat(ColumnsSql(schema, path.back(), _source.Version()),
                               ";\n", KeysSql(schema, path.back())));
      AddRelations(call, results[0], results[1], schema, keep);
      break;
    }
    case catalog::NameSet::Types: {
      if (standard) {
        break;
      }
      const auto results =
        Ask(call, absl::StrCat(EnumsSql(schema, path.back()), ";\n",
                               CompositesSql(schema, path.back())));
      AddEnums(results[0], schema, keep);
      AddComposites(call, results[1], schema, keep);
      break;
    }
    default:
      break;
  }
  return described;
}

std::shared_ptr<catalog::RemoteObject> PostgresSession::Planned(
  catalog::RemoteCall&, const duckdb::SQLStatement& create,
  const catalog::RemotePath& target) {
  return PlannedTable(create, target);
}

std::unique_ptr<catalog::RemoteRows> PostgresSession::Fetch(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  std::span<const uint32_t> key, duckdb::DataChunk& values,
  std::span<const uint32_t> columns) {
  const auto& own = static_cast<const PostgresOwn&>(*object.own);
  std::string sql = "SELECT u.ord - 1";
  for (const auto column : columns) {
    absl::StrAppend(&sql, ", t.", SelectOf(object, column));
  }
  absl::StrAppend(&sql, " FROM unnest(");
  if (key.empty()) {
    absl::StrAppend(&sql, "$1::tid[]) WITH ORDINALITY AS u(id, ord) JOIN ",
                    own.from, " AS t ON t.ctid = u.id");
  } else {
    std::string names;
    std::string equal;
    for (size_t i = 0; i != key.size(); ++i) {
      absl::StrAppend(&sql, i == 0 ? "$" : ", $", i + 1,
                      "::", object.columns[key[i]].remote_type, "[]");
      absl::StrAppend(&names, "k", i, ", ");
      absl::StrAppend(&equal, i == 0 ? "t." : " AND t.",
                      own.columns[key[i]].name, " = u.k", i);
    }
    absl::StrAppend(&sql, ") WITH ORDINALITY AS u(", names, "ord) JOIN ",
                    own.from, " AS t ON ", equal);
  }
  const PostgresParameters parameters{call.session, values, key.empty()};
  irs::pg::Result result;
  _transaction.Fetch(call.session, object, [&](PostgresConnection& connection) {
    result = connection.Run(sql, parameters.Bind(), true);
  });
  return FetchedRows(call.session, object, columns, values.size(),
                     std::move(result));
}

catalog::FetchCost PostgresSession::Fetches(
  catalog::RemoteCall&, const catalog::RemoteObject& object) {
  if (!static_cast<const PostgresOwn&>(*object.own).plain_table ||
      _source.UsesText() ||
      _source.Settings().isolation == PostgresIsolation::ReadCommitted) {
    return catalog::FetchCost::None;
  }
  return _source.IsNear() ? catalog::FetchCost::Near : catalog::FetchCost::Far;
}

std::unique_ptr<catalog::RemoteSink> PostgresSession::Write(
  catalog::RemoteCall& call, const catalog::RemoteObject& object,
  const catalog::WriteRequest& request) {
  return WriteRows(call.session, _transaction, object, request);
}

void PostgresSession::Change(catalog::RemoteCall& call,
                             const duckdb::SQLStatement& statement,
                             const catalog::RemotePath& target) {
  const auto sql = PostgresStatement(call.server, statement, target);
  const duckdb::TaskScheduler::BlockingScope blocking;
  absl::MutexLock lock{&_transaction.Mutex()};
  _transaction.Changes(target);
  _transaction.Use(call.session, nullptr).Run(sql);
}

std::shared_ptr<catalog::RemoteObject> PostgresSession::DescribeQuery(
  catalog::RemoteCall& call, const std::string& text, bool in_transaction) {
  const auto described = [&] {
    if (!in_transaction) {
      return _transaction.Outside(call.session)->Describe(text);
    }
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    return _transaction.Use(call.session, nullptr).Describe(text);
  }();
  const auto parameters = described.ParameterTypes();
  auto own = std::make_shared<PostgresOwn>();
  own->parameter_types.assign(parameters.begin(), parameters.end());
  auto query = std::make_shared<catalog::RemoteObject>(catalog::RemoteObject{
    .text = text,
    .parameters = static_cast<uint32_t>(parameters.size()),
  });
  std::vector<std::string_view> casts;
  casts.reserve(described.Columns());
  query->columns.reserve(described.Columns());
  own->types.reserve(described.Columns());
  for (const auto& field : described.Fields()) {
    auto& remote = own->types.emplace_back();
    auto type = FromPostgres(
      {.oid = field.type, .modifier = field.modifier}, remote,
      [](std::string_view, std::string_view) { return nullptr; });
    casts.push_back(PostgresReadCast(type, remote).value_or(""));
    query->columns.push_back({
      .name = field.name,
      .remote_type = ComparesAsText(field.type) ? "text" : "",
      .type = std::move(type),
    });
  }
  SetQueryColumns(kPostgresDialect, *query, casts, *own);
  query->own = std::move(own);
  return query;
}

catalog::CommitResult PostgresSession::Commit(catalog::RemoteCall&) {
  return _transaction.Commit();
}

void PostgresSession::Rollback() noexcept { _transaction.Rollback(); }

SqlParts PostgresSession::Split(catalog::RemoteCall& call,
                                const catalog::RemoteObject& object, uint32_t) {
  const auto pages = static_cast<const PostgresOwn&>(*object.own).pages;
  const auto pages_per_task = PagesPerTask(call.session);
  if (pages <= pages_per_task || _source.Version() < kFastPageRanges ||
      !SplitsByPages(call.session)) {
    return {};
  }
  SqlParts parts{.snapshot = _transaction.Share(call.session, object)};
  if (parts.snapshot.empty()) {
    return {};
  }
  parts.conditions.reserve((pages + pages_per_task - 1) / pages_per_task);
  for (uint64_t page = 0; page < pages; page += pages_per_task) {
    const auto next = page + pages_per_task;
    parts.conditions.push_back(
      absl::StrCat("ctid BETWEEN '(", page, ",0)'::tid AND '(",
                   next < pages ? next : kLastPage, ",0)'::tid"));
  }
  return parts;
}

std::unique_ptr<SqlCursor> PostgresSession::Open(const SqlRead& read,
                                                 bool first) {
  const bool text = _source.UsesText();
  if (read.query && !read.query->in_transaction) {
    return ReadApart(_transaction.Outside(read.context), text, read);
  }
  if (!read.snapshot.empty()) {
    const bool always = first && _source.Settings().isolation ==
                                   PostgresIsolation::ReadCommitted;
    if (auto reader =
          _transaction.Reader(read.context, read.snapshot, always)) {
      return ReadApart(std::move(reader), text, read);
    }
    if (!first) {
      return nullptr;
    }
  }
  return ReadInTransaction(_transaction, read);
}

}  // namespace sdb::remote
