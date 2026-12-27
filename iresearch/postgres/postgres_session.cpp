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
#include <iresearch/database_connector/sql_session.hpp>
#include <iresearch/database_connector/sql_statement.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/client.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/postgres/postgres_dialect.hpp"
#include "iresearch/postgres/postgres_reader.hpp"
#include "iresearch/postgres/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_types.hpp"
#include "iresearch/postgres/postgres_writer.hpp"

namespace sdb::remote {
namespace {

using catalog::RemoteCall;
using catalog::RemoteObject;
using catalog::RemotePath;
using Found = absl::FunctionRef<void(RemoteObject)>;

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

const PostgresOwn& OwnOf(const RemoteObject& object) noexcept {
  return static_cast<const PostgresOwn&>(*object.own);
}

std::span<const SqlVirtualColumn> RowIds(bool parts) {
  static const SqlVirtualColumn kColumns[] = {
    {
      .column = duckdb::COLUMN_IDENTIFIER_CTID,
      .select = "ctid",
      .filters = &kPostgresRowIds,
    },
    {
      .column = duckdb::COLUMN_IDENTIFIER_ROW_ID,
      .select = "ctid",
      .filters = &kPostgresRowIds,
    },
    {.column = duckdb::COLUMN_IDENTIFIER_TABLE_OID, .select = "tableoid"},
  };
  return std::span{kColumns}.first(parts ? 3 : 2);
}

std::string SchemasSql(std::span<const std::string> shown, bool standard) {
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
                                     AppendText(kPostgresDialect, *out, name);
                                   }),
                     ")"),
    " ORDER BY ", column);
}

std::string SchemaSql(std::string_view schema, bool standard) {
  return absl::StrCat("SELECT 1 FROM ",
                      standard
                        ? "information_schema.schemata WHERE schema_name = "
                        : "pg_catalog.pg_namespace WHERE nspname = ",
                      QuotedText(kPostgresDialect, schema));
}

std::string StandardColumnsSql(std::string_view schema,
                               const NamePattern& name) {
  return absl::StrCat(
    "SELECT t.table_name, CASE WHEN t.table_type = 'VIEW' THEN 'v' ELSE '' "
    "END, 'f', 0, -1, c.column_name, c.ordinal_position, "
    "CASE WHEN c.is_nullable = 'NO' THEN 't' ELSE 'f' END, 'f', -1, 0, NULL, "
    "c.data_type, NULL, NULL, c.data_type, c.column_default, NULL, NULL\n"
    "FROM information_schema.tables t\n"
    "LEFT JOIN information_schema.columns c ON c.table_schema = t.table_schema "
    "AND c.table_name = t.table_name\n"
    "WHERE t.table_schema = ",
    QuotedText(kPostgresDialect, schema),
    AndNamed(kPostgresDialect, "t.table_name", name),
    "\nORDER BY t.table_name, c.ordinal_position");
}

std::string ColumnsSql(std::string_view schema, const NamePattern& name,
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
    QuotedText(kPostgresDialect, schema),
    AndNamed(kPostgresDialect, "c.relname", name),
    "\nORDER BY c.relname, a.attnum");
}

std::string KeysSql(std::string_view schema, const NamePattern& name) {
  return absl::StrCat(
    "SELECT c.relname, k.contype, k.conkey\n"
    "FROM pg_catalog.pg_constraint k\n"
    "JOIN pg_catalog.pg_class c ON c.oid = k.conrelid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE k.contype IN ('p', 'u') AND n.nspname = ",
    QuotedText(kPostgresDialect, schema),
    AndNamed(kPostgresDialect, "c.relname", name),
    "\nORDER BY c.relname, k.contype, k.oid");
}

std::string EnumsSql(std::string_view schema, const NamePattern& name) {
  return absl::StrCat(
    "SELECT t.typname, e.enumlabel\n"
    "FROM pg_catalog.pg_enum e\n"
    "JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace\n"
    "WHERE n.nspname = ",
    QuotedText(kPostgresDialect, schema),
    AndNamed(kPostgresDialect, "t.typname", name),
    "\nORDER BY t.typname, e.enumsortorder");
}

std::string CompositesSql(std::string_view schema, const NamePattern& name) {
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
    QuotedText(kPostgresDialect, schema),
    name.name.empty() ? " AND c.relkind = 'c'"
                      : AndNamed(kPostgresDialect, "t.typname", name),
    "\nORDER BY t.typname, a.attnum");
}

std::string IndexesSql(std::string_view schema, const NamePattern& name) {
  return absl::StrCat(
    "SELECT c.relname\n"
    "FROM pg_catalog.pg_class c\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE c.relkind IN ('i', 'I') AND n.nspname = ",
    QuotedText(kPostgresDialect, schema),
    AndNamed(kPostgresDialect, "c.relname", name), "\nORDER BY c.relname");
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

using TypeOf = absl::FunctionRef<duckdb::LogicalType(
  const PostgresTypeRow& row, PostgresType& type, uint64_t& version)>;

class SchemaReader final {
 public:
  SchemaReader(std::string_view schema, uint32_t source, bool standard,
               TypeOf type_of, Found found) noexcept
    : _schema{schema},
      _source{source},
      _standard{standard},
      _type_of{type_of},
      _found{found} {}

  void Enums(const irs::pg::Result& rows) const {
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
      AddType(name, version, duckdb::LogicalType::ENUM(labels, row - begin),
              {});
    }
  }

  void Composites(const irs::pg::Result& rows) const {
    for (size_t row = 0; row != rows.Rows();) {
      const auto name = rows.Value(row, 0);
      duckdb::child_list_t<duckdb::LogicalType> fields;
      PostgresType remote;
      uint64_t version = 2;
      for (; row != rows.Rows() && rows.Value(row, 0) == name; ++row) {
        for (size_t i = 1; i != rows.Columns(); ++i) {
          version = absl::HashOf(version, rows.Value(row, i));
        }
        auto type = _type_of(
          {
            .schema = rows.Value(row, 4),
            .name = rows.Value(row, 5),
            .modifier = NumberOf<int32_t>(rows.Value(row, 2), -1),
            .dimensions = NumberOf<uint32_t>(rows.Value(row, 3), 0),
            .kind = LetterOf(rows.Value(row, 6)),
            .element_kind = LetterOf(rows.Value(row, 7)),
          },
          remote.children.emplace_back(), version);
        fields.emplace_back(duckdb::Identifier{rows.Value(row, 1)},
                            std::move(type));
      }
      AddType(name, version, duckdb::LogicalType::STRUCT(std::move(fields)),
              std::move(remote));
    }
  }

  void Relations(const irs::pg::Result& columns,
                 const irs::pg::Result& keys) const {
    size_t key = 0;
    for (size_t row = 0; row != columns.Rows();) {
      const auto name = columns.Value(row, Field::Relation);
      auto own = std::make_unique<PostgresOwn>();
      auto object = Relation(columns, row, *own);
      irs::containers::FlatHashMap<int32_t, uint32_t> positions;
      for (;
           row != columns.Rows() && columns.Value(row, Field::Relation) == name;
           ++row) {
        if (!columns.IsNull(row, Field::Column)) {
          positions.emplace(
            NumberOf<int32_t>(columns.Value(row, Field::Number), 0),
            static_cast<uint32_t>(object.columns.size()));
          AddColumn(columns, row, object, *own);
        }
      }
      for (; key < keys.Rows() && keys.Value(key, 0) <= name; ++key) {
        if (keys.Value(key, 0) == name) {
          AddKey(keys.Value(key, 1) == "p", keys.Value(key, 2), positions,
                 object);
        }
      }
      object.own = std::move(own);
      _found(std::move(object));
    }
  }

  void Indexes(const irs::pg::Result& rows) const {
    for (size_t row = 0; row != rows.Rows(); ++row) {
      _found({
        .path = {std::string{_schema}, std::string{rows.Value(row, 0)}},
        .kind = catalog::RemoteKind::Index,
      });
    }
  }

 private:
  void AddType(std::string_view name, uint64_t version,
               const duckdb::LogicalType& type, PostgresType remote) const {
    auto own = std::make_unique<PostgresOwn>();
    own->types.push_back(std::move(remote));
    RemoteObject object{
      .path = {std::string{_schema}, std::string{name}},
      .own = std::move(own),
      .version = version,
      .kind = catalog::RemoteKind::Type,
    };
    object.columns.push_back({
      .type = type.WithServer(_source, TypeNameOf(_schema, name)),
    });
    _found(std::move(object));
  }

  RemoteObject Relation(const irs::pg::Result& columns, size_t row,
                        PostgresOwn& own) const {
    const char kind = LetterOf(columns.Value(row, Field::Kind));
    const bool has_children = columns.Value(row, Field::HasChildren) == "t";
    const auto pages = NumberOf<int64_t>(columns.Value(row, Field::Pages), 0);
    RemoteObject object{
      .path = {std::string{_schema},
               std::string{columns.Value(row, Field::Relation)}},
      .comment = std::string{columns.Value(row, Field::Comment)},
    };
    AppendPath(kPostgresDialect, own.from, object.path);
    object.version = absl::HashOf(uint64_t{3}, kind, has_children,
                                  std::string_view{object.comment});
    if (kind == 'v') {
      object.kind = catalog::RemoteKind::View;
      return object;
    }
    const bool stored = kind == 'r' || kind == 'm';
    const bool parts = kind != 0 && (!stored || has_children);
    own.virtual_columns = RowIds(parts);
    own.plain_table = stored && !parts;
    own.pages = stored && pages > 0 ? static_cast<uint64_t>(pages) : 0;
    object.virtual_columns = VirtualColumns(parts);
    object.row_identity = catalog::RowIdentity::InTransaction;
    object.row_id.push_back(irs::pg::TID());
    object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_CTID);
    if (parts) {
      object.row_id.push_back(irs::pg::OID());
      object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_TABLE_OID);
    }
    if (double rows = -1;
        pages > 0 && absl::SimpleAtod(columns.Value(row, Field::Rows), &rows) &&
        rows >= 0) {
      object.rows = static_cast<uint64_t>(rows);
    }
    return object;
  }

  void AddColumn(const irs::pg::Result& columns, size_t row,
                 RemoteObject& object, PostgresOwn& own) const {
    for (size_t i = Field::Column; i != Field::Comment; ++i) {
      object.version = absl::HashOf(object.version, columns.Value(row, i));
    }
    const auto type_name = columns.Value(row, Field::Type);
    auto& remote = own.types.emplace_back();
    auto type = _type_of(
      {
        .schema = columns.Value(row, Field::TypeSchema),
        .name = _standard ? PostgresTypeName(type_name) : type_name,
        .modifier = NumberOf<int32_t>(columns.Value(row, Field::Modifier), -1),
        .dimensions =
          NumberOf<uint32_t>(columns.Value(row, Field::Dimensions), 0),
        .kind = LetterOf(columns.Value(row, Field::TypeKind)),
        .element_kind = LetterOf(columns.Value(row, Field::ElementKind)),
        .column = true,
      },
      remote, object.version);
    const auto name = columns.Value(row, Field::Column);
    auto quoted = QuotedName(kPostgresDialect, name);
    const auto cast = PostgresReadCast(type, remote);
    auto select = cast ? absl::StrCat(quoted, *cast) : std::string{};
    own.columns.push_back(
      {.name = std::move(quoted), .select = std::move(select)});
    const bool comparable = remote.read != PostgresType::Read::Vector &&
                            (type.id() != duckdb::LogicalTypeId::VARCHAR ||
                             ComparesAsText(remote.oid));
    const bool not_null = columns.Value(row, Field::NotNull) == "t";
    const char kind = LetterOf(columns.Value(row, Field::TypeKind));
    object.columns.push_back({
      .name = std::string{name},
      .remote_type = std::string{columns.Value(row, Field::TypeText)},
      .default_text = std::string{columns.Value(row, Field::Default)},
      .comment = std::string{columns.Value(row, Field::ColumnComment)},
      .type = std::move(type),
      .not_null = not_null,
      .generated = columns.Value(row, Field::Generated) == "t",
      .comparable = comparable,
      .hidden_default = object.kind == catalog::RemoteKind::View ||
                        !columns.IsNull(row, Field::Default) || not_null ||
                        kind == 'd' || kind == '\0',
    });
  }

  static void AddKey(
    bool primary, std::string_view numbers,
    const irs::containers::FlatHashMap<int32_t, uint32_t>& positions,
    RemoteObject& object) {
    auto& key = object.keys.emplace_back();
    for (const std::string_view number :
         absl::StrSplit(numbers, absl::ByAnyChar("{,}"), absl::SkipEmpty{})) {
      if (const auto it = positions.find(NumberOf<int32_t>(number, 0));
          it != positions.end()) {
        key.push_back(it->second);
      }
    }
    object.primary_key |= primary;
    object.version = absl::HashOf(object.version, primary, numbers);
  }

  const std::string_view _schema;
  const uint32_t _source;
  const bool _standard;
  const TypeOf _type_of;
  const Found _found;
};

class PostgresSession final : public SqlSession {
 public:
  PostgresSession(PostgresSource& source, bool read_only) noexcept
    : SqlSession{kPostgresDialect},
      _source{source},
      _transaction{source, State(), read_only} {}

  void List(RemoteCall& call, const RemotePath& parent, std::string_view like,
            Found found) final {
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
    const NamePattern name{like, true};
    ReadSchema(call, schema, found, [&](const SchemaReader& reader) {
      if (standard) {
        reader.Relations(Ask(call, StandardColumnsSql(schema, name)).front(),
                         {});
        return;
      }
      const auto results = Ask(
        call,
        absl::StrCat(EnumsSql(schema, name), ";\n", CompositesSql(schema, name),
                     ";\n", ColumnsSql(schema, name, _source.Version()), ";\n",
                     KeysSql(schema, name), ";\n", IndexesSql(schema, name)));
      reader.Enums(results[0]);
      reader.Composites(results[1]);
      reader.Relations(results[2], results[3]);
      reader.Indexes(results[4]);
    });
  }

  std::optional<RemoteObject> Describe(RemoteCall& call, catalog::NameSet set,
                                       const RemotePath& path,
                                       const duckdb::BoundAtClause*) final {
    const std::string_view schema = path.front();
    const NamePattern name{path.back()};
    std::optional<RemoteObject> described;
    if (!Shows(schema)) {
      return described;
    }
    const bool standard = _source.Settings().information_schema;
    if (set == catalog::NameSet::Schemas) {
      if (Ask(call, SchemaSql(schema, standard)).front().Rows() != 0) {
        described = RemoteObject{
          .path = path,
          .version = 1,
          .kind = catalog::RemoteKind::Namespace,
        };
      }
      return described;
    }
    const auto keep = [&](RemoteObject object) {
      described = std::move(object);
    };
    ReadSchema(call, schema, keep, [&](const SchemaReader& reader) {
      if (set == catalog::NameSet::Relations && standard) {
        reader.Relations(Ask(call, StandardColumnsSql(schema, name)).front(),
                         {});
      } else if (set == catalog::NameSet::Relations) {
        const auto results =
          Ask(call, absl::StrCat(ColumnsSql(schema, name, _source.Version()),
                                 ";\n", KeysSql(schema, name), ";\n",
                                 IndexesSql(schema, name)));
        reader.Relations(results[0], results[1]);
        reader.Indexes(results[2]);
      } else if (set == catalog::NameSet::Types && !standard) {
        const auto results =
          Ask(call, absl::StrCat(EnumsSql(schema, name), ";\n",
                                 CompositesSql(schema, name)));
        reader.Enums(results[0]);
        reader.Composites(results[1]);
      }
    });
    return described;
  }

  std::unique_ptr<catalog::RemoteRows> Fetch(
    RemoteCall& call, const RemoteObject& object, std::span<const uint32_t> key,
    duckdb::DataChunk& values, std::span<const uint32_t> columns) final {
    const auto& own = OwnOf(object);
    std::string sql = "SELECT u.ord - 1";
    for (const auto column : columns) {
      absl::StrAppend(&sql, ", t.", SelectOf(object, column));
    }
    sql += " FROM unnest(";
    if (key.empty()) {
      absl::StrAppend(&sql, "$1::tid[]) WITH ORDINALITY AS u(id, ord) JOIN ",
                      own.from, " AS t ON t.ctid = u.id");
    } else {
      std::string names;
      std::string equal;
      for (size_t i = 0; i != key.size(); ++i) {
        const std::string_view type = object.columns[key[i]].remote_type;
        const bool text = KeyIsSentAsText(values.data[i].GetType());
        absl::StrAppend(&sql, i == 0 ? "$" : ", $", i + 1,
                        "::", text ? "text" : type, "[]");
        absl::StrAppend(&names, "k", i, ", ");
        absl::StrAppend(&equal, i == 0 ? "t." : " AND t.",
                        own.columns[key[i]].name, " = u.k", i, text ? "::" : "",
                        own.types[key[i]].read == PostgresType::Read::Vector
                          ? "real[]::"
                          : "",
                        text ? type : "");
      }
      absl::StrAppend(&sql, ") WITH ORDINALITY AS u(", names, "ord) JOIN ",
                      own.from, " AS t ON ", equal);
    }
    const PostgresParameters parameters{call.session, values, key.empty()};
    irs::pg::Result result;
    _transaction.Fetch(call.session, object,
                       [&](PostgresConnection& connection) {
                         result = connection.Run(sql, parameters.Bind(), true);
                       });
    return FetchedRows(call.session, object, columns, values.size(),
                       std::move(result));
  }

  catalog::FetchCost Fetches(RemoteCall&, const RemoteObject& object) final {
    if (!OwnOf(object).plain_table || _source.UsesText() ||
        _source.Settings().isolation == PostgresIsolation::ReadCommitted ||
        _transaction.HasChanged(object)) {
      return catalog::FetchCost::None;
    }
    return _source.IsNear() ? catalog::FetchCost::Near
                            : catalog::FetchCost::Far;
  }

  std::unique_ptr<catalog::RemoteSink> Write(
    RemoteCall& call, const RemoteObject& object,
    const catalog::WriteRequest& request) final {
    return WriteRows(call.session, _transaction, object, request);
  }

  void Change(RemoteCall& call, const duckdb::SQLStatement& statement,
              const RemotePath& target) final {
    const auto sql = StatementText(kPostgresDialect, call, statement, target);
    if (!sql.empty()) {
      _transaction.Change(call.session, target, sql);
    }
  }

  RemoteObject DescribeQuery(RemoteCall& call, std::string_view text,
                             bool in_transaction) final {
    const auto described = [&] {
      if (!in_transaction) {
        return _transaction.Outside(call.session)->Describe(text);
      }
      const duckdb::TaskScheduler::BlockingScope blocking;
      absl::MutexLock lock{&_transaction.Mutex()};
      return _transaction.Use(call.session, nullptr).Describe(text);
    }();
    const auto parameters = described.ParameterTypes();
    auto own = std::make_unique<PostgresOwn>();
    own->parameter_types.assign(parameters.begin(), parameters.end());
    RemoteObject query{
      .text = std::string{text},
      .parameters = static_cast<uint32_t>(parameters.size()),
    };
    std::vector<std::string_view> casts;
    casts.reserve(described.Columns());
    query.columns.reserve(described.Columns());
    own->types.reserve(described.Columns());
    for (const auto& field : described.Fields()) {
      auto& remote = own->types.emplace_back();
      auto type = FromPostgres(
        {.oid = field.type, .modifier = field.modifier}, remote,
        [](std::string_view, std::string_view) { return nullptr; });
      casts.push_back(PostgresReadCast(type, remote).value_or(""));
      query.columns.push_back({
        .name = field.name,
        .remote_type = ComparesAsText(field.type) ? "text" : "",
        .type = std::move(type),
      });
    }
    SetQueryColumns(kPostgresDialect, query, casts, *own);
    query.own = std::move(own);
    return query;
  }

  catalog::CommitResult Commit(RemoteCall&) final {
    return _transaction.Commit();
  }
  void Rollback() noexcept final { _transaction.Rollback(); }

  std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool first) final {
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

 private:
  std::vector<irs::pg::Result> Ask(RemoteCall& call, std::string_view sql) {
    const duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_transaction.Mutex()};
    return _transaction.Use(call.session, nullptr).RunAll(sql);
  }

  bool Shows(std::string_view schema) const {
    const auto& shown = _source.Settings().schemas;
    return shown.empty() || absl::c_linear_search(shown, schema);
  }

  void ReadSchema(RemoteCall& call, std::string_view schema, Found found,
                  absl::FunctionRef<void(const SchemaReader&)> read) const {
    const auto type_of = [&](const PostgresTypeRow& row, PostgresType& type,
                             uint64_t& version) {
      return FromPostgres(
        row, type, [&](std::string_view of, std::string_view name) {
          const auto* named =
            catalog::DescribeRemote(call.session, call.server,
                                    {std::string{of}, std::string{name}},
                                    nullptr, catalog::NameSet::Types)
              .get();
          if (named) {
            version = absl::HashOf(version, named->version);
          }
          return named;
        });
    };
    read({schema, _source.Number(), _source.Settings().information_schema,
          type_of, found});
  }

  SqlParts Split(RemoteCall& call, const RemoteObject& object, uint32_t) final {
    SqlParts parts;
    const auto pages = OwnOf(object).pages;
    const uint64_t asked =
      duckdb::Settings::Get<duckdb::PgPagesPerTaskSetting>(call.session);
    const auto step = asked == 0 ? kPagesPerTask : asked;
    if (pages <= step || _source.Version() < kFastPageRanges ||
        !duckdb::Settings::Get<duckdb::PgUseCtidScanSetting>(call.session)) {
      return parts;
    }
    parts.snapshot = _transaction.Share(call.session, object);
    if (parts.snapshot.empty()) {
      return parts;
    }
    parts.conditions.reserve((pages + step - 1) / step);
    for (uint64_t page = 0; page < pages; page += step) {
      const auto next = page + step;
      parts.conditions.push_back(
        absl::StrCat("ctid BETWEEN '(", page, ",0)'::tid AND '(",
                     next < pages ? next : kLastPage, ",0)'::tid"));
    }
    return parts;
  }

  PostgresSource& _source;
  PostgresTransaction _transaction;
};

}  // namespace

std::unique_ptr<catalog::RemoteSession> BeginPostgres(PostgresSource& source,
                                                      bool read_only) {
  return std::make_unique<PostgresSession>(source, read_only);
}

}  // namespace sdb::remote
