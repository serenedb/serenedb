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

#include "replication/publication.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>

#include "iresearch/postgres/postgres_types.hpp"
#include "pg/sql_utils.hpp"

namespace sdb::replication {
namespace {

constexpr int kDescribesColumns = 15;
constexpr int kAsksForAllAtOnce = 16;
constexpr int kPublishesGeneratedColumns = 18;

struct Field {
  enum : size_t {
    Schema,
    Table,
    Relation,
    Columns,
    Versions,
    Column,
    Number,
    SentType,
    SentModifier,
    TypeSchema,
    Type,
    TypeKind,
    ElementKind,
    Modifier,
    Dimensions,
    KeyPlace,
    KeySize,
    KeyDeferrable,
    Labels,
  };
};

template<typename T>
T NumberOf(std::string_view text) {
  T number{};
  return absl::SimpleAtoi(text, &number) ? number : T{};
}

char LetterOf(std::string_view text) noexcept {
  return text.empty() ? '\0' : text.front();
}

uint32_t XidOf(std::string_view text) {
  return static_cast<uint32_t>(NumberOf<uint64_t>(text));
}

uint64_t ShapeOf(uint64_t shape, std::string_view column, uint32_t type,
                 int32_t modifier) {
  return absl::HashOf(shape, column, type, modifier);
}

void ReadSnapshot(std::string_view snapshot, PublicationView& view) {
  const std::vector<std::string_view> parts = absl::StrSplit(snapshot, ':');
  if (parts.size() != 3) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("invalid snapshot \"", snapshot, "\""));
  }
  view.next_xid = XidOf(parts[1]);
  for (const std::string_view xid :
       absl::StrSplit(parts[2], ',', absl::SkipEmpty{})) {
    view.running.push_back(XidOf(xid));
  }
}

PublishedColumn ColumnOf(const irs::pg::Result& rows, size_t row) {
  remote::PostgresType remote;
  auto type = remote::FromPostgres(
    {
      .schema = rows.Value(row, Field::TypeSchema),
      .name = rows.Value(row, Field::Type),
      .modifier = NumberOf<int32_t>(rows.Value(row, Field::Modifier)),
      .dimensions = NumberOf<uint32_t>(rows.Value(row, Field::Dimensions)),
      .kind = LetterOf(rows.Value(row, Field::TypeKind)),
      .element_kind = LetterOf(rows.Value(row, Field::ElementKind)),
      .column = true,
    },
    remote, [](std::string_view, std::string_view) { return nullptr; });
  return {
    .name = std::string{rows.Value(row, Field::Column)},
    .type = std::move(type),
    .padded = remote.read == remote::PostgresType::Read::Trimmed,
  };
}

using IndexesByRelation =
  irs::containers::FlatHashMap<std::string_view,
                               std::vector<catalog::PublishedIndex>>;

IndexesByRelation IndexesOf(const irs::pg::Result& rows) {
  IndexesByRelation indexes;
  for (size_t row = 0; row != rows.Rows(); ++row) {
    if (!rows.IsNull(row, 2)) {
      indexes[rows.Value(row, 0)].push_back(
        {std::string{rows.Value(row, 1)}, std::string{rows.Value(row, 2)}});
    }
  }
  return indexes;
}

}  // namespace

bool PublicationView::Sees(uint32_t xid) const noexcept {
  return static_cast<int32_t>(xid - next_xid) < 0 &&
         !absl::c_linear_search(running, xid);
}

bool PublicationView::Describes(
  const RelationMessage& relation) const noexcept {
  const auto it = relations.find(relation.relation_id);
  uint64_t shape =
    absl::HashOf(relation.namespace_name, relation.relation_name);
  for (const auto& column : relation.columns) {
    shape = ShapeOf(shape, column.name, column.type_oid, column.type_modifier);
  }
  return it != relations.end() && it->second == shape;
}

bool IsPadded(const PublishedDefinition& table, std::string_view column) {
  return absl::c_any_of(table.columns, [&](const PublishedColumn& known) {
    return known.padded && known.name == column;
  });
}

std::string PublicationList(std::span<const std::string> publications) {
  return absl::StrJoin(publications, ", ",
                       [](std::string* out, std::string_view publication) {
                         out->append(pg::QuoteLiteral(publication));
                       });
}

std::string PublicationQuery(std::span<const std::string> publications,
                             int server_version) {
  if (server_version < kDescribesColumns) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("create_tables needs PostgreSQL ",
                            kDescribesColumns, " or later on the publisher"));
  }
  return absl::StrCat(
    "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ;\n"
    "SET LOCAL search_path = '';\n"
    "SELECT pg_catalog.pg_current_snapshot();\n"
    "WITH p AS MATERIALIZED (\n"
    "  SELECT oid, xmin, pubname FROM pg_catalog.pg_publication\n"
    "  WHERE pubname IN (",
    PublicationList(publications),
    ")),\n"
    "published AS MATERIALIZED (\n"
    "  SELECT t.relid, t.attrs, string_agg(p.oid || '/' || p.xmin, ',' "
    "ORDER BY p.oid) AS versions\n",
    server_version >= kAsksForAllAtOnce
      ? "  FROM (SELECT (pg_catalog.pg_get_publication_tables(VARIADIC "
        "array_agg(pubname::text))).* FROM p) t JOIN p ON p.oid = t.pubid\n"
      : "  FROM p, LATERAL pg_catalog.pg_get_publication_tables(p.pubname) t\n",
    "  GROUP BY t.relid, t.attrs),\n"
    "members AS MATERIALIZED (\n"
    "  SELECT g.relid, string_agg(m.version, ',' ORDER BY m.version) AS "
    "versions\n"
    "  FROM (SELECT DISTINCT relid FROM published) g\n"
    "  CROSS JOIN LATERAL (\n"
    "    SELECT g.relid, ''\n"
    "    UNION ALL\n"
    "    SELECT x.relid, string_agg('/' || i.xmin, '') OVER (ORDER BY x.n)\n"
    "    FROM pg_catalog.pg_partition_ancestors(g.relid) WITH ORDINALITY "
    "x(relid, n)\n"
    "    JOIN pg_catalog.pg_inherits i ON i.inhparent = x.relid AND "
    "i.inhrelid IN (SELECT pg_catalog.pg_partition_ancestors(g.relid))\n"
    "  ) a(relid, path)\n"
    "  CROSS JOIN LATERAL (\n"
    "    SELECT r.oid || a.path FROM pg_catalog.pg_publication_rel r\n"
    "    JOIN p ON p.oid = r.prpubid\n"
    "    WHERE r.prrelid = a.relid\n"
    "    UNION ALL\n"
    "    SELECT s.oid || '/' || d.xmin || a.path\n"
    "    FROM pg_catalog.pg_publication_namespace s\n"
    "    JOIN p ON p.oid = s.pnpubid\n"
    "    JOIN pg_catalog.pg_depend d ON d.refobjid = s.pnnspid AND "
    "d.refclassid = 'pg_catalog.pg_namespace'::pg_catalog.regclass\n"
    "    WHERE d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND "
    "d.objid = a.relid AND d.objsubid = 0\n"
    "  ) m(version)\n"
    "  GROUP BY g.relid)\n"
    "SELECT n.nspname, c.relname, c.oid, g.attrs::text, concat_ws(',', "
    "g.versions, m.versions), a.attname, "
    "a.attnum, a.atttypid, a.atttypmod, bn.nspname, b.typname, b.typtype, "
    "e.typtype, b.modifier, b.dimensions,\n"
    "  array_position(k.conkey, a.attnum), cardinality(k.conkey), "
    "k.condeferrable,\n"
    "  (SELECT string_agg(quote_literal(l.enumlabel), ',' ORDER BY l.oid) "
    "FROM pg_catalog.pg_enum l WHERE l.enumtypid IN (b.oid, b.typelem))\n"
    "FROM published g\n"
    "LEFT JOIN members m ON m.relid = g.relid\n"
    "JOIN pg_catalog.pg_class c ON c.oid = g.relid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 "
    "AND NOT a.attisdropped AND (g.attrs IS NULL OR a.attnum = ANY "
    "(g.attrs))",
    server_version >= kPublishesGeneratedColumns ? ""
                                                 : " AND a.attgenerated = ''",
    "\n"
    "CROSS JOIN LATERAL (\n"
    "  WITH RECURSIVE d AS (\n"
    "    SELECT a.atttypid AS type, a.atttypmod AS modifier, "
    "a.attndims::int AS dimensions\n"
    "    UNION ALL\n"
    "    SELECT t.typbasetype, t.typtypmod, t.typndims\n"
    "    FROM d JOIN pg_catalog.pg_type t ON t.oid = d.type AND t.typtype = "
    "'d')\n"
    "  SELECT t.oid, t.typname, t.typtype, t.typelem, t.typnamespace, "
    "d.modifier, d.dimensions\n"
    "  FROM d JOIN pg_catalog.pg_type t ON t.oid = d.type AND t.typtype <> "
    "'d') b\n"
    "JOIN pg_catalog.pg_namespace bn ON bn.oid = b.typnamespace\n"
    "LEFT JOIN pg_catalog.pg_type e ON e.oid = b.typelem\n"
    "LEFT JOIN pg_catalog.pg_constraint k ON k.conrelid = c.oid AND "
    "k.contype = 'p'\n"
    "ORDER BY c.oid, g.attrs::text, a.attnum;\n"
    "SELECT c.oid, i.relname, substr(pg_get_indexdef(i.oid), length("
    "format('CREATE INDEX %I ON %s%I.%I ', i.relname, CASE c.relkind WHEN 'p' "
    "THEN 'ONLY ' END, n.nspname, c.relname)) + 1)\n"
    "FROM pg_catalog.pg_index x\n"
    "JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid\n"
    "JOIN pg_catalog.pg_am m ON m.oid = i.relam AND m.amname = 'inverted'\n"
    "JOIN pg_catalog.pg_class c ON c.oid = x.indrelid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE x.indisvalid\n"
    "ORDER BY i.oid;\n"
    "COMMIT");
}

Publication ReadPublication(std::span<const irs::pg::Result> results) {
  if (results.size() != 3 || results.front().Rows() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("the publisher did not describe the publication's tables"));
  }
  Publication publication;
  ReadSnapshot(results.front().Value(0, 0), publication.view);
  const auto indexes = IndexesOf(results.back());
  const auto& rows = results[1];
  for (size_t row = 0; row != rows.Rows();) {
    const auto relation = rows.Value(row, Field::Relation);
    const auto columns = rows.Value(row, Field::Columns);
    PublishedDefinition table{
      .table = {std::string{rows.Value(row, Field::Schema)},
                std::string{rows.Value(row, Field::Table)}},
      .key = std::vector<std::string>(
        NumberOf<size_t>(rows.Value(row, Field::KeySize))),
      .source = {absl::StrCat(relation, " (", rows.Value(row, Field::Versions),
                              ")")},
      .key_deferrable = rows.Value(row, Field::KeyDeferrable) == "t",
    };
    uint64_t shape = absl::HashOf(rows.Value(row, Field::Schema),
                                  rows.Value(row, Field::Table));
    for (; row != rows.Rows() && rows.Value(row, Field::Relation) == relation &&
           rows.Value(row, Field::Columns) == columns;
         ++row) {
      const auto name = rows.Value(row, Field::Column);
      const auto type = rows.Value(row, Field::SentType);
      const auto modifier = rows.Value(row, Field::SentModifier);
      const auto place = NumberOf<size_t>(rows.Value(row, Field::KeyPlace));
      if (place != 0) {
        table.key[place - 1] = name;
      }
      table.columns.push_back(ColumnOf(rows, row));
      auto& source = table.source.emplace_back(
        absl::StrCat(pg::QuoteIdentifier(name), " ",
                     rows.Value(row, Field::Number), " ", type, " ", modifier));
      if (place != 0) {
        absl::StrAppend(&source, " key ", place,
                        table.key_deferrable ? " deferrable" : "");
      }
      if (!rows.IsNull(row, Field::Labels)) {
        absl::StrAppend(&source, " labels ", rows.Value(row, Field::Labels));
      }
      shape = ShapeOf(shape, name, NumberOf<uint32_t>(type),
                      NumberOf<int32_t>(modifier));
    }
    if (absl::c_linear_search(table.key, std::string{})) {
      table.key.clear();
    }
    if (const auto it = indexes.find(relation); it != indexes.end()) {
      table.indexes = it->second;
    }
    publication.view.relations.emplace(NumberOf<uint32_t>(relation), shape);
    publication.tables.push_back(std::move(table));
  }
  SortTables(publication.tables);
  return publication;
}

const PublishedDefinition* Publication::Find(
  const catalog::PublishedTable& table) const {
  const auto it = absl::c_lower_bound(
    tables, table,
    [](const PublishedDefinition& a, const catalog::PublishedTable& b) {
      return a.table < b;
    });
  return it != tables.end() && it->table == table ? &*it : nullptr;
}

void SortTables(std::vector<PublishedDefinition>& tables) {
  absl::c_sort(tables,
               [](const auto& a, const auto& b) { return a.table < b.table; });
  const auto twice = absl::c_adjacent_find(
    tables, [](const auto& a, const auto& b) { return a.table == b.table; });
  if (twice != tables.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot use different column lists for table \"",
                            twice->table.schema, ".", twice->table.name,
                            "\" in different publications"));
  }
}

}  // namespace sdb::replication
