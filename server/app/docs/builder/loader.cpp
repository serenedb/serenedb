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

#include "server/app/docs/builder/loader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include "server/catalog/search_path.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/list.hpp"
#include "server/session/client_context.hpp"
#include "server/session/client_data.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/result/query_result.hpp"
#include "server/database/runtime.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/catalog/static_strings.hpp"
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/store/cluster.hpp"
#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/entry/search_table.hpp"
#include "server/catalog/column_id.hpp"
#include "server/app/docs/builder/data.hpp"
#include "server/app/docs/index_data.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"

namespace sdb::docs {
namespace {

constexpr std::string_view kSchema = "sdb_docs_build";
constexpr std::string_view kTable = "sdb_docs_build.docs";
constexpr std::string_view kObjectsTable = "sdb_docs_build.objects";
constexpr size_t kInsertBatch = 32;

constexpr std::string_view kStripLinksToken = "@striplinks@";
constexpr std::string_view kStripLinks =
  R"sql('\[((?:[^\[\]]|\[(?:[^\[\]]|\[[^\[\]]*\])*\])*)\]\((?:[^()]|\([^()]*\))*\)', '\1', 'g')sql";

std::string Sql(std::string_view statement) {
  return absl::StrReplaceAll(statement, {{kStripLinksToken, kStripLinks}});
}

constexpr std::string_view kBuildSql = R"sql(
CREATE SCHEMA sdb_docs_build;

CREATE TEXT SEARCH DICTIONARY sdb_docs_build.tokenizer
  AS split_text(case := 'lower', break := 'alpha')
  WITH (frequency, position);

CREATE TABLE sdb_docs_build.docs (
  path TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  breadcrumb TEXT NOT NULL,
  content TEXT NOT NULL USING COMPRESSION zstd
) WITH (compaction_interval = 0);

CREATE INDEX docs_fts ON sdb_docs_build.docs USING inverted (
  title sdb_docs_build.tokenizer,
  breadcrumb sdb_docs_build.tokenizer,
  (md_to_text(content)) sdb_docs_build.tokenizer,
  path);

CREATE TABLE sdb_docs_build.objects (
  kind TEXT,
  name TEXT,
  signature TEXT,
  summary TEXT,
  aliases TEXT,
  path TEXT,
  page TEXT,
  category TEXT,
  breadcrumb TEXT,
  names TEXT[]
) WITH (compaction_interval = 0);

CREATE INDEX objects_names ON sdb_docs_build.objects USING inverted (
  names, kind);
)sql";

constexpr std::string_view kObjectsSql = R"sql(
WITH d AS (
  SELECT path, title, breadcrumb, content, split_part(path, '#', 1) AS page,
         path = split_part(path, '#', 1) || '#' ||
                replace(replace(title, '#', '\#'), ' ', '_') AS is_title_row,
         position('#' IN path) = 0 AS is_whole_page,
         regexp_replace(coalesce(
           nullif(regexp_replace(trim(regexp_replace(
             split_part(regexp_replace(ltrim(content),
                                       '^# [^' || chr(10) || ']*' || chr(10) || '+', ''),
                        chr(10) || chr(10), 1),
             '^(\||#|```|> |[-*+] |[0-9]+\. )(?s:.*)', '')), '\s+', ' ', 'g'), ''),
           nullif(trim(regexp_replace(
             regexp_extract(content, '\|\s*\*\*Description\*\*\s*\|([^|]*)\|', 1),
             '\s+', ' ', 'g')), '')), @striplinks@) AS summary
  FROM sdb_docs_build.docs
),
tables AS (
  SELECT page, path, breadcrumb,
         unnest(md_extract_tables_json(content)) AS tbl
  FROM d
  WHERE (is_title_row OR is_whole_page)
    AND (starts_with(page, 'sql/') OR starts_with(page, 'reference/sql/')
         OR starts_with(page, 'data_import_and_export/') OR starts_with(page, 'data/')
         OR page IN ('reference/settings.md', 'search/inverted-index.md',
                    'reference/system-catalogs/sdb-functions.md'))
),
table_rows AS (
  SELECT page, path, breadcrumb, tbl.headers AS headers,
         unnest(tbl.table_data) AS cells
  FROM tables
),
named AS (
  SELECT page, path, breadcrumb, headers, headers[1] AS first_header, name,
         nullif(regexp_replace(coalesce(cells[list_position(headers, 'Aliases')],
                                        cells[list_position(headers, 'Alias')]),
                               @striplinks@), '') AS aliases,
         regexp_replace(coalesce(cells[list_position(headers, 'Description')],
                                 cells[list_position(headers, 'Purpose')]),
                        @striplinks@) AS summary,
         coalesce(nullif(regexp_extract(name, '^([A-Za-z_][A-Za-z0-9_]*)\(', 1), ''),
                  name) AS bare
  FROM (SELECT *, regexp_replace(cells[1], @striplinks@) AS name
        FROM table_rows)
),
fn_rows AS (
  SELECT page, path, breadcrumb, name, aliases, summary
  FROM named
  WHERE CASE WHEN starts_with(page, 'sql/functions/')
                  OR starts_with(page, 'reference/sql/functions/')
                  OR (starts_with(page, 'reference/sql/types/')
                      AND page <> 'reference/sql/types/index.md')
             THEN headers[1] IN ('Function', 'Aggregate', 'Name')
             ELSE headers[1] IN ('Function', 'Aggregate')
                  AND (starts_with(page, 'data_import_and_export/')
                       OR starts_with(page, 'data/')
                       OR page = 'reference/system-catalogs/sdb-functions.md') END
),
fn_union AS (
  SELECT 1 AS pref,
         regexp_extract(title, '^(?:[A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z_][A-Za-z0-9_]*)\(', 1) AS name,
         title AS signature, summary, NULL AS aliases,
         path AS path, page AS page, breadcrumb AS breadcrumb
  FROM d WHERE (starts_with(page, 'sql/functions/')
                OR starts_with(page, 'reference/sql/functions/'))
     AND position('#' IN path) > 0
     AND regexp_matches(title, '^(?:[A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*\(')
  UNION ALL
  SELECT 2,
         regexp_extract(name, '^(?:[A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z_][A-Za-z0-9_]*)', 1),
         name, summary, aliases, path, page, breadcrumb
  FROM fn_rows
  WHERE regexp_matches(name, '^[A-Za-z_][A-Za-z0-9_]*$|^(?:[A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*\s*\(')
    AND NOT regexp_matches(name, '^[A-Z][A-Z0-9_ ]*$')
),
fn_merged AS (
  SELECT name, signature, page,
         arg_min(summary, pref) FILTER (WHERE nullif(trim(summary), '') IS NOT NULL) AS summary,
         arg_min(aliases, pref) FILTER (WHERE aliases IS NOT NULL) AS aliases,
         arg_min({'path': path, 'breadcrumb': breadcrumb}, pref) AS origin
  FROM fn_union GROUP BY name, signature, page
),
cmd_rows AS (
  SELECT path, page, breadcrumb, tbl.headers AS headers,
         unnest(tbl.table_data) AS cells
  FROM (SELECT path, page, breadcrumb,
               unnest(md_extract_tables_json(content)) AS tbl
        FROM d WHERE page = 'reference/cli/serenedb-shell.md' AND title = 'Dot commands')
),
commands AS (
  SELECT regexp_replace(cells[1], @striplinks@) AS name,
         nullif(trim(cells[2]), '') AS arguments,
         regexp_replace(cells[3], @striplinks@) AS summary,
         path, page, breadcrumb
  FROM cmd_rows WHERE headers[1] = 'Command'
)
SELECT 'function' AS kind, name, signature, summary, aliases, origin.path, page,
       regexp_replace(regexp_replace(page, '^(reference/)?sql/functions/', ''), '(/index)?\.mdx?$', '') AS category,
       origin.breadcrumb
FROM fn_merged
UNION ALL
SELECT 'statement', title, title, summary, NULL, path, page, NULL, breadcrumb
FROM d WHERE (starts_with(page, 'reference/sql/statements/')
              OR page IN ('reference/sql/select/index.md', 'analytics/performance/query-plans.md'))
   AND is_title_row
   AND NOT starts_with(page, 'reference/sql/statements/create-text-search-dictionary/')
UNION ALL
SELECT 'tokenizer', title, title, summary, NULL, path, page, NULL, breadcrumb
FROM d WHERE starts_with(page, 'reference/sql/statements/create-text-search-dictionary/') AND is_title_row
   AND page <> 'reference/sql/statements/create-text-search-dictionary/index.md'
UNION ALL
SELECT 'type', bare, name, summary, aliases, path, page, NULL, breadcrumb
FROM named WHERE page = 'reference/sql/types/index.md' AND first_header = 'Name'
UNION ALL
SELECT 'setting', bare, name, summary, aliases, path, page, NULL, breadcrumb
FROM named WHERE page = 'reference/settings.md' AND first_header = 'Name'
UNION ALL
SELECT 'index_type', bare, name, summary, NULL, path, page, NULL, breadcrumb
FROM named WHERE page = 'search/inverted-index.md' AND first_header = 'Index'
UNION ALL
SELECT 'command', name, concat_ws(' ', name, arguments), summary,
       nullif(ltrim(name, '.'), ''), path, page, NULL, breadcrumb
FROM commands
ORDER BY kind, name, signature, path
)sql";

struct IndexBlob {
  std::string name;
  std::string bytes;
};

struct Image {
  std::vector<IndexBlob> docs;
  std::vector<IndexBlob> objects;

  bool Complete() const noexcept { return !docs.empty() && !objects.empty(); }
};

std::vector<IndexBlob> ExportImage(duckdb::ClientContext& context,
                                   std::string_view database,
                                   std::string_view table);

class Loader {
 public:
  Loader(std::string_view database, duckdb::idx_t database_id,
         std::span<const Doc> docs)
    : _system{{.user = irs::StaticStrings::kDefaultUser,
               .role = pg::kRootUser,
               .database = database,
               .database_id = database_id},
              {.what = "embedded docs in database", .name = database}},
      _docs{docs} {}

  Image Build() {
    if (!Run(Sql(kBuildSql)) || !Insert() ||
        !Run(absl::StrCat(
          "INSERT INTO ", kObjectsTable,
          " SELECT *, list_filter(list_prepend(lower(name), "
          "list_transform(string_split(coalesce(aliases, ''), ','), "
          "lambda part: lower(trim(part)))), lambda term: term <> '') FROM (",
          Sql(kObjectsSql), ")"))) {
      return {};
    }
    auto& context = *_system.conn->context;
    const auto& database = ConnectionContext::Get(context).GetDatabase();
    return {ExportImage(context, database, "docs"),
            ExportImage(context, database, "objects")};
  }

  bool Run(const std::string& sql) {
    auto result = _system.conn->Query(sql);
    if (!result->HasError()) {
      return true;
    }
    SDB_WARN(GENERAL, "embedded docs: '", sql,
             "' failed: ", result->GetError());
    return false;
  }

 private:
  static constexpr size_t kInsertColumns = 4;

  std::unique_ptr<duckdb::PreparedStatement> PrepareInsert(size_t rows) {
    std::string sql = absl::StrCat("INSERT INTO ", kTable, " VALUES ");
    for (size_t i = 0; i < rows; ++i) {
      const auto first = kInsertColumns * i + 1;
      absl::StrAppend(&sql, i == 0 ? "(" : ", (");
      for (size_t column = 0; column < kInsertColumns; ++column) {
        absl::StrAppend(&sql, column == 0 ? "$" : ", $", first + column);
      }
      sql.push_back(')');
    }
    auto prepared = _system.conn->Prepare(sql);
    if (prepared->HasError()) {
      SDB_WARN(GENERAL,
               "embedded docs: prepare insert failed: ", prepared->GetError());
      return nullptr;
    }
    return prepared;
  }

  bool Insert() {
    auto full = PrepareInsert(kInsertBatch);
    if (!full) {
      return false;
    }
    for (size_t begin = 0; begin < _docs.size(); begin += kInsertBatch) {
      const auto batch =
        _docs.subspan(begin, std::min(kInsertBatch, _docs.size() - begin));
      auto tail =
        batch.size() == kInsertBatch ? nullptr : PrepareInsert(batch.size());
      if (batch.size() != kInsertBatch && !tail) {
        return false;
      }
      std::vector<duckdb::Value> values;
      values.reserve(batch.size() * kInsertColumns);
      for (const auto& doc : batch) {
        values.emplace_back(doc.path);
        values.emplace_back(doc.title);
        values.emplace_back(doc.breadcrumb);
        values.emplace_back(doc.content);
      }
      auto& statement = tail ? *tail : *full;
      auto result = statement.Execute(values);
      if (result->HasError()) {
        SDB_WARN(GENERAL, "embedded docs: insert failed: ", result->GetError());
        return false;
      }
    }
    return true;
  }

  SystemConnection _system;
  std::span<const Doc> _docs;
};

Image BuildImage(std::span<const Doc> docs) {
  std::string name;
  duckdb::idx_t oid = 0;
  if (!catalog::ReadEntry<duckdb::DatabaseEntry>(
        irs::StaticStrings::kDefaultDatabase,
        [&](const duckdb::DatabaseEntry& database) {
          name = database.name.GetIdentifierName();
          oid = database.oid;
        })) {
    SDB_ERROR(STARTUP,
              "cannot build the docs index: default database not found");
    return {};
  }
  const auto begin = std::chrono::steady_clock::now();
  try {
    Loader loader{name, oid, docs};
    auto image = loader.Build();
    if (image.Complete()) {
      SDB_INFO(STARTUP, "embedded docs indexed in database \"", name, "\" in ",
               absl::FormatDuration(
                 absl::FromChrono(std::chrono::steady_clock::now() - begin)));
    }
    return image;
  } catch (const std::exception& e) {
    SDB_ERROR(STARTUP, "cannot build the docs index in database \"", name,
              "\": ", duckdb::ErrorData{e}.RawMessage());
    return {};
  }
}

std::string DescribeLayout(const catalog::SearchTableEntry& table) {
  const auto config = table.Storage()->Config();
  std::string layout;
  for (const auto& column : table.GetColumns().Logical()) {
    const auto id = connector::TableColumnId(column);
    absl::StrAppend(&layout, column.Name().GetIdentifierName(), " ", id);
    if (const auto* entry = config ? config->FindColumnInfo(id) : nullptr;
        entry && entry->IsTermDict()) {
      absl::StrAppend(&layout, " ", config->TermField(id));
    }
    absl::StrAppend(&layout, "\n");
  }
  if (config) {
    for (const auto& key : config->keys) {
      if (!key.normalized_expression.empty()) {
        absl::StrAppend(&layout, "content_text - ", key.field_id, "\n");
      }
    }
  }
  return layout;
}

std::vector<IndexBlob> ExportImage(duckdb::ClientContext& context,
                                   std::string_view database,
                                   std::string_view table_name) {
  std::vector<IndexBlob> image;
  context.RunFunctionInTransaction([&] {
    const auto entry = duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
      context,
      duckdb::QualifiedName{duckdb::Identifier{database},
                            duckdb::Identifier{kSchema},
                            duckdb::Identifier{table_name}},
      duckdb::OnEntryNotFound::RETURN_NULL);
    const auto* table =
      dynamic_cast<const catalog::SearchTableEntry*>(entry.get());
    if (!table) {
      SDB_ERROR(STARTUP, "cannot build the docs index: ", kSchema, ".",
                table_name, " is not a table in the catalog");
      return;
    }
    auto& store = *table->Storage();
    store.Settle();
    const auto& root = store.Root();
    auto& fs =
      duckdb::DatabaseInstance::GetDatabase(context).GetInternalFileSystem();
    const auto add = [&](std::string_view file) {
      image.push_back({.name = std::string{file},
                       .bytes = irs::ReadWhole<std::string>(
                         context, fs, fs.JoinPath(root, file))});
    };
    const auto state = store.State();
    std::vector<const irs::Segment*> segments;
    segments.reserve(state->entries.size());
    for (const auto& entry : state->entries) {
      SDB_ENSURE(!entry->piece && (!entry->deleted || entry->deleted->Empty()),
                 "the documentation table ", table_name,
                 " keeps rows in memory or deletes after settling");
      const auto& segment = *entry->segment;
      absl::c_for_each(irs::SegmentFileNames(segment.Files()), add);
      segments.push_back(&segment);
    }
    image.push_back({.name = std::string{kSegmentsFile},
                     .bytes = irs::WriteSegmentList(segments)});
    image.push_back(
      {.name = std::string{kLayoutFile}, .bytes = DescribeLayout(*table)});
  });
  absl::c_sort(image, [](const IndexBlob& lhs, const IndexBlob& rhs) {
    return lhs.name < rhs.name;
  });
  return image;
}

template<typename T>
void AppendRaw(std::string& out, T value) {
  out.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

std::string Pack(const Image& image) {
  std::string out;
  for (const auto* index : {&image.docs, &image.objects}) {
    AppendRaw(out, static_cast<std::uint32_t>(index->size()));
    for (const auto& file : *index) {
      AppendRaw(out, static_cast<std::uint32_t>(file.name.size()));
      out += file.name;
      AppendRaw(out, static_cast<std::uint64_t>(file.bytes.size()));
      out.resize(
        (out.size() + kIndexAlignment - 1) / kIndexAlignment * kIndexAlignment,
        '\0');
      out += file.bytes;
    }
  }
  return out;
}

bool WriteImage(std::string_view packed, const std::string& out) {
  std::unique_ptr<std::FILE, decltype(&std::fclose)> file{
    std::fopen(out.c_str(), "wb"), &std::fclose};
  if (!file ||
      std::fwrite(packed.data(), 1, packed.size(), file.get()) !=
        packed.size() ||
      std::fclose(file.release()) != 0) {
    SDB_ERROR(STARTUP, "cannot build the docs index: writing ", out,
              " failed: ", std::strerror(errno));
    return false;
  }
  SDB_INFO(STARTUP, "docs index image written to ", out, ": ", packed.size(),
           " bytes");
  return true;
}

}  // namespace

bool BuildEmbeddedIndex(const std::string& out, std::span<const Doc> docs) {
  const auto image = BuildImage(docs);
  return image.Complete() && WriteImage(Pack(image), out);
}

}  // namespace sdb::docs
