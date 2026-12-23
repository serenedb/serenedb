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

#pragma once

#include <cstdint>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace duckdb {

class Catalog;
class ClientContext;
struct CreateViewInfo;
class MultiFileList;
struct MultiFileOptions;

}  // namespace duckdb
namespace sdb::connector {

struct CatalogTableRef {
  std::string catalog;
  std::string schema;
  std::string table;
  std::shared_ptr<duckdb::BoundAtClause> at_clause;
};

// One column of an ExternalColumnKey: same shape for engine PK metadata
// (clickhouse) and user WITH (key_columns).
struct ExternalKeyColumn {
  std::string name;               // source column name (WHERE + re-fetch)
  duckdb::column_t source_index;  // position in the source table (projection)
  duckdb::LogicalType type;       // projected + stored type
};

// How a view-backed index identifies a source row, and therefore what its
// generated pk column carries.
enum class PkSpec : uint8_t {
  FileRowNumber,
  FileIndexPlusRowNumber,
  FileOffset,
  FileIndexPlusOffset,
  ExternalPostgresCtid,
  ExternalColumnKey,
};

// The multi-file pk specs: the key carries a file index, so the index
// decomposes per source file and can refresh one file at a time.
constexpr bool IsGlobPK(PkSpec spec) noexcept {
  switch (spec) {
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileIndexPlusOffset:
      return true;
    case PkSpec::FileRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::ExternalPostgresCtid:
    case PkSpec::ExternalColumnKey:
      return false;
  }
}

// Row identity supplied by the remote engine rather than by the scan: the
// lookup re-fetches by key instead of by position.
constexpr bool IsExternalPK(PkSpec spec) noexcept {
  switch (spec) {
    case PkSpec::ExternalPostgresCtid:
    case PkSpec::ExternalColumnKey:
      return true;
    case PkSpec::FileRowNumber:
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::FileIndexPlusOffset:
      return false;
  }
}

// The file-shaped pk specs: row identity comes from (file, row-ish) -- the
// shapes whose builds capture a file manifest. NOTE: the stored pk COLUMN
// is the two-component struct below only for the glob variants;
// single-file sources store a scalar row pk.
constexpr bool IsFilePkSpec(PkSpec spec) noexcept {
  switch (spec) {
    case PkSpec::FileRowNumber:
    case PkSpec::FileIndexPlusRowNumber:
    case PkSpec::FileOffset:
    case PkSpec::FileIndexPlusOffset:
      return true;
    case PkSpec::ExternalPostgresCtid:
    case PkSpec::ExternalColumnKey:
      return false;
  }
}

inline const duckdb::LogicalType& FileIndexRowNumberStructType() {
  static const auto kType = [] {
    duckdb::child_list_t<duckdb::LogicalType> fields;
    fields.emplace_back("file_index", duckdb::LogicalType::UBIGINT);
    fields.emplace_back("row_number", duckdb::LogicalType::BIGINT);
    return duckdb::LogicalType::STRUCT(std::move(fields));
  }();
  return kType;
}

enum class ViewColumnKind : uint8_t {
  Plain,
  Cast,
  Computed,
};

struct ViewCast {
  std::optional<duckdb::LogicalType> inner_type;
  bool try_cast;
};

struct ViewFastPath {
  std::vector<duckdb::Value> args;
  duckdb::named_parameter_map_t named_params;
  std::optional<CatalogTableRef> catalog_ref;
  std::vector<duckdb::Identifier> column_aliases;
  // Source-side names post CAST-peel. Empty = by position.
  std::vector<std::string> projection_columns;
  std::vector<ViewColumnKind> column_kinds;
  std::vector<std::vector<ViewCast>> column_casts;
  std::string function_name;
  bool samples_files = false;
  bool fixed_columns = false;
  bool is_glob = false;
  PkSpec pk_spec;
  // ExternalColumnKey: the key columns in order (any types, count >= 1);
  // empty for ExternalPostgresCtid (keyed on the virtual duckdb rowid).
  std::vector<ExternalKeyColumn> key_columns;
  bool supports_filters = false;
  // The view supports per-file DELTA refresh -- it decomposes exactly per
  // source file: glob pk shape, no union_by_name, no LIMIT. LIMIT is the
  // only admitted construct that couples rows ACROSS files (GROUP BY /
  // HAVING / QUALIFY / SAMPLE / CTEs / DISTINCT never get a fast path at
  // all; WHERE re-applies when a pass binds the view narrowed to one file;
  // ORDER BY drops no rows). Everything else refreshes by rebuild.
  bool supports_delta = false;

  bool ReadsIceberg() const { return function_name == "iceberg_scan"; }

  bool NamesReaderColumns() const {
    return !projection_columns.empty() &&
           (column_aliases.empty() || ReadsIceberg());
  }

  std::vector<duckdb::Identifier> SourceNames(
    const std::vector<duckdb::Identifier>& names) const;

  ViewColumnKind KindOf(duckdb::idx_t view_column) const {
    return column_kinds.empty() ? ViewColumnKind::Plain
                                : column_kinds[view_column];
  }

  std::span<const ViewCast> CastsOf(duckdb::idx_t view_column) const {
    return column_casts.empty() ? std::span<const ViewCast>{}
                                : column_casts[view_column];
  }

  // The stored pk column's type -- what the create sink stages and
  // generated_pk declares/projects: one case per pk spec. A new spec must
  // decide its exposure here.
  duckdb::LogicalType GeneratedPkType() const;
};

// key_columns: user lookup key columns; empty = auto (pg ctid / CH PK).
// Build and lookup must pass the SAME value (CREATE INDEX / persisted opts).
std::optional<ViewFastPath> ResolveViewFastPath(
  duckdb::ClientContext& context, duckdb::Catalog& view_catalog,
  const duckdb::CreateViewInfo& view, bool as_owner,
  std::span<const std::string> key_columns);

std::vector<duckdb::column_t> BackfillPkVirtualColumns(const ViewFastPath& fp);

std::unique_ptr<duckdb::LogicalGet> BindTableScan(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
  const duckdb::EntryLookupInfo& lookup);

std::unique_ptr<duckdb::LogicalGet> BindFastPathSource(
  duckdb::ClientContext& context, const ViewFastPath& fp,
  std::shared_ptr<duckdb::MultiFileList> files = nullptr);

struct IcebergFilesInfo;

std::unique_ptr<duckdb::LogicalGet> BindIcebergFiles(
  duckdb::ClientContext& context, ViewFastPath fp,
  std::shared_ptr<duckdb::MultiFileList> files,
  std::shared_ptr<IcebergFilesInfo> info);

duckdb::MultiFileOptions ReaderFileOptions(duckdb::ClientContext& context,
                                           const ViewFastPath& fp);

void EnableIcebergSort(duckdb::FunctionData* bind_data) noexcept;

std::string FormatLookupLabel(const ViewFastPath& fp);

std::string FormatSourceRowId(const ViewFastPath& fp);

}  // namespace sdb::connector
