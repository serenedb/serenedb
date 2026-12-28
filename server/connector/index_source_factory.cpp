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

#include "connector/index_source_factory.hpp"

#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/index_source_external_lookup.hpp"
#include "connector/index_source_native.hpp"
#include "connector/scan/scan_bind.hpp"
#include "connector/view_fast_path.hpp"

namespace sdb::connector {

std::unique_ptr<irs::IndexSource> MakeIndexSource(
  duckdb::ClientContext& context, const ScanBindData& bind_data,
  const search::FileManifest* manifest,
  std::span<const duckdb::idx_t> projected_columns,
  std::span<const duckdb::LogicalType> projected_types,
  duckdb::TableFilterSet* pushed_filters) {
  SDB_ASSERT(bind_data.view);
  const auto& vbd = *bind_data.view;
  if (!vbd.fast_path) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("materialising real columns from this view-backed inverted "
              "index is not yet supported -- view body must be a simple "
              "`SELECT * FROM <reader>(literal_args)` over a recognised "
              "fast-path source (read_parquet/csv/json/...)"),
      ERR_HINT("A table on another server needs a primary key, or the index "
               "WITH (key_columns = '...')."));
  }
  // Copy: the bind data outlives this execution, and the snapshot pin below
  // is per-execution state.
  auto fp = *vbd.fast_path;
  // Re-bind must target the same source version these docs were built
  // from: the pin travels with the pinned snapshot's manifest, so a
  // refresh mid-query cannot skew this read. No manifest = an external-pk
  // view index, which has no pin to carry.
  if (manifest) {
    fp.pinned_snapshot = manifest->version;
  }
  const LookupColumns columns{
    .projected = projected_columns,
    .types = projected_types,
    .names = vbd.column_names,
  };
  if (IsExternalPK(fp.pk_spec)) {
    RequireStoredKey(fp, bind_data.relation.name);
    return std::make_unique<ExternalLookupIndexSource>(context, std::move(fp),
                                                       columns);
  }
  return std::make_unique<NativeIndexSource>(context, std::move(fp), manifest,
                                             columns, pushed_filters);
}

}  // namespace sdb::connector
