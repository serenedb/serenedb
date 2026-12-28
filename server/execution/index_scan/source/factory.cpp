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

#include "server/execution/index_scan/source/factory.hpp"

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/source/external_lookup.hpp"
#include "server/execution/index_scan/source/native.hpp"
#include "server/planner/index/view_fast_path.hpp"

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
  auto fp = *vbd.fast_path;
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
                                             bind_data.relation.name, columns,
                                             pushed_filters);
}

}  // namespace sdb::connector
