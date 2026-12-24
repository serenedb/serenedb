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

#include <absl/functional/function_ref.h>

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/index/index_source.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/table_filter_set.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/view_fast_path.h"

namespace sdb::connector {

struct LookupColumns {
  std::span<const duckdb::idx_t> projected;
  std::span<const duckdb::LogicalType> types;
  std::span<const std::string> names;
  std::span<const duckdb::idx_t> retyped;
  std::string_view index;
};

class ViewIndexSourceBase : public irs::IndexSource {
 public:
  std::span<const duckdb::idx_t> Survivors() const noexcept final {
    return _survivor_idx;
  }

 protected:
  explicit ViewIndexSourceBase(ViewFastPath fast_path)
    : _fast_path{std::move(fast_path)} {}

  void InitProjection(
    duckdb::ClientContext& context, const LookupColumns& columns,
    std::vector<std::string_view> of_source,
    absl::FunctionRef<duckdb::LogicalType(duckdb::idx_t)> add_source_column);
  std::unique_ptr<duckdb::Expression> ValueOf(duckdb::ClientContext& context,
                                              size_t column,
                                              duckdb::idx_t index) const;

  void AliasOutput(duckdb::DataChunk& output);
  void RunCastPass(duckdb::DataChunk& output, duckdb::idx_t row_count);
  void GatherNonLookupColumns(duckdb::DataChunk& output, duckdb::idx_t count);

  ViewFastPath _fast_path;
  std::vector<duckdb::idx_t> _real_proj_slots;
  std::vector<duckdb::LogicalType> _scratch_types;
  std::vector<duckdb::LogicalType> _projected_types;
  std::vector<std::unique_ptr<duckdb::ExpressionExecutor>> _cast_executors;
  std::vector<std::unique_ptr<duckdb::Expression>> _cast_expressions;

  duckdb::DataChunk _tf_target;

  // Doc-id-keyed (non-lookup) output slots + a reusable selection, computed
  // once at init: GatherNonLookupColumns reorders exactly these slots each
  // batch, so neither is rebuilt per batch.
  std::vector<duckdb::idx_t> _non_lookup_slots;
  duckdb::SelectionVector _gather_sel;
  std::vector<duckdb::idx_t> _survivor_idx;
};

}  // namespace sdb::connector
