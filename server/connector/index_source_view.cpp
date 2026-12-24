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

#include "connector/index_source_view.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/types/vector.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::connector {

void ViewIndexSourceBase::InitProjection(
  duckdb::ClientContext& context, const LookupColumns& columns,
  std::vector<std::string_view> of_source,
  absl::FunctionRef<duckdb::LogicalType(duckdb::idx_t)> add_source_column) {
  const auto shown = SourceColumnsOf(
    _fast_path,
    std::vector<std::string_view>{columns.names.begin(), columns.names.end()},
    std::move(of_source));
  const auto& projected_columns = columns.projected;
  _real_proj_slots.reserve(projected_columns.size());
  _scratch_types.reserve(projected_columns.size());
  _projected_types.reserve(projected_columns.size());
  for (duckdb::idx_t proj = 0; proj < projected_columns.size(); ++proj) {
    const auto view_column = projected_columns[proj];
    if (view_column == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    const auto& name = columns.names[view_column];
    if (shown[view_column] == duckdb::DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", name,
                              "\" of the indexed view is not a column of its "
                              "source"));
    }
    auto type = add_source_column(shown[view_column]);
    if (type != columns.types[proj] &&
        absl::c_linear_search(columns.retyped, view_column)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("index \"", columns.index,
                "\" is out of date: the type of column \"", name, "\" changed"),
        ERR_HINT("Run REINDEX INDEX \"", columns.index, "\"."));
    }
    _real_proj_slots.push_back(proj);
    _scratch_types.push_back(std::move(type));
    _projected_types.push_back(columns.types[proj]);
  }
  _cast_executors.resize(_scratch_types.size());
  for (size_t c = 0; c < _scratch_types.size(); ++c) {
    if (_scratch_types[c] == _projected_types[c]) {
      continue;
    }
    auto cast_expr = ValueOf(context, c, c);
    auto exec = std::make_unique<duckdb::ExpressionExecutor>(context);
    exec->AddExpression(*cast_expr);
    _cast_expressions.push_back(std::move(cast_expr));
    _cast_executors[c] = std::move(exec);
  }
  _tf_target.Initialize(context, _scratch_types);

  // The doc-id-keyed columns GatherNonLookupColumns reorders are every output
  // slot the lookup does not write; this set is fixed for the query, so compute
  // it once here (plus a reusable selection) instead of per batch.
  std::vector<bool> is_lookup(projected_columns.size(), false);
  for (const auto slot : _real_proj_slots) {
    is_lookup[slot] = true;
  }
  for (duckdb::idx_t c = 0; c < projected_columns.size(); ++c) {
    if (!is_lookup[c]) {
      _non_lookup_slots.push_back(c);
    }
  }
  _gather_sel.Initialize(STANDARD_VECTOR_SIZE);
}

std::unique_ptr<duckdb::Expression> ViewIndexSourceBase::ValueOf(
  duckdb::ClientContext& context, size_t column, duckdb::idx_t index) const {
  return duckdb::BoundCastExpression::AddCastToType(
    context,
    std::make_unique<duckdb::BoundReferenceExpression>(_scratch_types[column],
                                                       index),
    _projected_types[column]);
}

void ViewIndexSourceBase::AliasOutput(duckdb::DataChunk& output) {
  _tf_target.Reset();
  for (duckdb::idx_t c = 0; c < _real_proj_slots.size(); ++c) {
    if (_cast_executors[c]) {
      continue;
    }
    _tf_target.data[c].Reference(output.data[_real_proj_slots[c]]);
  }
  _tf_target.SetCardinalityUnsafe(0);
}

void ViewIndexSourceBase::RunCastPass(duckdb::DataChunk& output,
                                      duckdb::idx_t row_count) {
  const bool has_cast = absl::c_any_of(
    _cast_executors, [](const auto& e) { return static_cast<bool>(e); });
  if (!has_cast || row_count == 0) {
    return;
  }
  duckdb::DataChunk cast_input;
  cast_input.InitializeEmpty(_scratch_types);
  for (duckdb::idx_t c = 0; c < _real_proj_slots.size(); ++c) {
    if (_cast_executors[c]) {
      cast_input.data[c].Reference(_tf_target.data[c]);
    }
  }
  cast_input.SetChildCardinality(row_count);
  for (duckdb::idx_t c = 0; c < _real_proj_slots.size(); ++c) {
    if (_cast_executors[c]) {
      _cast_executors[c]->ExecuteExpression(cast_input,
                                            output.data[_real_proj_slots[c]]);
    }
  }
}

void ViewIndexSourceBase::GatherNonLookupColumns(duckdb::DataChunk& output,
                                                 duckdb::idx_t count) {
  if (count == 0) {
    return;
  }
  SDB_ASSERT(count <= _survivor_idx.size());
  for (duckdb::idx_t k = 0; k < count; ++k) {
    _gather_sel.set_index(k, _survivor_idx[k]);
  }
  for (const auto c : _non_lookup_slots) {
    output.data[c].Slice(_gather_sel, count);
  }
}

}  // namespace sdb::connector
