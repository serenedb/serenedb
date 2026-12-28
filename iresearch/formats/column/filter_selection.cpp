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

#include <algorithm>

#include "iresearch/formats/column/filter/window_rows.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/executor.hpp"

namespace irs {
namespace {

using duckdb::idx_t;

std::shared_ptr<duckdb::SelectionData> Scratch(
  std::shared_ptr<duckdb::SelectionData>& scratch, idx_t count) {
  if (!scratch ||
      scratch->owned_data.GetSize() < count * sizeof(duckdb::sel_t)) {
    scratch = std::make_shared<duckdb::SelectionData>(
      std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  }
  return scratch;
}

idx_t ExecuteExpressionFilterSelection(duckdb::SelectionVector& sel,
                                       duckdb::Vector& vector,
                                       duckdb::ExpressionFilterState& state,
                                       idx_t scan_count,
                                       idx_t& approved_tuple_count) {
  if (approved_tuple_count == 0) {
    return 0;
  }
  D_ASSERT(state.executor);
  duckdb::SelectionVector result_sel{
    Scratch(state.result_scratch, approved_tuple_count)};
  if (scan_count > STANDARD_VECTOR_SIZE) {
    idx_t offset = 0;
    idx_t result_offset = 0;
    idx_t current_sel_offset = 0;
    duckdb::SelectionVector current_sel{
      Scratch(state.chunk_scratch, approved_tuple_count)};
    while (offset < scan_count) {
      const auto chunk_count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, scan_count - offset);
      const auto chunk_end = offset + chunk_count;
      duckdb::DataChunk chunk;
      chunk.data.emplace_back(vector, offset, chunk_end);

      idx_t current_count = 0;
      for (; current_sel_offset < approved_tuple_count; current_sel_offset++) {
        const auto sel_index = sel.get_index(current_sel_offset);
        if (sel_index >= chunk_end) {
          break;
        }
        if (sel_index < offset) [[unlikely]] {
          throw duckdb::InternalException(
            "sel_index < offset in expression filter");
        }
        current_sel.set_index(current_count++, sel_index - offset);
      }
      if (current_count == 0) {
        offset += chunk_count;
        continue;
      }
      auto* current_result_data = result_sel.data() + result_offset;
      duckdb::SelectionVector current_result_sel{
        current_result_data, result_sel.Capacity() - result_offset};
      const auto new_matches = state.executor->SelectExpression(
        chunk, current_result_sel, current_sel, current_count);
      for (idx_t i = 0; i < new_matches; i++) {
        current_result_data[i] += offset;
      }
      result_offset += new_matches;
      offset += chunk_count;
    }
    approved_tuple_count = result_offset;
  } else {
    duckdb::DataChunk chunk;
    chunk.data.emplace_back(duckdb::Vector::Ref(vector));
    chunk.SetChildCardinality(scan_count);
    duckdb::optional_ptr<duckdb::SelectionVector> current_sel =
      sel.IsSet() ? &sel : nullptr;
    approved_tuple_count = state.executor->SelectExpression(
      chunk, result_sel, current_sel, approved_tuple_count);
  }
  sel.Initialize(result_sel);
  return approved_tuple_count;
}

}  // namespace

idx_t FilterSelection(duckdb::SelectionVector& sel, duckdb::Vector& vector,
                      duckdb::TableFilterState& filter_state, idx_t scan_count,
                      idx_t& approved_tuple_count) {
  auto& state = utils::downCast<duckdb::ExpressionFilterState>(filter_state);
  if (state.fast_executor) {
    return state.fast_executor->FilterSelection(sel, vector, scan_count,
                                                approved_tuple_count);
  }
  return ExecuteExpressionFilterSelection(sel, vector, state, scan_count,
                                          approved_tuple_count);
}

bool ListsWindowRows(const duckdb::SelectionVector& sel, idx_t count,
                     idx_t span) {
  for (idx_t i = 0; i < count; ++i) {
    const auto row = sel.get_index(i);
    if (row >= span || (i != 0 && sel.get_index(i - 1) >= row)) {
      return false;
    }
  }
  return true;
}

}  // namespace irs
