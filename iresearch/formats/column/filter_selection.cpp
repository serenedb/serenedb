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

#include "iresearch/formats/column/filter_selection.hpp"

#include <algorithm>
#include <cstdint>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/execution/expression_executor.hpp>

#include "iresearch/utils/bit_utils.hpp"

namespace irs {
namespace {

using duckdb::idx_t;

bool PassMask(duckdb::Vector& values, idx_t count, uint64_t* mask,
              duckdb::TableFilterState& filter_state) {
  if (!MasksValues(filter_state) ||
      values.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return false;
  }
  const auto words = (count + 63) / 64;
  std::fill_n(mask, words, ~uint64_t{0});
  filter_state.Cast<duckdb::ExpressionFilterState>().fast_executor->FilterMask(
    values, count, mask);
  mask[words - 1] &= TailMask(count);
  return true;
}

duckdb::buffer_ptr<duckdb::SelectionData> Scratch(
  duckdb::buffer_ptr<duckdb::SelectionData>& scratch, idx_t count) {
  if (!scratch ||
      scratch->owned_data.GetSize() < count * sizeof(duckdb::sel_t)) {
    scratch = duckdb::make_buffer<duckdb::SelectionData>(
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

bool MasksValues(const duckdb::TableFilterState& state) noexcept {
  const auto& executor =
    state.Cast<duckdb::ExpressionFilterState>().fast_executor;
  return executor && executor->FiltersMasks();
}

idx_t FilterSelection(duckdb::SelectionVector& sel, duckdb::Vector& vector,
                      duckdb::TableFilterState& filter_state, idx_t scan_count,
                      idx_t& approved_tuple_count) {
  auto& state = filter_state.Cast<duckdb::ExpressionFilterState>();
  if (state.fast_executor) {
    return state.fast_executor->FilterSelection(sel, vector, scan_count,
                                                approved_tuple_count);
  }
  return ExecuteExpressionFilterSelection(sel, vector, state, scan_count,
                                          approved_tuple_count);
}

void FilterBits(duckdb::Vector& values, idx_t count, uint64_t* mask,
                duckdb::TableFilterState& filter_state) {
  if (PassMask(values, count, mask, filter_state)) {
    return;
  }
  duckdb::SelectionVector kept;
  idx_t approved = count;
  FilterSelection(kept, values, filter_state, count, approved);
  const auto words = (count + 63) / 64;
  std::fill_n(mask, words, approved == count ? ~uint64_t{0} : 0);
  for (idx_t i = 0; approved != count && i < approved; ++i) {
    const auto row = kept.get_index(i);
    SetBit(mask[row / 64], row % 64);
  }
  mask[words - 1] &= TailMask(count);
}

idx_t CountPassing(duckdb::Vector& values, idx_t count,
                   duckdb::TableFilterState& filter_state) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  uint64_t mask[STANDARD_VECTOR_SIZE / 64];
  if (PassMask(values, count, mask, filter_state)) {
    return CountBits(mask, (count + 63) / 64);
  }
  duckdb::SelectionVector kept;
  idx_t approved = count;
  FilterSelection(kept, values, filter_state, count, approved);
  return approved;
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
