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

#include "server/formats/pushed_filters.hpp"

#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/filter_order.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

void PushedFilters::Initialize(ClientContext& context,
                               optional_ptr<const TableFilterSet> filters) {
  columns.clear();
  states.clear();
  own_order.reset();
  order = nullptr;
  filter_set = filters;
  if (!filters) {
    return;
  }
  for (auto& entry : *filters) {
    columns.push_back(entry.GetIndex().GetIndex());
    states.push_back(
      ExpressionFilterState::Initialize(context, entry.Filter()));
  }
}

AdaptiveFilter& PushedFilters::Order() {
  if (order) {
    return *order;
  }
  if (!own_order) {
    own_order = std::make_unique<AdaptiveFilter>(OrderOf(*filter_set));
  }
  return *own_order;
}

void PushedFilters::SliceLevels(DataChunk& chunk, idx_t kept) {
  SelectionVector tail;
  for (idx_t d = decoded.size(); d-- > 0;) {
    const auto& level = levels[d];
    if (level.IsSet()) {
      if (!tail.IsSet()) {
        tail.Initialize(level);
      } else {
        SelectionVector merged(STANDARD_VECTOR_SIZE);
        for (idx_t i = 0; i < kept; i++) {
          merged.set_index(i, level.get_index(tail.get_index(i)));
        }
        tail.Initialize(merged);
      }
    }
    if (tail.IsSet()) {
      chunk.data[decoded[d]].Slice(tail, kept);
    }
  }
}

}  // namespace duckdb
