////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/function/aggregate_state.hpp"

namespace duckdb {

struct AggregateSortKeyHelpers {
  template<typename STATE, typename OP,
           OrderType ORDER_TYPE = OrderType::ASCENDING,
           bool IGNORE_NULLS = true,
           void (*ENCODE)(const Vector&, idx_t, OrderModifiers,
                          Vector&) = CreateSortKeyHelpers::CreateExactSortKey>
  static void UnaryUpdate(Vector inputs[], AggregateInputData& input_data,
                          idx_t input_count, Vector& state_vector,
                          idx_t count) {
    D_ASSERT(input_count == 1);
    auto& input = inputs[0];

    Vector sort_key(LogicalType::BLOB);
    auto modifiers = OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST);
    ENCODE(input, input.size(), modifiers, sort_key);

    std::optional<VectorValidityIterator> input_validity;
    if constexpr (IGNORE_NULLS) {
      input_validity = input.Validity();
    }

    UnifiedVectorFormat kdata;
    sort_key.ToUnifiedFormat(kdata);

    UnifiedVectorFormat sdata;
    state_vector.ToUnifiedFormat(sdata);

    auto key_data = UnifiedVectorFormat::GetData<string_t>(kdata);
    auto states = UnifiedVectorFormat::GetData<STATE*>(sdata);
    for (idx_t i = 0; i < count; i++) {
      const auto sidx = sdata.sel->get_index(i);
      if constexpr (IGNORE_NULLS) {
        if (!input_validity->IsValid(i)) {
          continue;
        }
      }
      const auto key_idx = kdata.sel->get_index(i);
      auto& state = *states[sidx];
      OP::template Execute<string_t, STATE, OP>(state, key_data[key_idx],
                                                input_data);
    }
  }
};

}  // namespace duckdb
