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

#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/set.hpp"
#include "server/function/spatial/binding.hpp"

namespace duckdb {

template<typename Owned>
struct OwnedState {
  Owned& Get() {
    if (!owned) {
      owned = std::make_unique<Owned>();
    }
    return *owned;
  }

  static idx_t Size(AggregateStateInput&) { return sizeof(OwnedState); }

  static void Start(AggregateStateInput&, data_ptr_t* states, idx_t count) {
    for (idx_t at = 0; at != count; ++at) {
      std::construct_at(reinterpret_cast<OwnedState*>(states[at]));
    }
  }

  static void Destroy(Vector& states_vector, AggregateInputData&, idx_t count) {
    const auto states = states_vector.Values<OwnedState*>();
    for (idx_t at = 0; at != count; ++at) {
      states[at].GetValue()->owned.reset();
    }
  }

  static void Combine(Vector& from_vector, Vector& to_vector,
                      AggregateInputData& input, idx_t count) {
    const auto from = from_vector.Values<OwnedState*>();
    const auto to = to_vector.Values<OwnedState*>();
    const bool may_take =
      input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE;
    for (idx_t at = 0; at != count; ++at) {
      auto& source = from[at].GetValue()->owned;
      auto& target = *to[at].GetValue();
      if (source && !target.owned && may_take) {
        target.owned = std::move(source);
      } else if (source) {
        target.Get().Append(*source);
      }
    }
  }

  template<typename Write>
  static void Finish(const Vector& states_vector, Vector& result, idx_t count,
                     idx_t offset, Write&& write) {
    const auto states = states_vector.Values<OwnedState*>();
    auto* out = FlatVector::GetDataMutable<string_t>(result);
    auto& heap = StringVector::GetStringHeap(result);
    for (idx_t at = 0; at != count; ++at) {
      const std::optional<string_t> written =
        write(states[at].GetValue()->owned.get(), heap);
      if (written) {
        out[offset + at] = *written;
      } else {
        FlatVector::SetNull(result, offset + at, true);
      }
    }
  }

  static AggregateFunctionSet OfRows(aggregate_update_t update,
                                     aggregate_finalize_t finish,
                                     bind_aggregate_function_t bind,
                                     std::vector<GeoParameter> options) {
    AggregateFunction function{{},     LogicalType::BLOB, Size,   Start,
                               update, Combine,           finish, nullptr,
                               bind};
    function.SetStateDestructorCallback(Destroy);
    function.SetFallible();
    AddParameters(function.GetSignature(), {{"row", LogicalType::ANY}});
    AggregateFunctionSet set;
    set.AddFunction(function);
    for (auto& option : options) {
      AddParameters(function.GetSignature(), {std::move(option)});
      set.AddFunction(function);
    }
    return set;
  }

  std::unique_ptr<Owned> owned;
};

}  // namespace duckdb
