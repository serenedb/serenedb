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

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/executor.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

template<typename T>
std::optional<T> ArgumentAt(const DataChunk& chunk, size_t argument,
                            idx_t row) {
  const auto values = chunk.data[argument].Values<T>();
  const auto value = values[row];
  return value.IsValid() ? std::optional{value.GetValue()} : std::nullopt;
}

template<typename Partition>
class PartitionWindow {
 public:
  static WindowFunction Function(LogicalType type,
                                 window_bind_function_t bind = nullptr) {
    WindowFunction function{
      {},         std::move(type), ExpressionType::WINDOW_FUNCTION,
      bind,       GetBounds,       Share,
      MakeGlobal, MakeLocal,       nullptr,
      Finalize,   Evaluate};
    function.SetCanOrderBy(false);
    function.SetCanIgnoreNulls(false);
    return function;
  }

 private:
  using Value = typename Partition::Value;

  class Global final : public WindowExecutorGlobalState {
   public:
    Global(ClientContext& client, const WindowExecutor& executor,
           idx_t payload_count, const ValidityMask& partition_mask,
           const ValidityMask& order_mask)
      : WindowExecutorGlobalState{client, executor, payload_count,
                                  partition_mask, order_mask},
        results{executor.wexpr.GetReturnType(),
                std::max<idx_t>(payload_count, 1)} {}

    void Compute(const WindowCollection& collection) {
      Partition partition{client, results};
      auto* values = FlatVector::GetDataMutableUnsafe<Value>(results);
      auto& valid = results.BufferMutable().GetValidityMask();
      idx_t first = 0;
      idx_t row = 0;
      const auto finish = [&] {
        if (row != first) {
          partition.Finish(values + first, valid, first);
        }
      };
      WindowCollectionChunkScanner scanner{
        *collection.inputs, collection.InputIds(executor.child_idx), 0};
      while (scanner.Scan()) {
        client.InterruptCheck();
        partition.Read(scanner.chunk);
        for (idx_t at = 0; at != scanner.chunk.size(); ++at, ++row) {
          if (row == 0 || partition_mask.RowIsValid(row)) {
            finish();
            first = row;
            partition.Start(scanner.chunk, at);
          }
          partition.Add(scanner.chunk, at);
        }
      }
      finish();
    }

    absl::Mutex lock;
    Vector results;
    bool is_computed = false;
  };

  static void GetBounds(WindowBoundsSet&, const BoundWindowExpression&) {}

  static void Share(WindowExecutor& executor, WindowSharedExpressions& shared) {
    for (const auto& child : executor.wexpr.GetChildren()) {
      executor.child_idx.push_back(
        shared.RegisterCollection(child, /*build_validity=*/false));
    }
  }

  static std::unique_ptr<GlobalSinkState> MakeGlobal(
    ClientContext& client, const WindowExecutor& executor, idx_t payload_count,
    const ValidityMask& partition_mask, const ValidityMask& order_mask) {
    return std::make_unique<Global>(client, executor, payload_count,
                                    partition_mask, order_mask);
  }

  static std::unique_ptr<LocalSinkState> MakeLocal(
    ExecutionContext& context, const GlobalSinkState& state) {
    return std::make_unique<WindowExecutorLocalState>(
      context, downCast<WindowExecutorGlobalState>(state));
  }

  static void Finalize(ExecutionContext&,
                       optional_ptr<WindowCollection> collection,
                       OperatorSinkInput& sink) {
    auto& state = downCast<Global>(sink.global_state);
    absl::MutexLock guard{state.lock};
    if (!state.is_computed) {
      state.Compute(*collection);
      state.is_computed = true;
    }
  }

  static void Evaluate(ExecutionContext&, DataChunk&, DataChunk& bounds,
                       Vector& result, idx_t row, OperatorSinkInput& sink) {
    const auto& results = downCast<Global>(sink.global_state).results;
    const auto count = bounds.size();
    const auto* values = FlatVector::GetData<Value>(results) + row;
    const auto valid = FlatVector::Validity(results);
    auto* out = FlatVector::GetDataMutableUnsafe<Value>(result);
    auto& out_valid = result.BufferMutable().GetValidityMask();
    if constexpr (std::is_same_v<Value, string_t>) {
      StringVector::AddHeapReference(result, results);
    }
    for (idx_t at = 0; at != count; ++at) {
      if (valid.RowIsValid(row + at)) {
        out[at] = values[at];
      } else {
        out_valid.SetInvalid(at);
      }
    }
  }
};

}  // namespace duckdb
