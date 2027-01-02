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
#include <functional>
#include <iterator>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/formats/column/filter/filters.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/filter/zonemap_checker.hpp"

namespace tests {

struct ColumnFilter {
  std::unique_ptr<duckdb::TableFilterState> State() const {
    auto state =
      std::make_unique<duckdb::TableFilterState>(executor.get(), checker.get());
    state->can_throw = can_throw;
    return state;
  }

  duckdb::FilterPropagateResult CheckStatistics(
    const duckdb::BaseStatistics& stats) const {
    return checker->Check(stats, nullptr);
  }

  std::unique_ptr<duckdb::FilterExecutor> executor;
  std::unique_ptr<duckdb::ZonemapChecker> checker;
  std::vector<duckdb::Value> constants;
  bool can_throw = false;
};

inline ColumnFilter Compared(duckdb::ExpressionType comparison,
                             const duckdb::Value& constant) {
  return {
    .executor = duckdb::MakeComparisonFilter(comparison, constant),
    .checker =
      constant.IsNull()
        ? duckdb::ZonemapChecker::CompileVerdict(
            duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE)
        : duckdb::ZonemapChecker::CompileComparison(comparison, constant),
    .constants = {constant},
  };
}

inline ColumnFilter AnyOf(const duckdb::LogicalType& type,
                          std::vector<duckdb::Value> values) {
  std::erase_if(values,
                [](const duckdb::Value& value) { return value.IsNull(); });
  std::vector<const duckdb::Value*> given;
  for (const auto& value : values) {
    given.push_back(&value);
  }
  return {
    .executor = duckdb::MakeInFilter(type.InternalType(), values),
    .checker = values.empty()
                 ? duckdb::ZonemapChecker::CompileVerdict(
                     duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE)
                 : duckdb::ZonemapChecker::CompileIn(type, given),
    .constants = std::move(values),
  };
}

inline ColumnFilter NullChecked(bool is_null) {
  return {
    .executor = duckdb::MakeNullFilter(is_null),
    .checker = duckdb::ZonemapChecker::CompileNullCheck(is_null),
  };
}

inline ColumnFilter Joined(bool all, ColumnFilter first, ColumnFilter second) {
  std::vector<std::unique_ptr<duckdb::FilterExecutor>> executors;
  executors.push_back(std::move(first.executor));
  executors.push_back(std::move(second.executor));
  std::vector<std::unique_ptr<duckdb::ZonemapChecker>> checkers;
  checkers.push_back(std::move(first.checker));
  checkers.push_back(std::move(second.checker));
  auto constants = std::move(first.constants);
  std::ranges::move(second.constants, std::back_inserter(constants));
  return {
    .executor = all
                  ? duckdb::MakeAndFilter(std::move(executors),
                                          duckdb::FilterOrder::AsGiven({1, 1}))
                  : duckdb::MakeOrFilter(std::move(executors)),
    .checker = all ? duckdb::ZonemapChecker::CompileAnd(std::move(checkers))
                   : duckdb::ZonemapChecker::CompileOr(std::move(checkers)),
    .constants = std::move(constants),
    .can_throw = first.can_throw || second.can_throw,
  };
}

inline ColumnFilter Both(ColumnFilter first, ColumnFilter second) {
  return Joined(true, std::move(first), std::move(second));
}

inline ColumnFilter Either(ColumnFilter first, ColumnFilter second) {
  return Joined(false, std::move(first), std::move(second));
}

inline ColumnFilter Within(std::shared_ptr<duckdb::DynamicFilterData> bound,
                           const duckdb::LogicalType& type) {
  return {
    .executor = duckdb::MakeDynamicFilter(bound, type),
    .checker = duckdb::ZonemapChecker::CompileDynamic(bound, type),
  };
}

class RowwiseFilter final : public duckdb::FilterExecutor {
 public:
  using Passes = std::function<bool(const duckdb::Value&)>;

  explicit RowwiseFilter(Passes passes) : _passes{std::move(passes)} {}

  duckdb::idx_t FilterSelection(duckdb::SelectionVector& sel,
                                duckdb::Vector& vector,
                                duckdb::idx_t /*scan_count*/,
                                duckdb::idx_t& approved) final {
    duckdb::SelectionVector kept{std::max<duckdb::idx_t>(approved, 1)};
    duckdb::idx_t count = 0;
    for (duckdb::idx_t i = 0; i < approved; ++i) {
      const auto row = sel.IsSet() ? sel.get_index(i) : i;
      if (_passes(vector.GetValue(row))) {
        kept.set_index(count++, row);
      }
    }
    sel.Initialize(kept);
    approved = count;
    return count;
  }

 private:
  Passes _passes;
};

inline ColumnFilter Rowwise(RowwiseFilter::Passes passes) {
  return {
    .executor = std::make_unique<RowwiseFilter>(std::move(passes)),
    .checker = duckdb::ZonemapChecker::CompileVerdict(
      duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE),
  };
}

}  // namespace tests
