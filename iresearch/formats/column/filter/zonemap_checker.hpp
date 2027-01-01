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

#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class ZonemapChecker {
 public:
  virtual ~ZonemapChecker() = default;

  static std::unique_ptr<ZonemapChecker> CompileComparison(
    ExpressionType comparison, const Value& constant);
  static std::unique_ptr<ZonemapChecker> CompileBetween(
    ExpressionType lower_comparison, const Value& lower,
    ExpressionType upper_comparison, const Value& upper);
  static std::unique_ptr<ZonemapChecker> CompileIn(
    const LogicalType& type, const std::vector<const Value*>& values);
  static std::unique_ptr<ZonemapChecker> CompileLength(
    irs::ColumnOutput length, ExpressionType comparison, int64_t constant);
  static std::unique_ptr<ZonemapChecker> CompileNullCheck(bool is_null);
  static std::unique_ptr<ZonemapChecker> CompileAnd(
    std::vector<std::unique_ptr<ZonemapChecker>> children,
    FilterPropagateResult folded = FilterPropagateResult::FILTER_ALWAYS_TRUE);
  static std::unique_ptr<ZonemapChecker> CompileOr(
    std::vector<std::unique_ptr<ZonemapChecker>> children,
    FilterPropagateResult folded = FilterPropagateResult::FILTER_ALWAYS_FALSE);
  static std::unique_ptr<ZonemapChecker> CompileDynamic(
    std::shared_ptr<DynamicFilterData> filter_data, LogicalType column_type);
  static std::unique_ptr<ZonemapChecker> CompileVerdict(
    FilterPropagateResult verdict);

  virtual FilterPropagateResult Check(
    const BaseStatistics& stats, optional_ptr<ClientContext> context) const = 0;

  virtual bool IsFullyCompiled() const { return true; }
  virtual uint64_t BoundVersion(bool newest) const { return 0; }
};

}  // namespace duckdb
namespace irs {

inline bool ZoneDead(duckdb::FilterPropagateResult verdict) noexcept {
  return verdict == duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE ||
         verdict == duckdb::FilterPropagateResult::FILTER_FALSE_OR_NULL;
}

}  // namespace irs
