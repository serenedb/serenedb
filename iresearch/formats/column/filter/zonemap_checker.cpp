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

#include "iresearch/formats/column/filter/zonemap_checker.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/column/filter/conjunction_verdict.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"

namespace duckdb {
namespace {

FilterPropagateResult AllNullComparisonVerdict(ExpressionType comparison) {
  return comparison == ExpressionType::COMPARE_DISTINCT_FROM
           ? FilterPropagateResult::FILTER_ALWAYS_TRUE
           : FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

FilterPropagateResult ComparisonVerdict(const BaseStatistics& stats,
                                        ExpressionType comparison,
                                        FilterPropagateResult result) {
  if (stats.CanHaveNull() &&
      (result != FilterPropagateResult::FILTER_ALWAYS_FALSE ||
       comparison == ExpressionType::COMPARE_DISTINCT_FROM)) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return result;
}

FilterPropagateResult BetweenVerdict(const BaseStatistics& stats,
                                     FilterPropagateResult lower_result,
                                     FilterPropagateResult upper_result) {
  if (lower_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
      upper_result == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  if (lower_result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
      upper_result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
      !stats.CanHaveNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

FilterPropagateResult InVerdict(const BaseStatistics& stats,
                                FilterPropagateResult result) {
  if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
      stats.CanHaveNull()) {
    return FilterPropagateResult::FILTER_TRUE_OR_NULL;
  }
  return result;
}

template<typename T, ExpressionType COMPARISON>
class ComparisonZonemapChecker final : public ZonemapChecker {
 public:
  explicit ComparisonZonemapChecker(const Value& constant_p)
    : constant(constant_p.GetValueUnsafe<T>()) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return AllNullComparisonVerdict(COMPARISON);
    }
    auto result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
    if (NumericStats::HasMinMax(stats)) {
      result = NumericStats::CheckRange<T>(
        COMPARISON, NumericStats::GetMinUnsafe<T>(stats),
        NumericStats::GetMaxUnsafe<T>(stats), constant);
    }
    return ComparisonVerdict(stats, COMPARISON, result);
  }

 private:
  T constant;
};

template<typename T>
class BetweenZonemapChecker final : public ZonemapChecker {
 public:
  BetweenZonemapChecker(ExpressionType lower_comparison_p, const Value& lower_p,
                        ExpressionType upper_comparison_p, const Value& upper_p)
    : lower_comparison(lower_comparison_p),
      upper_comparison(upper_comparison_p),
      lower(lower_p.GetValueUnsafe<T>()),
      upper(upper_p.GetValueUnsafe<T>()) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (!NumericStats::HasMinMax(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto min_value = NumericStats::GetMinUnsafe<T>(stats);
    const auto max_value = NumericStats::GetMaxUnsafe<T>(stats);
    return BetweenVerdict(stats,
                          NumericStats::CheckRange<T>(
                            lower_comparison, min_value, max_value, lower),
                          NumericStats::CheckRange<T>(
                            upper_comparison, min_value, max_value, upper));
  }

 private:
  ExpressionType lower_comparison;
  ExpressionType upper_comparison;
  T lower;
  T upper;
};

template<typename T>
hugeint_t ToHugeint(T value) {
  return Hugeint::Convert(value);
}

hugeint_t ToHugeint(hugeint_t value) { return value; }

template<bool COVER_RANGE>
struct RangeCover {
  template<typename T>
  static bool Covers(T min_value, T max_value, idx_t count) {
    return false;
  }
};

template<>
struct RangeCover<true> {
  template<typename T>
  static bool Covers(T min_value, T max_value, idx_t count) {
    hugeint_t range;
    if (!TrySubtractOperator::Operation(ToHugeint(max_value),
                                        ToHugeint(min_value), range)) {
      return false;
    }
    return range == hugeint_t(NumericCast<int64_t>(count - 1));
  }
};

template<typename T, bool COVER_RANGE>
class InZonemapChecker final : public ZonemapChecker {
 public:
  explicit InZonemapChecker(const std::vector<const Value*>& values) {
    constants.reserve(values.size());
    for (auto* value : values) {
      constants.push_back(value->GetValueUnsafe<T>());
    }
    absl::c_sort(constants, ConstantLess);
    constants.erase(std::ranges::unique(constants, ConstantEquals).begin(),
                    constants.end());
  }

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (!NumericStats::HasMinMax(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto min_value = NumericStats::GetMinUnsafe<T>(stats);
    const auto max_value = NumericStats::GetMaxUnsafe<T>(stats);
    const auto lower = absl::c_lower_bound(constants, min_value, ConstantLess);
    const auto upper =
      std::upper_bound(lower, constants.end(), max_value, ConstantLess);
    if (lower == upper) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (Equals::Operation(min_value, max_value) ||
        RangeCover<COVER_RANGE>::Covers(min_value, max_value,
                                        NumericCast<idx_t>(upper - lower))) {
      return InVerdict(stats, FilterPropagateResult::FILTER_ALWAYS_TRUE);
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

 private:
  static bool ConstantLess(const T& left, const T& right) {
    return LessThan::Operation(left, right);
  }
  static bool ConstantEquals(const T& left, const T& right) {
    return Equals::Operation(left, right);
  }

 private:
  std::vector<T> constants;
};

class StringComparisonZonemapChecker final : public ZonemapChecker {
 public:
  StringComparisonZonemapChecker(ExpressionType comparison_p,
                                 string_t constant_p)
    : comparison(comparison_p), constant(constant_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return AllNullComparisonVerdict(comparison);
    }
    auto result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
    if (stats.GetStatsType() == StatisticsType::STRING_STATS) {
      result = StringStats::CheckZonemap(stats, comparison, constant);
    }
    return ComparisonVerdict(stats, comparison, result);
  }

 private:
  ExpressionType comparison;
  string_t constant;
};

class LengthZonemapChecker final : public ZonemapChecker {
 public:
  LengthZonemapChecker(irs::ColumnOutput length_p, ExpressionType comparison_p,
                       int64_t constant_p)
    : length(length_p), comparison(comparison_p), constant(constant_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return AllNullComparisonVerdict(comparison);
    }
    auto result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
    if (stats.GetStatsType() == StatisticsType::STRING_STATS) {
      const auto range = length == irs::ColumnOutput::ByteLength
                           ? StringStats::TryGetLengthRange(stats)
                           : StringStats::TryGetCodePointRange(stats);
      if (range) {
        result = NumericStats::CheckRange<int64_t>(
          comparison, NumericCast<int64_t>(range->min),
          NumericCast<int64_t>(range->max), constant);
      }
    }
    return ComparisonVerdict(stats, comparison, result);
  }

 private:
  irs::ColumnOutput length;
  ExpressionType comparison;
  int64_t constant;
};

class StringBetweenZonemapChecker final : public ZonemapChecker {
 public:
  StringBetweenZonemapChecker(ExpressionType lower_comparison_p,
                              string_t lower_p,
                              ExpressionType upper_comparison_p,
                              string_t upper_p)
    : lower_comparison(lower_comparison_p),
      upper_comparison(upper_comparison_p),
      lower(lower_p),
      upper(upper_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (stats.GetStatsType() != StatisticsType::STRING_STATS) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return BetweenVerdict(
      stats, StringStats::CheckZonemap(stats, lower_comparison, lower),
      StringStats::CheckZonemap(stats, upper_comparison, upper));
  }

 private:
  ExpressionType lower_comparison;
  ExpressionType upper_comparison;
  string_t lower;
  string_t upper;
};

class StringInZonemapChecker final : public ZonemapChecker {
 public:
  explicit StringInZonemapChecker(const std::vector<const Value*>& values) {
    constants.reserve(values.size());
    for (auto* value : values) {
      constants.emplace_back(StringValue::Get(*value));
    }
    absl::c_sort(constants, LessThan::Operation<string_t>);
    constants.erase(
      std::ranges::unique(constants, Equals::Operation<string_t>).begin(),
      constants.end());
  }

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (stats.GetStatsType() != StatisticsType::STRING_STATS ||
        !StringStats::HasMinMax(stats)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto min = StringStats::GetMinUnsafe(stats);
    const auto max = StringStats::GetMaxUnsafe(stats);
    const string_t min_bound(min.data(),
                             UnsafeNumericCast<uint32_t>(min.size()));
    const string_t max_bound(max.data(),
                             UnsafeNumericCast<uint32_t>(max.size()));
    const auto min_type = StringStats::GetMinType(stats);
    const auto max_type = StringStats::GetMaxType(stats);
    auto constant =
      std::partition_point(constants.begin(), constants.end(), [&](string_t c) {
        return StringStats::CompareStringStats(c, min_bound, min_type) < 0;
      });
    for (; constant != constants.end(); ++constant) {
      if (StringStats::CompareStringStats(*constant, max_bound, max_type) > 0) {
        break;
      }
      auto prune_result = StringStats::CheckZonemap(
        stats, ExpressionType::COMPARE_EQUAL, *constant);
      if (prune_result != FilterPropagateResult::FILTER_ALWAYS_FALSE) {
        return InVerdict(stats, prune_result);
      }
    }
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

 private:
  std::vector<string_t> constants;
};

class NullFlagsZonemapChecker final : public ZonemapChecker {
 public:
  explicit NullFlagsZonemapChecker(FilterPropagateResult all_null_verdict_p)
    : all_null_verdict(all_null_verdict_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (!stats.CanHaveNoNull()) {
      return all_null_verdict;
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

 private:
  FilterPropagateResult all_null_verdict;
};

template<bool IS_NULL>
class NullZonemapChecker final : public ZonemapChecker {
 public:
  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (IS_NULL ? !stats.CanHaveNull() : !stats.CanHaveNoNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (IS_NULL ? !stats.CanHaveNoNull() : !stats.CanHaveNull()) {
      return FilterPropagateResult::FILTER_ALWAYS_TRUE;
    }
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
};

template<bool IS_AND>
class ConjunctionZonemapChecker final : public ZonemapChecker {
 public:
  ConjunctionZonemapChecker(
    std::vector<std::unique_ptr<ZonemapChecker>> children_p,
    FilterPropagateResult folded_p)
    : children(std::move(children_p)), folded(folded_p) {
    for (auto& child : children) {
      fully_compiled = fully_compiled && child->IsFullyCompiled();
    }
  }

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    auto result = ConjunctionIdentity<IS_AND>();
    for (auto& child : children) {
      result = CombineConjunction<IS_AND>(result, child->Check(stats, context));
      if (IsTerminal<IS_AND>(result)) {
        return result;
      }
    }
    return CombineConjunction<IS_AND>(result, folded);
  }

  bool IsFullyCompiled() const final { return fully_compiled; }

 private:
  std::vector<std::unique_ptr<ZonemapChecker>> children;
  FilterPropagateResult folded;
  bool fully_compiled = true;
};

class DynamicZonemapChecker final : public ZonemapChecker {
 public:
  DynamicZonemapChecker(std::shared_ptr<DynamicFilterData> filter_data_p,
                        LogicalType column_type_p)
    : filter_data(std::move(filter_data_p)),
      column_type(std::move(column_type_p)) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    if (constant.TryRefresh(filter_data->Constant())) {
      compiled.reset();
      if (constant && constant->type() == column_type) {
        compiled = ZonemapChecker::CompileComparison(
          filter_data->comparison_type, *constant);
      }
    }
    return compiled ? compiled->Check(stats, context)
                    : FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

 private:
  std::shared_ptr<DynamicFilterData> filter_data;
  LogicalType column_type;
  mutable irs::Published<Value>::Reader constant;
  mutable std::unique_ptr<ZonemapChecker> compiled;
};

class ConstantZonemapChecker final : public ZonemapChecker {
 public:
  explicit ConstantZonemapChecker(FilterPropagateResult result_p)
    : result(result_p) {}

  FilterPropagateResult Check(const BaseStatistics& stats,
                              optional_ptr<ClientContext> context) const final {
    return result;
  }

 private:
  FilterPropagateResult result;
};

template<typename OP, typename... ARGS>
std::unique_ptr<ZonemapChecker> MakeIntegralChecker(PhysicalType physical,
                                                    ARGS&&... args) {
  switch (physical) {
    case PhysicalType::INT8:
      return OP::template Make<int8_t>(std::forward<ARGS>(args)...);
    case PhysicalType::INT16:
      return OP::template Make<int16_t>(std::forward<ARGS>(args)...);
    case PhysicalType::INT32:
      return OP::template Make<int32_t>(std::forward<ARGS>(args)...);
    case PhysicalType::INT64:
      return OP::template Make<int64_t>(std::forward<ARGS>(args)...);
    case PhysicalType::UINT8:
      return OP::template Make<uint8_t>(std::forward<ARGS>(args)...);
    case PhysicalType::UINT16:
      return OP::template Make<uint16_t>(std::forward<ARGS>(args)...);
    case PhysicalType::UINT32:
      return OP::template Make<uint32_t>(std::forward<ARGS>(args)...);
    case PhysicalType::UINT64:
      return OP::template Make<uint64_t>(std::forward<ARGS>(args)...);
    case PhysicalType::INT128:
      return OP::template Make<hugeint_t>(std::forward<ARGS>(args)...);
    default:
      return nullptr;
  }
}

template<typename OP, typename... ARGS>
std::unique_ptr<ZonemapChecker> MakeNumericChecker(PhysicalType physical,
                                                   ARGS&&... args) {
  switch (physical) {
    case PhysicalType::BOOL:
      return OP::template Make<bool>(std::forward<ARGS>(args)...);
    case PhysicalType::UINT128:
      return OP::template Make<uhugeint_t>(std::forward<ARGS>(args)...);
    case PhysicalType::FLOAT:
      return OP::template Make<float>(std::forward<ARGS>(args)...);
    case PhysicalType::DOUBLE:
      return OP::template Make<double>(std::forward<ARGS>(args)...);
    case PhysicalType::INTERVAL:
      return OP::template Make<interval_t>(std::forward<ARGS>(args)...);
    default:
      return MakeIntegralChecker<OP>(physical, std::forward<ARGS>(args)...);
  }
}

struct MakeComparisonChecker {
  template<typename T>
  static std::unique_ptr<ZonemapChecker> Make(ExpressionType comparison,
                                              const Value& constant) {
    switch (comparison) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return std::make_unique<
          ComparisonZonemapChecker<T, ExpressionType::COMPARE_EQUAL>>(constant);
      case ExpressionType::COMPARE_NOTEQUAL:
        return std::make_unique<
          ComparisonZonemapChecker<T, ExpressionType::COMPARE_NOTEQUAL>>(
          constant);
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return std::make_unique<
          ComparisonZonemapChecker<T, ExpressionType::COMPARE_DISTINCT_FROM>>(
          constant);
      case ExpressionType::COMPARE_LESSTHAN:
        return std::make_unique<
          ComparisonZonemapChecker<T, ExpressionType::COMPARE_LESSTHAN>>(
          constant);
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return std::make_unique<ComparisonZonemapChecker<
          T, ExpressionType::COMPARE_LESSTHANOREQUALTO>>(constant);
      case ExpressionType::COMPARE_GREATERTHAN:
        return std::make_unique<
          ComparisonZonemapChecker<T, ExpressionType::COMPARE_GREATERTHAN>>(
          constant);
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return std::make_unique<ComparisonZonemapChecker<
          T, ExpressionType::COMPARE_GREATERTHANOREQUALTO>>(constant);
      default:
        return nullptr;
    }
  }
};

struct MakeBetweenChecker {
  template<typename T>
  static std::unique_ptr<ZonemapChecker> Make(ExpressionType lower_comparison,
                                              const Value& lower,
                                              ExpressionType upper_comparison,
                                              const Value& upper) {
    return std::make_unique<BetweenZonemapChecker<T>>(lower_comparison, lower,
                                                      upper_comparison, upper);
  }
};

template<bool COVER_RANGE>
struct MakeInChecker {
  template<typename T>
  static std::unique_ptr<ZonemapChecker> Make(
    const std::vector<const Value*>& values) {
    return std::make_unique<InZonemapChecker<T, COVER_RANGE>>(values);
  }
};

}  // namespace

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileComparison(
  ExpressionType comparison, const Value& constant) {
  D_ASSERT(!constant.IsNull());
  const auto physical = constant.type().InternalType();
  auto checker =
    MakeNumericChecker<MakeComparisonChecker>(physical, comparison, constant);
  if (checker) {
    return checker;
  }
  if (physical == PhysicalType::VARCHAR) {
    return std::make_unique<StringComparisonZonemapChecker>(
      comparison, StringValue::Get(constant));
  }
  return std::make_unique<NullFlagsZonemapChecker>(
    AllNullComparisonVerdict(comparison));
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileBetween(
  ExpressionType lower_comparison, const Value& lower,
  ExpressionType upper_comparison, const Value& upper) {
  D_ASSERT(!lower.IsNull() && !upper.IsNull());
  const auto physical = lower.type().InternalType();
  auto checker = MakeNumericChecker<MakeBetweenChecker>(
    physical, lower_comparison, lower, upper_comparison, upper);
  if (checker) {
    return checker;
  }
  if (physical == PhysicalType::VARCHAR) {
    return std::make_unique<StringBetweenZonemapChecker>(
      lower_comparison, StringValue::Get(lower), upper_comparison,
      StringValue::Get(upper));
  }
  return std::make_unique<NullFlagsZonemapChecker>(
    FilterPropagateResult::FILTER_ALWAYS_FALSE);
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileIn(
  const LogicalType& type, const std::vector<const Value*>& values) {
  const auto physical = type.InternalType();
  auto checker = type.IsIntegral() && physical != PhysicalType::UINT128
                   ? MakeIntegralChecker<MakeInChecker<true>>(physical, values)
                   : MakeNumericChecker<MakeInChecker<false>>(physical, values);
  if (checker) {
    return checker;
  }
  if (physical == PhysicalType::VARCHAR) {
    return std::make_unique<StringInZonemapChecker>(values);
  }
  return std::make_unique<NullFlagsZonemapChecker>(
    FilterPropagateResult::FILTER_ALWAYS_FALSE);
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileLength(
  irs::ColumnOutput length, ExpressionType comparison, int64_t constant) {
  return std::make_unique<LengthZonemapChecker>(length, comparison, constant);
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileNullCheck(bool is_null) {
  if (is_null) {
    return std::make_unique<NullZonemapChecker<true>>();
  }
  return std::make_unique<NullZonemapChecker<false>>();
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileAnd(
  std::vector<std::unique_ptr<ZonemapChecker>> children,
  FilterPropagateResult folded) {
  return std::make_unique<ConjunctionZonemapChecker<true>>(std::move(children),
                                                           folded);
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileOr(
  std::vector<std::unique_ptr<ZonemapChecker>> children,
  FilterPropagateResult folded) {
  return std::make_unique<ConjunctionZonemapChecker<false>>(std::move(children),
                                                            folded);
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileDynamic(
  std::shared_ptr<DynamicFilterData> filter_data, LogicalType column_type) {
  return std::make_unique<DynamicZonemapChecker>(std::move(filter_data),
                                                 std::move(column_type));
}

std::unique_ptr<ZonemapChecker> ZonemapChecker::CompileVerdict(
  FilterPropagateResult verdict) {
  return std::make_unique<ConstantZonemapChecker>(verdict);
}

}  // namespace duckdb
