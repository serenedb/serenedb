////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/scalar/list_functions.hpp"
#include "iresearch/function/scalar/map_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/function/scalar/struct_functions.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "re2/literal_finder.h"

namespace duckdb {
namespace {

struct ContainsAligned {
  template<typename UNSIGNED>
  static bool MatchRemainder(const unsigned char* haystack,
                             const unsigned char* needle, idx_t needle_size) {
    return true;
  }
};

struct ContainsUnaligned {
  template<typename UNSIGNED>
  static bool MatchRemainder(const unsigned char* haystack,
                             const unsigned char* needle, idx_t needle_size) {
    idx_t matches = 0;
    for (idx_t i = sizeof(UNSIGNED); i < needle_size; i++) {
      matches += haystack[i] == needle[i];
    }
    return matches == needle_size - sizeof(UNSIGNED);
  }
};

struct ContainsGeneric {
  template<typename UNSIGNED>
  static bool MatchRemainder(const unsigned char* haystack,
                             const unsigned char* needle, idx_t needle_size) {
    return memcmp(haystack + sizeof(UNSIGNED), needle + sizeof(UNSIGNED),
                  needle_size - sizeof(UNSIGNED)) == 0;
  }
};

template<typename UNSIGNED, typename OP>
static idx_t Contains(const unsigned char* haystack, idx_t haystack_size,
                      const unsigned char* needle, idx_t needle_size,
                      idx_t base_offset) {
  if (needle_size > haystack_size) {
    // needle is bigger than haystack: haystack cannot contain needle
    return DConstants::INVALID_INDEX;
  }
  haystack_size -= needle_size - 1;
  auto needle_entry = Load<UNSIGNED>(needle);
  for (idx_t offset = 0; offset < haystack_size; offset++) {
    // start off by performing a memchr to find the first character of the
    auto location = static_cast<const unsigned char*>(
      memchr(haystack + offset, needle[0], haystack_size - offset));
    if (!location) {
      return DConstants::INVALID_INDEX;
    }
    // for this position we first compare the haystack with the needle
    offset = UnsafeNumericCast<idx_t>(location - haystack);
    auto haystack_entry = Load<UNSIGNED>(location);
    if (needle_entry == haystack_entry) {
      if (OP::template MatchRemainder<UNSIGNED>(location, needle,
                                                needle_size)) {
        return base_offset + offset;
      }
    }
  }
  return DConstants::INVALID_INDEX;
}

struct ContainsOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& left, const TB& right) {
    return FindStrInStr(left, right) != DConstants::INVALID_INDEX;
  }
};

}  // namespace

idx_t FindWithFinder(const re2::LiteralFinder& finder,
                     absl::string_view literal, const unsigned char* haystack,
                     idx_t haystack_size) {
  const auto begin = const_char_ptr_cast(haystack);
  const auto found = finder.Find(literal, begin, begin + haystack_size);
  return found ? UnsafeNumericCast<idx_t>(found - begin)
               : DConstants::INVALID_INDEX;
}

idx_t FindShort(const unsigned char* haystack, idx_t haystack_size,
                const unsigned char* needle, idx_t needle_size) {
  D_ASSERT(needle_size > 1);
  // start off by performing a memchr to find the first character of the
  const auto base_offset = FindByte(haystack, haystack_size, needle[0]);
  if (base_offset == DConstants::INVALID_INDEX) {
    return DConstants::INVALID_INDEX;
  }
  haystack_size -= base_offset;
  haystack += base_offset;
  // switch algorithm depending on needle size
  switch (needle_size) {
    case 2:
      return Contains<uint16_t, ContainsAligned>(haystack, haystack_size,
                                                 needle, 2, base_offset);
    case 3:
      return Contains<uint16_t, ContainsUnaligned>(haystack, haystack_size,
                                                   needle, 3, base_offset);
    case 4:
      return Contains<uint32_t, ContainsAligned>(haystack, haystack_size,
                                                 needle, 4, base_offset);
    case 5:
      return Contains<uint32_t, ContainsUnaligned>(haystack, haystack_size,
                                                   needle, 5, base_offset);
    case 6:
      return Contains<uint32_t, ContainsUnaligned>(haystack, haystack_size,
                                                   needle, 6, base_offset);
    case 7:
      return Contains<uint32_t, ContainsUnaligned>(haystack, haystack_size,
                                                   needle, 7, base_offset);
    case 8:
      return Contains<uint64_t, ContainsAligned>(haystack, haystack_size,
                                                 needle, 8, base_offset);
    default:
      return Contains<uint64_t, ContainsGeneric>(
        haystack, haystack_size, needle, needle_size, base_offset);
  }
}

namespace {

void ContainsFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& needle_vec = args.data[1];
  if (needle_vec.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(needle_vec)) {
    const auto needle_s = *ConstantVector::GetData<string_t>(needle_vec);
    const auto needle = const_uchar_ptr_cast(needle_s.GetData());
    const auto needle_size = needle_s.GetSize();
    if (needle_size > 1) {
      const re2::LiteralFinder finder(
        absl::string_view(needle_s.GetData(), needle_size));
      UnaryExecutor::Execute<string_t, bool>(
        args.data[0], result, args.size(), [&](const string_t& haystack_s) {
          const auto haystack = const_uchar_ptr_cast(haystack_s.GetData());
          const auto haystack_size = haystack_s.GetSize();
          return FindStrInStr(haystack, haystack_size, needle, needle_size,
                              finder) != DConstants::INVALID_INDEX;
        });
      return;
    }
  }
  BinaryExecutor::ExecuteStandard<string_t, string_t, bool, ContainsOperator>(
    args.data[0], args.data[1], result, args.size());
}

}  // namespace

idx_t FindSeveralBytes(const unsigned char* haystack, idx_t haystack_size,
                       const unsigned char* needle, idx_t needle_size) {
  if (UseFinder(haystack_size, needle_size)) {
    const absl::string_view literal(const_char_ptr_cast(needle), needle_size);
    return FindWithFinder(re2::LiteralFinder(literal), literal, haystack,
                          haystack_size);
  }
  return FindShort(haystack, haystack_size, needle, needle_size);
}

idx_t FindStrInStr(const string_t& haystack_s, const string_t& needle_s) {
  auto haystack = const_uchar_ptr_cast(haystack_s.GetData());
  auto haystack_size = haystack_s.GetSize();
  auto needle = const_uchar_ptr_cast(needle_s.GetData());
  auto needle_size = needle_s.GetSize();
  if (needle_size == 0) {
    // empty needle: always true
    return 0;
  }
  return FindStrInStr(haystack, haystack_size, needle, needle_size);
}

static FilterPropagateResult ContainsFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  auto& children = input.function.GetChildren();
  if (children.size() != 2 ||
      children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  auto haystack_stats = input.ChildStats(0);
  if (!haystack_stats ||
      haystack_stats->GetStatsType() != StatisticsType::STRING_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!haystack_stats->CanHaveNoNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

  auto& needle_value =
    downCast<BoundConstantExpression>(*children[1]).GetValue();
  if (needle_value.IsNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  auto& needle = StringValue::Get(needle_value);

  // if the max string length is less than the needle size, we can prune the
  // filter.
  if (StringStats::HasMaxStringLength(*haystack_stats) &&
      StringStats::MaxStringLength(*haystack_stats) < needle.size()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

  if (!StringStats::HasMinMax(*haystack_stats)) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  const auto min = StringStats::Min(*haystack_stats);
  const auto max = StringStats::Max(*haystack_stats);
  if (min != max) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  // All strings share the stored prefix, so a needle within it always matches.
  if (FindStrInStr(string_t(min), string_t(needle)) ==
      DConstants::INVALID_INDEX) {
    // A missing needle could still occur beyond the truncated prefix.
    if (StringStats::GetMinType(*haystack_stats) !=
          StringStatsType::EXACT_STATS ||
        StringStats::GetMaxType(*haystack_stats) !=
          StringStatsType::EXACT_STATS) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  return haystack_stats->CanHaveNull()
           ? FilterPropagateResult::FILTER_TRUE_OR_NULL
           : FilterPropagateResult::FILTER_ALWAYS_TRUE;
}

ScalarFunction GetStringContains() {
  ScalarFunction string_fun("contains", {}, LogicalType::BOOLEAN,
                            ContainsFunction);
  string_fun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  string_fun.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  string_fun.SetFilterPruneCallback(ContainsFilterPrune);
  return string_fun;
}

ScalarFunctionSet ContainsFun::GetFunctions() {
  auto string_fun = GetStringContains();
  auto list_fun = ListContainsFun::GetFunction();
  auto map_fun = MapContainsFun::GetFunction();
  auto struct_fun = StructContainsFun::GetFunction();
  ScalarFunctionSet set("contains");
  set.AddFunction(string_fun);
  set.AddFunction(list_fun);
  set.AddFunction(map_fun);
  set.AddFunction(struct_fun);
  return set;
}

}  // namespace duckdb
