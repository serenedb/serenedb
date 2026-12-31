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

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "re2/literal_finder.h"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

template<typename MATCHES>
idx_t FindFrom(const unsigned char* haystack, idx_t haystack_size,
               const unsigned char* needle, idx_t needle_size, idx_t offset,
               const MATCHES& matches) {
  if (needle_size > haystack_size) {
    // needle is bigger than haystack: haystack cannot contain needle
    return DConstants::INVALID_INDEX;
  }
  const idx_t last = haystack_size - needle_size;
  while (offset <= last) {
    if (matches(haystack + offset)) {
      return offset;
    }
    if (offset++ == last) {
      break;
    }
    const auto next = FindByte(haystack + offset, last - offset + 1, needle[0]);
    if (next == DConstants::INVALID_INDEX) {
      break;
    }
    offset += next;
  }
  return DConstants::INVALID_INDEX;
}

template<typename WORD, idx_t SIZE>
idx_t FindWords(const unsigned char* haystack, idx_t haystack_size,
                const unsigned char* needle, idx_t offset) {
  constexpr idx_t TAIL = SIZE - sizeof(WORD);
  static_assert(TAIL <= sizeof(WORD));
  const auto head = Load<WORD>(needle);
  const auto tail = Load<WORD>(needle + TAIL);
  return FindFrom(haystack, haystack_size, needle, SIZE, offset,
                  [&](const unsigned char* location) {
                    return Load<WORD>(location) == head &&
                           Load<WORD>(location + TAIL) == tail;
                  });
}

struct ContainsOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(const TA& left, const TB& right) {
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
  const auto offset = FindByte(haystack, haystack_size, needle[0]);
  if (offset == DConstants::INVALID_INDEX) {
    return DConstants::INVALID_INDEX;
  }
  // switch algorithm depending on needle size
  switch (needle_size) {
    case 2:
      return FindWords<uint16_t, 2>(haystack, haystack_size, needle, offset);
    case 3:
      return FindWords<uint16_t, 3>(haystack, haystack_size, needle, offset);
    case 4:
      return FindWords<uint32_t, 4>(haystack, haystack_size, needle, offset);
    case 5:
      return FindWords<uint32_t, 5>(haystack, haystack_size, needle, offset);
    case 6:
      return FindWords<uint32_t, 6>(haystack, haystack_size, needle, offset);
    case 7:
      return FindWords<uint32_t, 7>(haystack, haystack_size, needle, offset);
    case 8:
      return FindWords<uint64_t, 8>(haystack, haystack_size, needle, offset);
    default: {
      constexpr idx_t HEAD = sizeof(uint64_t);
      const auto head = Load<uint64_t>(needle);
      return FindFrom(haystack, haystack_size, needle, needle_size, offset,
                      [&](const unsigned char* location) {
                        return Load<uint64_t>(location) == head &&
                               memcmp(location + HEAD, needle + HEAD,
                                      needle_size - HEAD) == 0;
                      });
    }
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

idx_t FindSeveralBytes(const unsigned char* haystack, idx_t haystack_size,
                       const unsigned char* needle, idx_t needle_size) {
  if (UseFinder(haystack_size, needle_size)) {
    const absl::string_view literal(const_char_ptr_cast(needle), needle_size);
    return FindWithFinder(re2::LiteralFinder(literal), literal, haystack,
                          haystack_size);
  }
  return FindShort(haystack, haystack_size, needle, needle_size);
}

}  // namespace

idx_t FindStrInStr(const string_t& haystack_s, const string_t& needle_s) {
  auto haystack = const_uchar_ptr_cast(haystack_s.GetData());
  auto haystack_size = haystack_s.GetSize();
  auto needle = const_uchar_ptr_cast(needle_s.GetData());
  auto needle_size = needle_s.GetSize();
  if (needle_size == 0) {
    // empty needle: always true
    return 0;
  }
  return needle_size == 1
           ? FindByte(haystack, haystack_size, *needle)
           : FindSeveralBytes(haystack, haystack_size, needle, needle_size);
}

static FilterPropagateResult ContainsFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  return PruneByPattern(
    input, [](const BaseStatistics& stats, const std::string& needle) {
      if (LongerThanEveryText(stats, needle.size())) {
        return FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }
      if (!StringStats::HasMinMax(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      const auto min = StringStats::Min(stats);
      if (min != StringStats::Max(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      // All strings share the stored prefix, so a needle within it always
      // matches.
      if (FindStrInStr(string_t(min), string_t(needle)) !=
          DConstants::INVALID_INDEX) {
        return TrueUnlessNull(stats.CanHaveNull());
      }
      // A missing needle could still occur beyond the truncated prefix.
      return StringStats::GetMinType(stats) == StringStatsType::EXACT_STATS &&
                 StringStats::GetMaxType(stats) == StringStatsType::EXACT_STATS
               ? FilterPropagateResult::FILTER_ALWAYS_FALSE
               : FilterPropagateResult::NO_PRUNING_POSSIBLE;
    });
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
