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

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static bool StartsWith(const unsigned char* haystack, idx_t haystack_size,
                       const unsigned char* needle, idx_t needle_size) {
  D_ASSERT(needle_size > 0);
  if (needle_size > haystack_size) {
    // needle is bigger than haystack: haystack cannot start with needle
    return false;
  }
  return memcmp(haystack, needle, needle_size) == 0;
}

static bool StartsWith(const string_t& haystack_s, const string_t& needle_s) {
  auto haystack = const_uchar_ptr_cast(haystack_s.GetData());
  auto haystack_size = haystack_s.GetSize();
  auto needle = const_uchar_ptr_cast(needle_s.GetData());
  auto needle_size = needle_s.GetSize();
  if (needle_size == 0) {
    // empty needle: always true
    return true;
  }
  return StartsWith(haystack, haystack_size, needle, needle_size);
}

struct StartsWithOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& left, const TB& right) {
    return StartsWith(left, right);
  }
};

ScalarFunction StartsWithOperatorFun::GetFunction() {
  ScalarFunction starts_with(
    {}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool,
                                   StartsWithOperator>);
  starts_with.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  starts_with.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  starts_with.SetFilterPruneCallback(PrefixFilterPrune);
  return starts_with;
}

}  // namespace duckdb
