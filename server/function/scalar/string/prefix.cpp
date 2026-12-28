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

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

bool PrefixFunction(const string_t& str, const string_t& pattern) {
  auto str_length = str.GetSize();
  auto patt_length = pattern.GetSize();
  if (patt_length > str_length) {
    return false;
  }
  if (patt_length <= string_t::PREFIX_LENGTH) {
    // short prefix
    if (patt_length == 0) {
      // length = 0, return true
      return true;
    }

    // prefix early out
    const char* str_pref = str.GetPrefix();
    const char* patt_pref = pattern.GetPrefix();
    for (idx_t i = 0; i < patt_length; ++i) {
      if (str_pref[i] != patt_pref[i]) {
        return false;
      }
    }
    return true;
  } else {
    // prefix early out
    const char* str_pref = str.GetPrefix();
    const char* patt_pref = pattern.GetPrefix();
    for (idx_t i = 0; i < string_t::PREFIX_LENGTH; ++i) {
      if (str_pref[i] != patt_pref[i]) {
        // early out
        return false;
      }
    }
    // compare the rest of the prefix
    const char* str_data = str.GetData();
    const char* patt_data = pattern.GetData();
    D_ASSERT(patt_length <= str_length);
    for (idx_t i = string_t::PREFIX_LENGTH; i < patt_length; ++i) {
      if (str_data[i] != patt_data[i]) {
        return false;
      }
    }
    return true;
  }
}

struct PrefixOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& left, const TB& right) {
    return PrefixFunction(left, right);
  }
};

}  // namespace

ScalarFunction PrefixFun::GetFunction() {
  ScalarFunction function(
    "prefix", {}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool, PrefixOperator>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  function.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  function.SetFilterPruneCallback(PrefixFilterPrune);
  return function;
}

}  // namespace duckdb
