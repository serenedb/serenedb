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

#include <absl/base/internal/endian.h>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

bool PrefixFunction(const string_t& str, const string_t& pattern) {
  const auto size = pattern.GetSize();
  if (size > str.GetSize()) {
    return false;
  }
  const auto head = absl::little_endian::Load32(str.GetPrefix()) ^
                    absl::little_endian::Load32(pattern.GetPrefix());
  if (size <= string_t::PREFIX_LENGTH) {
    return (head & ((uint64_t{1} << (8 * size)) - 1)) == 0;
  }
  if (head) {
    return false;
  }
  const auto differences = [text = str.GetData(),
                            prefix = pattern.GetData()](idx_t at) {
    return absl::little_endian::Load64(text + at) ^
           absl::little_endian::Load64(prefix + at);
  };
  const auto next = differences(string_t::PREFIX_LENGTH);
  if (size <= string_t::INLINE_LENGTH) {
    return next << (8 * (string_t::INLINE_LENGTH - size)) == 0;
  }
  if (next) {
    return false;
  }
  const auto last = size - sizeof(uint64_t);
  for (auto at = string_t::INLINE_LENGTH; at < last; at += sizeof(uint64_t)) {
    if (differences(at)) {
      return false;
    }
  }
  return !differences(last);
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
