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

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

template<bool IS_ASCII>
void InstrFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  NeedleFinder finders{args.data[1]};
  BinaryExecutor::Execute<string_t, string_t, int64_t>(
    args.data[0], args.data[1], result,
    [&](const string_t& haystack, const string_t& needle) -> int64_t {
      const auto location = finders.Find(haystack, needle);
      if (location == DConstants::INVALID_INDEX) {
        return 0;
      }
      const auto characters =
        IS_ASCII ? location : Utf8CharacterCount(haystack.GetData(), location);
      return UnsafeNumericCast<int64_t>(characters + 1);
    });
}

std::unique_ptr<BaseStatistics> InStrPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() == 2);
  // can only propagate stats if the children have stats
  // for strpos, we only care if the FIRST string has unicode or not
  if (!StringStats::CanContainUnicode(child_stats[0])) {
    expr.FunctionMutable().SetFunctionCallback(InstrFunction<true>);
  }
  return nullptr;
}

}  // namespace

ScalarFunction InstrFun::GetFunction() {
  auto function = ScalarFunction({}, LogicalType::BIGINT, InstrFunction<false>,
                                 nullptr, InStrPropagateStats);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  function.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  return function;
}

}  // namespace duckdb
