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

#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct StatsBindData : public FunctionData {
  explicit StatsBindData(Value stats_p = Value(LogicalType::VARIANT()))
    : stats(std::move(stats_p)) {}

  Value stats;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StatsBindData>(stats);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<StatsBindData>(other_p);
    return Value::NotDistinctFrom(stats, other.stats);
  }
};

void StatsFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StatsBindData>(*func_expr.BindInfo());
  result.Reference(info.stats, count_t(args.size()));
}

std::unique_ptr<FunctionData> StatsBind(BindScalarFunctionInput& input) {
  return std::make_unique<StatsBindData>();
}

std::unique_ptr<BaseStatistics> StatsPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& bind_data = input.bind_data;
  auto& info = downCast<StatsBindData>(*bind_data);
  const auto stats = input.statistics_hidden
                       ? BaseStatistics::CreateUnknown(child_stats[0].GetType())
                       : child_stats[0].Copy();
  info.stats = stats.ToStruct().CastAs(context, LogicalType::VARIANT());
  return nullptr;
}

}  // namespace

ScalarFunction StatsFun::GetFunction() {
  ScalarFunction stats({}, LogicalType::VARIANT(), StatsFunction, StatsBind,
                       StatsPropagateStats);
  stats.GetSignature().AddParameter("expression", LogicalType::ANY);
  stats.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  stats.SetStability(FunctionStability::VOLATILE);
  return stats;
}

}  // namespace duckdb
