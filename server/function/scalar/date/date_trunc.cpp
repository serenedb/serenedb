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

#include "iresearch/types/date.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/date_trunc_fast.hpp"
#include "server/function/scalar/date/functions.hpp"

namespace duckdb {
namespace {

struct DateTruncBinaryOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA specifier, TB date) {
    const auto part = GetDatePartSpecifier(specifier.AsView());
    if (!Value::IsFinite(date)) {
      return Cast::Operation<TB, TR>(date);
    }
    return DateTrunc::Dispatch(part, [&](auto op) {
      return decltype(op)::template Operation<TB, TR>(date);
    });
  }
};

template<typename TA, typename TR>
void DateTruncFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  const auto& part_arg = args.data[0];
  const auto& date_arg = args.data[1];

  if (part_arg.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    // Common case of constant part.
    if (ConstantVector::IsNull(part_arg)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("DateTrunc called with constant NULL part"));
    }
    const auto type = GetDatePartSpecifier(
      ConstantVector::GetData<string_t>(part_arg)->GetString());
    DateTruncFast::Execute<TA, TR>(type, date_arg, result, args.size());
  } else {
    BinaryExecutor::ExecuteStandard<string_t, TA, TR, DateTruncBinaryOperator>(
      part_arg, date_arg, result);
  }
}

template<typename TA, typename TR, typename OP>
bool TryTruncateBound(TA input, TR& bound) {
  if (Value::IsFinite(input)) {
    return DateTrunc::TryTruncate<OP>(input, bound);
  }
  bound = Cast::template Operation<TA, TR>(input);
  return true;
}

template<typename TA, typename TR, typename OP>
std::unique_ptr<BaseStatistics> DateTruncStatistics(
  std::span<BaseStatistics> child_stats) {
  // we can only propagate date stats if the child has stats
  auto& nstats = child_stats[1];
  if (!NumericStats::HasMinMax(nstats)) {
    return nullptr;
  }
  // run the operator on both the min and the max, this gives us the [min, max]
  // bound
  auto min = NumericStats::GetMin<TA>(nstats);
  auto max = NumericStats::GetMax<TA>(nstats);
  if (min > max) {
    return nullptr;
  }

  // Infinite values are unmodified
  TR min_part;
  TR max_part;
  if (!TryTruncateBound<TA, TR, OP>(min, min_part) ||
      !TryTruncateBound<TA, TR, OP>(max, max_part)) {
    return nullptr;
  }

  auto min_value = Value::CreateValue(min_part);
  auto max_value = Value::CreateValue(max_part);
  auto result = NumericStats::CreateEmpty(min_value.type());
  NumericStats::SetMin(result, min_value);
  NumericStats::SetMax(result, max_value);

  result.CombineValidity(child_stats[0], child_stats[1]);
  return result.ToUnique();
}

template<typename TA, typename TR, typename OP>
std::unique_ptr<BaseStatistics> PropagateDateTruncStatistics(
  ClientContext& context, FunctionStatisticsInput& input) {
  return DateTruncStatistics<TA, TR, OP>(input.child_stats);
}

template<typename TA, typename TR>
function_statistics_t DateTruncStats(DatePartSpecifier type) {
  return DateTrunc::Dispatch(type, [](auto op) -> function_statistics_t {
    return PropagateDateTruncStatistics<TA, TR, decltype(op)>;
  });
}

std::unique_ptr<FunctionData> DateTruncBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  // Rebind to return a date if we are truncating that far - only possible if
  // the part is a constant
  auto part_constant = input.TryGetConstant(0);
  if (!part_constant || part_constant->IsNull()) {
    return nullptr;
  }
  const auto part_name = part_constant->ToString();
  const auto part_code = GetDatePartSpecifier(part_name);

  switch (bound_function.GetArguments()[1].id()) {
    case LogicalType::TIMESTAMP:
      bound_function.SetStatisticsCallback(
        DateTruncStats<timestamp_t, timestamp_t>(part_code));
      bound_function.SetFunctionCallback(
        DateTruncFast::Callback<timestamp_t, timestamp_t>(part_code));
      break;
    case LogicalType::DATE:
      bound_function.SetStatisticsCallback(
        DateTruncStats<date_t, timestamp_t>(part_code));
      bound_function.SetFunctionCallback(
        DateTruncFast::Callback<date_t, timestamp_t>(part_code));
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Temporal argument type for DATETRUNC"));
  }

  return nullptr;
}

}  // namespace

// Names the "part,timestamp" pair shared by date_trunc's per-type overloads.
static ScalarFunction NamePartTimestampArguments(ScalarFunction fun,
                                                 const LogicalType& type) {
  fun.GetSignature()
    .AddParameter("part", LogicalType::VARCHAR)
    .AddParameter("timestamp", type);
  return fun;
}

ScalarFunctionSet DateTruncFun::GetFunctions() {
  ScalarFunctionSet date_trunc("date_trunc");
  date_trunc.AddFunction(NamePartTimestampArguments(
    ScalarFunction({}, LogicalType::TIMESTAMP,
                   DateTruncFunction<timestamp_t, timestamp_t>, DateTruncBind),
    LogicalType::TIMESTAMP));
  date_trunc.AddFunction(NamePartTimestampArguments(
    ScalarFunction({}, LogicalType::TIMESTAMP,
                   DateTruncFunction<date_t, timestamp_t>, DateTruncBind),
    LogicalType::DATE));
  date_trunc.AddFunction(NamePartTimestampArguments(
    ScalarFunction({}, LogicalType::INTERVAL,
                   DateTruncFunction<interval_t, interval_t>),
    LogicalType::INTERVAL));
  date_trunc.ApplyToFunctions([](ScalarFunction& func) {
    func.SetFallible();
    if (func.GetSignature().GetParameter(1).GetType() !=
        LogicalType::INTERVAL) {
      func.SetArgProperties(1, ArgProperties().NonDecreasing());
    }
    func.SetBucketRewriteCallback(DateTruncBucketRewrite);
  });
  return date_trunc;
}

}  // namespace duckdb
