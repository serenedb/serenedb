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

#include "iresearch/types/bit.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/executor.hpp"

namespace duckdb {
namespace {

template<typename INPUT_TYPE>
struct BitAggState {
  bool is_set;
  string_t value;
  INPUT_TYPE min;
  INPUT_TYPE max;
};

struct BitstringAggBindData : public FunctionData {
  Value min;
  Value max;

  BitstringAggBindData() {}

  BitstringAggBindData(Value min, Value max)
    : min(std::move(min)), max(std::move(max)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<BitstringAggBindData>(*this);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<BitstringAggBindData>(other_p);
    if (min.IsNull() && other.min.IsNull() && max.IsNull() &&
        other.max.IsNull()) {
      return true;
    }
    if (Value::NotDistinctFrom(min, other.min) &&
        Value::NotDistinctFrom(max, other.max)) {
      return true;
    }
    return false;
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction&) {
    auto& bind_data = downCast<BitstringAggBindData>(*bind_data_p);
    serializer.WriteProperty(100, "min", bind_data.min);
    serializer.WriteProperty(101, "max", bind_data.max);
  }

  static std::unique_ptr<FunctionData> Deserialize(Deserializer& deserializer,
                                                   BoundAggregateFunction&) {
    Value min;
    Value max;
    deserializer.ReadProperty(100, "min", min);
    deserializer.ReadProperty(101, "max", max);
    return std::make_unique<BitstringAggBindData>(min, max);
  }
};

struct BitStringAggOperation {
  static constexpr const idx_t MAX_BIT_RANGE =
    1000000000;  // for now capped at 1 billion bits

  template<typename INPUT_TYPE>
  static IRS_NO_INLINE void Start(BitAggState<INPUT_TYPE>& state,
                                  AggregateInputData& input) {
    auto& bind_agg_data = downCast<BitstringAggBindData>(*input.bind_data);
    if (bind_agg_data.min.IsNull() || bind_agg_data.max.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Could not retrieve required statistics. Alternatively, try "
                "by providing the statistics explicitly: BITSTRING_AGG(col, "
                "min, max) "));
    }
    state.min = bind_agg_data.min.GetValue<INPUT_TYPE>();
    state.max = bind_agg_data.max.GetValue<INPUT_TYPE>();
    if (state.min > state.max) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid explicit bitstring range: Minimum (",
                NumericHelper::ToString(state.min), ") > maximum (",
                NumericHelper::ToString(state.max), ")"));
    }
    const auto distance = Uhugeint::Distance(state.max, state.min);
    if (distance >= MAX_BIT_RANGE) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("The range between min and max value (",
                              NumericHelper::ToString(state.min), " <-> ",
                              NumericHelper::ToString(state.max),
                              ") is too large for bitstring aggregation"));
    }
    const auto bit_range = distance.lower + 1;
    state.value =
      input.allocator.EmptyString(Bit::ComputeBitstringLen(bit_range));
    Bit::SetEmptyBitString(state.value, bit_range);
    state.is_set = true;
  }

  template<typename INPUT_TYPE>
  [[noreturn]] static IRS_NO_INLINE void ThrowOutOfRange(
    const BitAggState<INPUT_TYPE>& state, const INPUT_TYPE& input) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Value ", NumericHelper::ToString(input),
                            " is outside of provided min and max range (",
                            NumericHelper::ToString(state.min), " <-> ",
                            NumericHelper::ToString(state.max), ")"));
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!state.is_set) [[unlikely]] {
      Start(state, unary_input.input);
    }
    if (input < state.min || input > state.max) [[unlikely]] {
      ThrowOutOfRange(state, input);
    }
    Bit::SetBit(state.value, Uhugeint::Distance(input, state.min).lower, true);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& unary_input) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set) {
      target.value = unary_input.allocator.CopyString(source.value);
      target.is_set = true;
      target.min = source.min;
      target.max = source.max;
    } else {
      Bit::Bitwise<std::bit_or<>, "OR">(source.value, target.value,
                                        target.value);
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      state.value.Finalize();
      target = StringVector::CopyBlob(finalize_data.result, state.value);
    }
  }

  static bool IgnoreNull() { return true; }
};

std::unique_ptr<BaseStatistics> BitstringPropagateStats(
  ClientContext& context, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input) {
  if (NumericStats::HasMinMax(input.child_stats[0])) {
    auto& bind_agg_data = downCast<BitstringAggBindData>(*input.bind_data);
    bind_agg_data.min = NumericStats::Min(input.child_stats[0]);
    bind_agg_data.max = NumericStats::Max(input.child_stats[0]);
  }
  return nullptr;
}

std::unique_ptr<FunctionData> BindBitstringAgg(
  BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() == 3) {
    auto min = input.GetConstant(1);
    auto max = input.GetConstant(2);
    return std::make_unique<BitstringAggBindData>(min, max);
  }
  return std::make_unique<BitstringAggBindData>();
}

template<typename TYPE>
void BindBitString(AggregateFunctionSet& bitstring_agg,
                   const LogicalTypeId& type) {
  auto function =
    AggregateFunction::UnaryAggregate<BitAggState<TYPE>, TYPE, string_t,
                                      BitStringAggOperation>(type,
                                                             LogicalType::BIT);
  function.SetFallible();
  function.SetBindCallback(
    BindBitstringAgg);  // create new a 'BitstringAggBindData'
  function.SetSerializeCallback(BitstringAggBindData::Serialize);
  function.SetDeserializeCallback(BitstringAggBindData::Deserialize);
  function.SetStatisticsCallback(
    BitstringPropagateStats);  // stores min and max from column stats in
                               // BitstringAggBindData
  function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  function.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  function.GetSignature().GetParameter(0).SetName("arg");
  bitstring_agg.AddFunction(
    function);  // uses the BitstringAggBindData to access statistics for
                // creating bitstring
  function.GetSignature().AddParameter("min", type).AddParameter("max", type);
  function.SetStatisticsCallback(
    nullptr);  // min and max are provided as arguments
  // note that the bind folds min and max into the bind data - they stay part of
  // the expression tree, and the update callback simply does not read them
  bitstring_agg.AddFunction(function);
}

}  // namespace

AggregateFunctionSet BitstringAggFun::GetFunctions() {
  AggregateFunctionSet bitstring_agg("bitstring_agg");
  for (auto& type : LogicalType::Integral()) {
    irs::Resolve<IntegralTypes>(type.InternalType(), [&]<typename T> {
      BindBitString<T>(bitstring_agg, type.id());
    });
  }
  return bitstring_agg;
}

}  // namespace duckdb
