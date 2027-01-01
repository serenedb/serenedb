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
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/uhugeint.hpp"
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

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    auto& bind_agg_data =
      downCast<BitstringAggBindData>(*unary_input.input.bind_data);
    if (!state.is_set) {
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
      idx_t bit_range = GetRange(bind_agg_data.min.GetValue<INPUT_TYPE>(),
                                 bind_agg_data.max.GetValue<INPUT_TYPE>());
      if (bit_range > MAX_BIT_RANGE) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        ERR_MSG("The range between min and max value (",
                                NumericHelper::ToString(state.min), " <-> ",
                                NumericHelper::ToString(state.max),
                                ") is too large for bitstring aggregation"));
      }
      auto target = unary_input.input.allocator.EmptyString(
        Bit::ComputeBitstringLen(bit_range));
      Bit::SetEmptyBitString(target, bit_range);

      state.value = target;
      state.is_set = true;
    }
    if (input >= state.min && input <= state.max) {
      Execute(state, input, state.min);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Value ", NumericHelper::ToString(input),
                              " is outside of provided min and max range (",
                              NumericHelper::ToString(state.min), " <-> ",
                              NumericHelper::ToString(state.max), ")"));
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename INPUT_TYPE>
  static idx_t GetRange(INPUT_TYPE min, INPUT_TYPE max) {
    if (min > max) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid explicit bitstring range: Minimum (",
                              NumericHelper::ToString(min), ") > maximum (",
                              NumericHelper::ToString(max), ")"));
    }
    const auto range = Hugeint::Convert(max) - Hugeint::Convert(min);
    if (range >= Hugeint::Convert(std::numeric_limits<idx_t>::max())) {
      return std::numeric_limits<idx_t>::max();
    }
    return Hugeint::Cast<idx_t>(range) + 1;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input, INPUT_TYPE min) {
    Bit::SetBit(state.value, UnsafeNumericCast<idx_t>(input - min), 1);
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
      target = StringVector::CopyBlob(finalize_data.result, state.value);
    }
  }

  static bool IgnoreNull() { return true; }
};

template<>
void BitStringAggOperation::Execute(BitAggState<hugeint_t>& state,
                                    hugeint_t input, hugeint_t min) {
  idx_t val;
  if (Hugeint::TryCast(input - min, val)) {
    Bit::SetBit(state.value, val, 1);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Range too large for bitstring aggregation"));
  }
}

template<>
idx_t BitStringAggOperation::GetRange(hugeint_t min, hugeint_t max) {
  hugeint_t result;
  if (!TrySubtractOperator::Operation(max, min, result)) {
    return std::numeric_limits<idx_t>::max();
  }
  idx_t range;
  if (!Hugeint::TryCast(result + 1, range) ||
      result == NumericLimits<hugeint_t>::Maximum()) {
    return std::numeric_limits<idx_t>::max();
  }
  return range;
}

template<>
void BitStringAggOperation::Execute(BitAggState<uhugeint_t>& state,
                                    uhugeint_t input, uhugeint_t min) {
  idx_t val;
  if (Uhugeint::TryCast(input - min, val)) {
    Bit::SetBit(state.value, val, 1);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Range too large for bitstring aggregation"));
  }
}

template<>
idx_t BitStringAggOperation::GetRange(uhugeint_t min, uhugeint_t max) {
  uhugeint_t result;
  if (!TrySubtractOperator::Operation(max, min, result)) {
    return std::numeric_limits<idx_t>::max();
  }
  idx_t range;
  if (!Uhugeint::TryCast(result + 1, range) ||
      result == NumericLimits<uhugeint_t>::Maximum()) {
    return std::numeric_limits<idx_t>::max();
  }
  return range;
}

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

void GetBitStringAggregate(const LogicalType& type,
                           AggregateFunctionSet& bitstring_agg) {
  switch (type.id()) {
    case LogicalType::TINYINT: {
      return BindBitString<int8_t>(bitstring_agg, type.id());
    }
    case LogicalType::SMALLINT: {
      return BindBitString<int16_t>(bitstring_agg, type.id());
    }
    case LogicalType::INTEGER: {
      return BindBitString<int32_t>(bitstring_agg, type.id());
    }
    case LogicalType::BIGINT: {
      return BindBitString<int64_t>(bitstring_agg, type.id());
    }
    case LogicalType::HUGEINT: {
      return BindBitString<hugeint_t>(bitstring_agg, type.id());
    }
    case LogicalType::UTINYINT: {
      return BindBitString<uint8_t>(bitstring_agg, type.id());
    }
    case LogicalType::USMALLINT: {
      return BindBitString<uint16_t>(bitstring_agg, type.id());
    }
    case LogicalType::UINTEGER: {
      return BindBitString<uint32_t>(bitstring_agg, type.id());
    }
    case LogicalType::UBIGINT: {
      return BindBitString<uint64_t>(bitstring_agg, type.id());
    }
    case LogicalType::UHUGEINT: {
      return BindBitString<uhugeint_t>(bitstring_agg, type.id());
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented bitstring aggregate"));
  }
}

}  // namespace

AggregateFunctionSet BitstringAggFun::GetFunctions() {
  AggregateFunctionSet bitstring_agg("bitstring_agg");
  for (auto& type : LogicalType::Integral()) {
    GetBitStringAggregate(type, bitstring_agg);
  }
  return bitstring_agg;
}

}  // namespace duckdb
