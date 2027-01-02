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

#include <absl/algorithm/container.h>

#include <cmath>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/operations/ordered_value.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate/quantile_state.hpp"
#include "server/function/binder.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Quantile Bind Data
//===--------------------------------------------------------------------===//

QuantileBindData::QuantileBindData(ClientContext& context,
                                   std::span<const double> percentiles)
  : context(context),
    // Descending order is encoded as a negative quantile parameter. A zero
    // fraction is stored as negative zero, so use the sign bit to detect that
    // case as well.
    desc(absl::c_any_of(percentiles, [](const double percentile) {
      return std::signbit(percentile);
    })) {
  std::vector<double> normalised;
  normalised.reserve(percentiles.size());
  quantiles.reserve(percentiles.size());
  for (const auto percentile : percentiles) {
    if (desc && percentile > 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("QUANTILE parameters must have consistent signs"));
    }
    normalised.push_back(std::abs(percentile));
    quantiles.emplace_back(Value::DOUBLE(normalised.back()));
  }
  order = PercentileOrder(normalised);
}

std::unique_ptr<FunctionData> QuantileBindData::BindMedian(
  BindAggregateFunctionInput& input) {
  auto result = std::make_unique<QuantileBindData>(input.GetClientContext());
  result->quantiles.emplace_back(Value::DECIMAL(int16_t(5), 2, 1));
  result->order.push_back(0);
  return result;
}

bool QuantileBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<QuantileBindData>(other_p);
  return desc == other.desc && quantiles == other.quantiles &&
         order == other.order;
}

void QuantileBindData::Serialize(Serializer& serializer,
                                 const optional_ptr<FunctionData> bind_data_p,
                                 const BoundAggregateFunction& function) {
  auto& bind_data = downCast<QuantileBindData>(*bind_data_p);
  std::vector<Value> raw;
  for (const auto& q : bind_data.quantiles) {
    raw.emplace_back(q.val);
  }
  serializer.WriteProperty(100, "quantiles", raw);
  serializer.WriteProperty(101, "order", bind_data.order);
  serializer.WriteProperty(102, "desc", bind_data.desc);
}

std::unique_ptr<FunctionData> QuantileBindData::Deserialize(
  Deserializer& deserializer, BoundAggregateFunction& function) {
  auto result =
    std::make_unique<QuantileBindData>(deserializer.Get<ClientContext&>());
  std::vector<Value> raw;
  deserializer.ReadProperty(100, "quantiles", raw);
  deserializer.ReadProperty(101, "order", result->order);
  deserializer.ReadProperty(102, "desc", result->desc);
  for (const auto& r : raw) {
    result->quantiles.emplace_back(r);
  }
  return std::move(result);
}

std::vector<double> ReadPercentiles(const BindAggregateFunctionInput& input,
                                    const double least,
                                    const PercentileErrors& errors) {
  const auto argument = input.GetNonNullConstant(1);
  const std::span<const Value> values =
    argument.type().id() == LogicalTypeId::LIST
      ? std::span{ListValue::GetChildren(argument)}
      : std::span{&argument, 1};
  std::vector<double> percentiles;
  percentiles.reserve(values.size());
  for (const auto& value : values) {
    if (value.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG(errors.null));
    }
    const auto percentile = value.GetValue<double>();
    if (Value::IsNan(percentile)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG(errors.nan));
    }
    if (percentile < least || percentile > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG(errors.range));
    }
    percentiles.push_back(percentile);
  }
  return percentiles;
}

//===--------------------------------------------------------------------===//
// Quantile Casts
//===--------------------------------------------------------------------===//
template<>
interval_t QuantileCast::Operation(const dtime_t& src, Vector& result) {
  return {0, 0, src.value};
}

template<>
string_t QuantileCast::Operation(const string_t& src, Vector& result) {
  return StringVector::CopyBlob(result, src);
}

namespace {

//===--------------------------------------------------------------------===//
// Quantile Operations
//===--------------------------------------------------------------------===//
template<typename RESULT, bool DISCRETE, bool LIST>
struct QuantilePercentileOperation : QuantileOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.linked_list.total_capacity == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(finalize_data.input.bind_data);
    const auto& quantiles =
      downCast<QuantileBindData>(*finalize_data.input.bind_data).quantiles;
    D_ASSERT(LIST || quantiles.size() == 1);
    using INPUT = STATE::InputType;
    WritePercentiles<RESULT, LIST>(
      finalize_data.result, target, LIST ? quantiles.size() : 1,
      [&](Vector& result, RESULT* values) {
        SelectQuantiles<INPUT, DISCRETE>(
          finalize_data, state.linked_list,
          [&](const idx_t q, const auto& interp, const INPUT* selected) {
            values[q] =
              interp.template Extract<INPUT, RESULT>(selected, result);
          });
      });
  }

  template<typename STATE>
  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames* subframes_per_row, idx_t count,
                     Vector& result, idx_t row_idx) {
    D_ASSERT(aggr_input_data.bind_data);
    const auto& bind_data =
      downCast<QuantileBindData>(*aggr_input_data.bind_data);
    D_ASSERT(LIST || bind_data.quantiles.size() == 1);
    const idx_t percentiles = LIST ? bind_data.quantiles.size() : 1;
    auto targets =
      FlatVector::GetDataMutable<PercentileResult<RESULT, LIST>>(result);

    ForEachQuantileFrame<STATE>(
      aggr_input_data, partition, g_state, l_state, subframes_per_row, count,
      percentiles * (DISCRETE ? 1 : 2), result,
      [&](const idx_t row, const auto& frame) {
        WritePercentiles<RESULT, LIST>(
          result, targets[row], percentiles,
          [&](Vector& owner, RESULT* values) {
            for (idx_t i = 0; i < percentiles; ++i) {
              const idx_t q = LIST ? bind_data.order[i] : 0;
              values[q] = frame.template Percentile<RESULT, DISCRETE>(
                bind_data.quantiles[q], owner);
            }
          });
      });
  }
};

//! Buffers the sort key of each input row in the state's linked list - NULL
//! inputs are skipped The quantile parameter is folded into the bind data by
//! the bind, but stays part of the expression tree - only the leading input
//! argument is consumed
void QuantileSortKeyUpdate(Vector inputs[], AggregateInputData& aggr_input_data,
                           idx_t input_count, Vector& states, idx_t count) {
  D_ASSERT(input_count >= 1);
  Vector sort_keys(LogicalType::BLOB);
  OrderedValue::Encode(inputs[0], count, OrderModifiers(), sort_keys);
  CreateSortKeyHelpers::CopyValidity(inputs[0], count, sort_keys);
  ListUpdateFunction<true>(&sort_keys, aggr_input_data, 1, states, count);
}

void QuantileCollatedSortKeyUpdate(Vector inputs[],
                                   AggregateInputData& aggr_input_data,
                                   idx_t input_count, Vector& states,
                                   idx_t count) {
  D_ASSERT(input_count >= 2);
  const OrderModifiers modifier;
  auto& value = inputs[0];
  auto& key = inputs[input_count - 1];
  DataChunk pair;
  pair.InitializeEmpty({key.GetType(), value.GetType()});
  pair.data[0].Reference(key);
  pair.data[1].Reference(value);
  pair.SetChildCardinality(count);
  Vector sort_keys(LogicalType::BLOB);
  CreateSortKeyHelpers::CreateExactSortKey(pair, {modifier, modifier},
                                           sort_keys);
  CreateSortKeyHelpers::CopyValidity(value, count, sort_keys);
  ListUpdateFunction<true>(&sort_keys, aggr_input_data, 1, states, count);
}

struct CollatedQuantileValues : FlattenedQuantileValues<string_t> {
  explicit CollatedQuantileValues(const LogicalType& key_type) {
    key.Initialize(Allocator::DefaultAllocator(), std::span(&key_type, 1), 1);
  }

  static std::unique_ptr<FunctionLocalState> Init(
    const BoundAggregateFunction& function, optional_ptr<FunctionData>) {
    return std::make_unique<CollatedQuantileValues>(
      function.GetArguments().back());
  }

  DataChunk key;
};

template<bool COLLATED>
void DecodeQuantileSortKey(AggregateFinalizeData& finalize_data,
                           string_t sort_key, Vector& result,
                           idx_t result_idx) {
  const OrderModifiers modifiers;
  if constexpr (COLLATED) {
    auto& key =
      downCast<CollatedQuantileValues>(*finalize_data.input.local_state).key;
    key.Reset();
    const auto key_size =
      CreateSortKeyHelpers::DecodeSortKey(sort_key, key.data[0], 0, modifiers);
    sort_key =
      string_t(sort_key.GetData() + key_size,
               UnsafeNumericCast<uint32_t>(sort_key.GetSize() - key_size));
    CreateSortKeyHelpers::DecodeSortKey(sort_key, result, result_idx,
                                        modifiers);
  } else {
    OrderedValue::Decode(sort_key, result, result_idx, modifiers);
  }
}

template<bool COLLATED>
struct QuantileSortKeyOperation : QuantileOperation {
  //! The fallback buffers sort keys instead of the input values
  static LogicalType GetElementType(AggregateInputData&) {
    return LogicalType::BLOB;
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (state.linked_list.total_capacity == 0) {
      finalize_data.ReturnNull();
      return;
    }
    Decode(state, finalize_data, finalize_data.result,
           finalize_data.result_idx);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.linked_list.total_capacity == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(finalize_data.input.bind_data);
    target = AppendPercentiles(
      finalize_data.result,
      downCast<QuantileBindData>(*finalize_data.input.bind_data)
        .quantiles.size(),
      [&](Vector& child, const idx_t begin) {
        Decode(state, finalize_data, child, begin);
      });
  }

  static void Decode(const QuantileState<string_t>& state,
                     AggregateFinalizeData& finalize_data, Vector& result,
                     const idx_t begin) {
    SelectQuantiles<string_t, true>(
      finalize_data, state.linked_list,
      [&](const idx_t q, const auto&, const string_t* sort_key) {
        DecodeQuantileSortKey<COLLATED>(finalize_data, *sort_key, result,
                                        begin + q);
      });
  }
};

template<typename INPUT, typename RESULT, bool DISCRETE, bool LIST>
AggregateFunction GetValueQuantile(const LogicalType& type,
                                   const LogicalType& result_type) {
  return QuantileBufferingAggregate<
    QuantileState<INPUT>, PercentileResult<RESULT, LIST>,
    QuantilePercentileOperation<RESULT, DISCRETE, LIST>>(
    type, PercentileType<LIST>(result_type));
}

template<bool COLLATED, bool LIST>
AggregateFunction GetSortKeyQuantile(const LogicalType& type) {
  using STATE = QuantileState<string_t>;
  using OP = QuantileSortKeyOperation<COLLATED>;

  AggregateFunction fun(
    {type}, PercentileType<LIST>(type), AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP,
                                       AggregateDestructorType::LEGACY>,
    COLLATED ? QuantileCollatedSortKeyUpdate : QuantileSortKeyUpdate,
    ListCombineFunction<OP>,
    LIST ? AggregateFunction::StateFinalize<STATE, list_entry_t, OP>
         : AggregateFunction::StateVoidFinalize<STATE, OP>,
    nullptr, nullptr, AggregateFunction::StateDestroy<STATE, OP>);
  if constexpr (COLLATED) {
    fun.SetInitLocalStateFinalizeCallback(CollatedQuantileValues::Init);
  } else {
    fun.SetInitLocalStateFinalizeCallback(
      FlattenedQuantileValues<string_t>::Init);
    fun.SetStructStateExport(
      QuantileStateLayout<STATE,
                          StateListType<StateSortKey<StateInputType<0>>>>);
  }
  return fun;
}

template<bool LIST>
AggregateFunction GetDiscreteQuantile(const LogicalType& type) {
  return irs::ResolveOr<
    DecimalTypes::With<int8_t, float, double, interval_t, string_t>>(
    type.InternalType(),
    [&]<typename T> { return GetValueQuantile<T, T, true, LIST>(type, type); },
    [&] { return GetSortKeyQuantile<false, LIST>(type); });
}

template<bool LIST>
AggregateFunction GetContinuousQuantile(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return GetValueQuantile<int8_t, double, false, LIST>(type,
                                                           LogicalType::DOUBLE);
    case LogicalTypeId::SMALLINT:
      return GetValueQuantile<int16_t, double, false, LIST>(
        type, LogicalType::DOUBLE);
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::INTEGER:
      return GetValueQuantile<int32_t, double, false, LIST>(
        type, LogicalType::DOUBLE);
    case LogicalTypeId::BIGINT:
      return GetValueQuantile<int64_t, double, false, LIST>(
        type, LogicalType::DOUBLE);
    case LogicalTypeId::HUGEINT:
      return GetValueQuantile<hugeint_t, double, false, LIST>(
        type, LogicalType::DOUBLE);
    case LogicalTypeId::FLOAT:
      return GetValueQuantile<float, float, false, LIST>(type, type);
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DOUBLE:
      return GetValueQuantile<double, double, false, LIST>(LogicalType::DOUBLE,
                                                           LogicalType::DOUBLE);
    case LogicalTypeId::DECIMAL:
      return irs::Resolve<DecimalTypes>(type.InternalType(), [&]<typename T> {
        return GetValueQuantile<T, T, false, LIST>(type, type);
      });
    case LogicalTypeId::DATE: {
      auto function = GetValueQuantile<date_t, timestamp_t, false, LIST>(
        type, LogicalType::TIMESTAMP);
      function.SetFallible();
      return function;
    }
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS: {
      auto function =
        GetValueQuantile<timestamp_t, timestamp_t, false, LIST>(type, type);
      function.SetFallible();
      return function;
    }
    case LogicalTypeId::TIME:
      return GetValueQuantile<dtime_t, dtime_t, false, LIST>(type, type);
    case LogicalTypeId::TIME_TZ:
      return GetValueQuantile<dtime_tz_t, dtime_tz_t, false, LIST>(type, type);
    case LogicalTypeId::INTERVAL:
      return GetValueQuantile<interval_t, interval_t, false, LIST>(type, type);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented continuous quantile aggregate"));
  }
}

//===--------------------------------------------------------------------===//
// Quantile binding
//===--------------------------------------------------------------------===//
constexpr PercentileErrors kQuantileErrors{
  .null = "QUANTILE parameter cannot be NULL",
  .nan = "QUANTILE parameter cannot be NaN",
  .range = "QUANTILE can only take parameters in the range [-1, 1]",
};

//! Binds the quantile parameter into the bind data. It stays part of the
//! expression tree, and the aggregate is handed it along with the input - the
//! update callbacks only consume the leading input argument
std::unique_ptr<FunctionData> BindQuantile(BindAggregateFunctionInput& input) {
  if (input.GetArguments().size() < 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("QUANTILE requires a range argument between [0, 1]"));
  }
  return std::make_unique<QuantileBindData>(
    input.GetClientContext(), ReadPercentiles(input, -1, kQuantileErrors));
}

//===--------------------------------------------------------------------===//
// Function definitions
//===--------------------------------------------------------------------===//
bool CanInterpolate(const LogicalType& type) {
  if (type.Base().IsNamed()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::INTERVAL:
      return true;
    default:
      return false;
  }
}

template<typename FUNCTION, bool LIST>
void BindDiscreteQuantile(BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  const auto type = arguments[0]->GetReturnType();
  auto key = arguments[0]->Copy();
  if (!ExpressionBinder::PushCollation(input.GetClientContext(), key, type)) {
    function.ReplaceImplementation(FUNCTION::Get(type));
    return;
  }
  auto collated = FUNCTION::Describe(GetSortKeyQuantile<true, LIST>(type));
  collated.GetSignature().AddParameter("key", key->GetReturnType());
  function.ReplaceImplementation(collated);
  arguments.push_back(std::move(key));
}

template<typename FUNCTION>
std::unique_ptr<FunctionData> DeserializeQuantile(
  Deserializer& deserializer, BoundAggregateFunction& function) {
  auto bind_data = QuantileBindData::Deserialize(deserializer, function);
  function.ReplaceImplementation(FUNCTION::Get(function.GetArguments()[0]));
  return bind_data;
}

struct MedianFunction {
  static AggregateFunction Get(const LogicalType& type) {
    if (!CanInterpolate(type)) {
      return Describe(GetDiscreteQuantile<false>(type));
    }
    auto fun = Describe(GetContinuousQuantile<false>(type));
    fun.SetIsHolistic(true);
    return fun;
  }

  static AggregateFunction Describe(AggregateFunction fun) {
    fun.SetName("median");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(DeserializeQuantile<MedianFunction>);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
    return fun;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& argument = input.GetArguments()[0];
    FunctionBinder::DropDomain(input.GetClientContext(), argument);
    const auto& type = argument->GetReturnType();
    if (CanInterpolate(type)) {
      input.GetBoundFunction().ReplaceImplementation(Get(type));
    } else {
      BindDiscreteQuantile<MedianFunction, false>(input);
    }
    return QuantileBindData::BindMedian(input);
  }
};

template<bool DISCRETE, bool LIST>
struct QuantileFunction {
  static AggregateFunction Get(const LogicalType& type) {
    if constexpr (DISCRETE) {
      return Describe(GetDiscreteQuantile<LIST>(type));
    } else {
      return Describe(GetContinuousQuantile<LIST>(type));
    }
  }

  static AggregateFunction Describe(AggregateFunction fun) {
    fun.SetName(DISCRETE ? "quantile_disc" : "quantile_cont");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(DeserializeQuantile<QuantileFunction>);
    // temporarily push an argument so we can bind the actual quantile
    fun.GetSignature().AddParameter("quantile",
                                    PercentileType<LIST>(LogicalType::DOUBLE));
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    if constexpr (!LIST) {
      fun.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
    }
    return fun;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto bind_data = BindQuantile(input);
    if constexpr (DISCRETE) {
      BindDiscreteQuantile<QuantileFunction, LIST>(input);
    } else {
      auto& function = input.GetBoundFunction();
      const auto& type = function.GetArguments()[0];
      function.ReplaceImplementation(
        Get(type.id() == LogicalTypeId::DECIMAL
              ? input.GetArguments()[0]->GetReturnType()
              : type));
    }
    return bind_data;
  }
};

template<bool LIST>
AggregateFunction ContinuousQuantileStub(const LogicalType& type) {
  return QuantileFunction<false, LIST>::Describe(
    QuantileStub(type,
                 type.id() == LogicalTypeId::DECIMAL
                   ? PercentileType<LIST>(type)
                   : GetContinuousQuantile<LIST>(type).GetReturnType(),
                 FunctionParameterKind::POSITIONAL_ONLY));
}

}  // namespace

AggregateFunctionSet MedianFun::GetFunctions() {
  AggregateFunctionSet set("median");
  auto median = MedianFunction::Describe(
    QuantileStub(LogicalType::ANY, LogicalType::ANY,
                 FunctionParameterKind::POSITIONAL_ONLY));
  median.SetIsHolistic(true);
  set.AddFunction(std::move(median));
  return set;
}

AggregateFunctionSet QuantileDiscFun::GetFunctions() {
  AggregateFunctionSet set("quantile_disc");
  auto stub = QuantileStub(LogicalType::ANY, LogicalType::ANY,
                           FunctionParameterKind::POSITIONAL_ONLY);
  set.AddFunction(QuantileFunction<true, false>::Describe(stub));
  set.AddFunction(QuantileFunction<true, true>::Describe(stub));
  // this function is here to report the missing quantile - it cannot be called
  // by users
  stub.SetBindCallback(BindQuantile);
  set.AddFunction(std::move(stub));
  return set;
}

AggregateFunctionSet QuantileContFun::GetFunctions() {
  AggregateFunctionSet quantile_cont("quantile_cont");
  for (const LogicalTypeId type :
       {LogicalTypeId::DECIMAL, LogicalTypeId::TINYINT, LogicalTypeId::SMALLINT,
        LogicalTypeId::INTEGER, LogicalTypeId::BIGINT, LogicalTypeId::HUGEINT,
        LogicalTypeId::FLOAT, LogicalTypeId::DOUBLE, LogicalTypeId::DATE,
        LogicalTypeId::TIMESTAMP, LogicalTypeId::TIME,
        LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIMESTAMP_TZ_NS,
        LogicalTypeId::TIME_TZ}) {
    quantile_cont.AddFunction(ContinuousQuantileStub<false>(type));
    quantile_cont.AddFunction(ContinuousQuantileStub<true>(type));
  }
  return quantile_cont;
}

}  // namespace duckdb
