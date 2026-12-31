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

// Descending order is encoded as a negative quantile parameter. A zero fraction
// is stored as negative zero, so use the sign bit to detect that case as well.
static bool QuantileDescending(double percentile) {
  return std::signbit(percentile);
}

QuantileBindData::QuantileBindData(ClientContext& context,
                                   std::span<const double> percentiles)
  : context(context), desc(absl::c_any_of(percentiles, QuantileDescending)) {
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
static void QuantileSortKeyUpdate(Vector inputs[],
                                  AggregateInputData& aggr_input_data,
                                  idx_t input_count, Vector& states,
                                  idx_t count) {
  D_ASSERT(input_count >= 1);
  Vector sort_keys(LogicalType::BLOB);
  CreateSortKeyHelpers::CreateExactSortKey(inputs[0], count, OrderModifiers(),
                                           sort_keys);
  CreateSortKeyHelpers::CopyValidity(inputs[0], count, sort_keys);
  ListUpdateFunction<true>(&sort_keys, aggr_input_data, 1, states, count);
}

static void QuantileCollatedSortKeyUpdate(Vector inputs[],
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
static void DecodeQuantileSortKey(AggregateFinalizeData& finalize_data,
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
  }
  CreateSortKeyHelpers::DecodeSortKey(sort_key, result, result_idx, modifiers);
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

//===--------------------------------------------------------------------===//
// Discrete Quantiles
//===--------------------------------------------------------------------===//
template<typename OP>
AggregateFunction GetDiscreteQuantileTemplated(const LogicalType& type) {
  return irs::ResolveOr<
    DecimalTypes::With<int8_t, float, double, interval_t, string_t>>(
    type.InternalType(),
    [&]<typename T> { return OP::template GetFunction<T>(type); },
    [&] { return OP::GetFallback(type); });
}

struct ScalarDiscreteQuantile {
  template<typename INPUT_TYPE>
  static AggregateFunction GetFunction(const LogicalType& type) {
    using STATE = QuantileState<INPUT_TYPE>;
    using OP = QuantilePercentileOperation<INPUT_TYPE, true, false>;
    auto fun = QuantileBufferingAggregate<STATE, INPUT_TYPE, OP>(type, type);
    fun.SetStructStateExport(QuantileStateLayout<STATE>);
    fun.SetWindowBatchCallback(OP::template Window<STATE>);
    fun.SetWindowInitCallback(OP::template WindowInit<STATE, INPUT_TYPE>);
    return fun;
  }

  static AggregateFunction GetFallback(const LogicalType& type) {
    auto fun = GetSortKeyFunction<false>(type);
    fun.SetStructStateExport(
      QuantileStateLayout<QuantileState<string_t>,
                          StateListType<StateSortKey<StateInputType<0>>>>);
    return fun;
  }

  static AggregateFunction GetCollated(const LogicalType& type) {
    return GetSortKeyFunction<true>(type);
  }

  template<bool COLLATED>
  static AggregateFunction GetSortKeyFunction(const LogicalType& type) {
    using STATE = QuantileState<string_t>;
    using OP = QuantileSortKeyOperation<COLLATED>;

    AggregateFunction fun(
      {type}, type, AggregateFunction::StateSize<STATE>,
      AggregateFunction::StateInitialize<STATE, OP,
                                         AggregateDestructorType::LEGACY>,
      COLLATED ? QuantileCollatedSortKeyUpdate : QuantileSortKeyUpdate,
      ListCombineFunction<OP>, AggregateFunction::StateVoidFinalize<STATE, OP>,
      nullptr, nullptr, AggregateFunction::StateDestroy<STATE, OP>);
    fun.SetInitLocalStateFinalizeCallback(
      COLLATED ? CollatedQuantileValues::Init
               : FlattenedQuantileValues<string_t>::Init);
    return fun;
  }
};

struct ListDiscreteQuantile {
  template<typename INPUT_TYPE>
  static AggregateFunction GetFunction(const LogicalType& type) {
    using STATE = QuantileState<INPUT_TYPE>;
    using OP = QuantilePercentileOperation<INPUT_TYPE, true, true>;
    auto fun = QuantileBufferingAggregate<STATE, list_entry_t, OP>(
      type, LogicalType::LIST(type));
    fun.SetStructStateExport(QuantileStateLayout<STATE>);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    fun.SetWindowBatchCallback(OP::template Window<STATE>);
    fun.SetWindowInitCallback(OP::template WindowInit<STATE, INPUT_TYPE>);
    return fun;
  }

  static AggregateFunction GetFallback(const LogicalType& type) {
    auto fun = GetSortKeyFunction<false>(type);
    fun.SetStructStateExport(
      QuantileStateLayout<QuantileState<string_t>,
                          StateListType<StateSortKey<StateInputType<0>>>>);
    return fun;
  }

  static AggregateFunction GetCollated(const LogicalType& type) {
    return GetSortKeyFunction<true>(type);
  }

  template<bool COLLATED>
  static AggregateFunction GetSortKeyFunction(const LogicalType& type) {
    using STATE = QuantileState<string_t>;
    using OP = QuantileSortKeyOperation<COLLATED>;

    AggregateFunction fun(
      {type}, LogicalType::LIST(type), AggregateFunction::StateSize<STATE>,
      AggregateFunction::StateInitialize<STATE, OP,
                                         AggregateDestructorType::LEGACY>,
      COLLATED ? QuantileCollatedSortKeyUpdate : QuantileSortKeyUpdate,
      ListCombineFunction<OP>,
      AggregateFunction::StateFinalize<STATE, list_entry_t, OP>, nullptr,
      nullptr, AggregateFunction::StateDestroy<STATE, OP>);
    fun.SetInitLocalStateFinalizeCallback(
      COLLATED ? CollatedQuantileValues::Init
               : FlattenedQuantileValues<string_t>::Init);
    return fun;
  }
};

AggregateFunction GetDiscreteQuantile(const LogicalType& type) {
  auto fun = GetDiscreteQuantileTemplated<ScalarDiscreteQuantile>(type);
  fun.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return fun;
}

AggregateFunction GetDiscreteQuantileList(const LogicalType& type) {
  return GetDiscreteQuantileTemplated<ListDiscreteQuantile>(type);
}

static AggregateFunction GetCollatedDiscreteQuantile(const LogicalType& type) {
  auto fun = ScalarDiscreteQuantile::GetCollated(type);
  fun.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return fun;
}

static std::unique_ptr<Expression> CollatedQuantileKey(
  ClientContext& context, const Expression& input) {
  auto key = input.Copy();
  if (!ExpressionBinder::PushCollation(context, key, input.GetReturnType())) {
    return nullptr;
  }
  return key;
}

//===--------------------------------------------------------------------===//
// Continuous Quantiles
//===--------------------------------------------------------------------===//
template<typename OP>
AggregateFunction GetContinuousQuantileTemplated(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return OP::template GetFunction<int8_t, double>(type,
                                                      LogicalType::DOUBLE);
    case LogicalTypeId::SMALLINT:
      return OP::template GetFunction<int16_t, double>(type,
                                                       LogicalType::DOUBLE);
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::INTEGER:
      return OP::template GetFunction<int32_t, double>(type,
                                                       LogicalType::DOUBLE);
    case LogicalTypeId::BIGINT:
      return OP::template GetFunction<int64_t, double>(type,
                                                       LogicalType::DOUBLE);
    case LogicalTypeId::HUGEINT:
      return OP::template GetFunction<hugeint_t, double>(type,
                                                         LogicalType::DOUBLE);
    case LogicalTypeId::FLOAT:
      return OP::template GetFunction<float, float>(type, type);
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DOUBLE:
      return OP::template GetFunction<double, double>(LogicalType::DOUBLE,
                                                      LogicalType::DOUBLE);
    case LogicalTypeId::DECIMAL:
      return irs::ResolveOr<DecimalTypes>(
        type.InternalType(),
        [&]<typename T> { return OP::template GetFunction<T, T>(type, type); },
        [&] {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Unimplemented continuous quantile DECIMAL aggregate"));
        });
    case LogicalTypeId::DATE: {
      auto function = OP::template GetFunction<date_t, timestamp_t>(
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
        OP::template GetFunction<timestamp_t, timestamp_t>(type, type);
      function.SetFallible();
      return function;
    }
    case LogicalTypeId::TIME:
      return OP::template GetFunction<dtime_t, dtime_t>(type, type);
    case LogicalTypeId::TIME_TZ:
      return OP::template GetFunction<dtime_tz_t, dtime_tz_t>(type, type);
    case LogicalTypeId::INTERVAL:
      return OP::template GetFunction<interval_t, interval_t>(type, type);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented continuous quantile aggregate"));
  }
}

struct ScalarContinuousQuantile {
  template<typename INPUT_TYPE, typename TARGET_TYPE>
  static AggregateFunction GetFunction(const LogicalType& input_type,
                                       const LogicalType& target_type) {
    using STATE = QuantileState<INPUT_TYPE>;
    using OP = QuantilePercentileOperation<TARGET_TYPE, false, false>;
    auto fun = QuantileBufferingAggregate<STATE, TARGET_TYPE, OP>(input_type,
                                                                  target_type);
    fun.SetStructStateExport(QuantileStateLayout<STATE>);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    fun.SetWindowBatchCallback(OP::template Window<STATE>);
    fun.SetWindowInitCallback(OP::template WindowInit<STATE, INPUT_TYPE>);
    return fun;
  }
};

struct ListContinuousQuantile {
  template<typename INPUT_TYPE, typename TARGET_TYPE>
  static AggregateFunction GetFunction(const LogicalType& input_type,
                                       const LogicalType& target_type) {
    using STATE = QuantileState<INPUT_TYPE>;
    using OP = QuantilePercentileOperation<TARGET_TYPE, false, true>;
    auto fun = QuantileBufferingAggregate<STATE, list_entry_t, OP>(
      input_type, LogicalType::LIST(target_type));
    fun.SetStructStateExport(QuantileStateLayout<STATE>);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    fun.SetWindowBatchCallback(OP::template Window<STATE>);
    fun.SetWindowInitCallback(OP::template WindowInit<STATE, INPUT_TYPE>);
    return fun;
  }
};

AggregateFunction GetContinuousQuantile(const LogicalType& type) {
  auto fun = GetContinuousQuantileTemplated<ScalarContinuousQuantile>(type);
  fun.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return fun;
}

AggregateFunction GetContinuousQuantileList(const LogicalType& type) {
  return GetContinuousQuantileTemplated<ListContinuousQuantile>(type);
}

//===--------------------------------------------------------------------===//
// Quantile binding
//===--------------------------------------------------------------------===//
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

static constexpr PercentileErrors kQuantileErrors{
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
static bool CanInterpolate(const LogicalType& type) {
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

struct MedianFunction {
  static AggregateFunction GetAggregate(const LogicalType& type) {
    return Describe(CanInterpolate(type) ? GetContinuousQuantile(type)
                                         : GetDiscreteQuantile(type));
  }

  static AggregateFunction GetCollatedAggregate(const LogicalType& type,
                                                const LogicalType& key_type) {
    auto fun = Describe(GetCollatedDiscreteQuantile(type));
    fun.GetSignature().AddParameter("key", key_type);
    return fun;
  }

  static AggregateFunction Describe(AggregateFunction fun) {
    fun.SetName("median");
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(Deserialize);
    return fun;
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data = QuantileBindData::Deserialize(deserializer, function);

    auto& input_type = function.GetArguments()[0];
    function.ReplaceImplementation(GetAggregate(input_type));
    return bind_data;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    FunctionBinder::DropDomain(input.GetClientContext(), arguments[0]);
    const auto type = arguments[0]->GetReturnType();
    auto key = CanInterpolate(type)
                 ? nullptr
                 : CollatedQuantileKey(input.GetClientContext(), *arguments[0]);
    if (key) {
      function.ReplaceImplementation(
        GetCollatedAggregate(type, key->GetReturnType()));
      arguments.push_back(std::move(key));
    } else {
      function.ReplaceImplementation(GetAggregate(type));
    }
    return QuantileBindData::BindMedian(input);
  }
};

static std::unique_ptr<FunctionData> BindDiscreteQuantile(
  BindAggregateFunctionInput& input,
  AggregateFunction (*get_aggregate)(const LogicalType&),
  AggregateFunction (*get_collated_aggregate)(const LogicalType&,
                                              const LogicalType&)) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto bind_data = BindQuantile(input);
  const auto type = arguments[0]->GetReturnType();
  auto key = CollatedQuantileKey(input.GetClientContext(), *arguments[0]);
  if (key) {
    function.ReplaceImplementation(
      get_collated_aggregate(type, key->GetReturnType()));
    arguments.push_back(std::move(key));
  } else {
    function.ReplaceImplementation(get_aggregate(type));
  }
  return bind_data;
}

struct DiscreteQuantileListFunction {
  static AggregateFunction GetAggregate(const LogicalType& type) {
    return Describe(GetDiscreteQuantileList(type));
  }

  static AggregateFunction GetCollatedAggregate(const LogicalType& type,
                                                const LogicalType& key_type) {
    auto fun = Describe(ListDiscreteQuantile::GetCollated(type));
    fun.GetSignature().AddParameter("key", key_type);
    return fun;
  }

  static AggregateFunction Describe(AggregateFunction fun) {
    fun.SetName("quantile_disc");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(Deserialize);
    // temporarily push an argument so we can bind the actual quantile
    fun.GetSignature().AddParameter("quantile",
                                    LogicalType::LIST(LogicalType::DOUBLE));
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    return fun;
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data = QuantileBindData::Deserialize(deserializer, function);

    auto& input_type = function.GetArguments()[0];
    function.ReplaceImplementation(GetAggregate(input_type));
    return bind_data;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    return BindDiscreteQuantile(input, GetAggregate, GetCollatedAggregate);
  }
};

struct DiscreteQuantileFunction {
  static AggregateFunction GetAggregate(const LogicalType& type) {
    return Describe(GetDiscreteQuantile(type));
  }

  static AggregateFunction GetCollatedAggregate(const LogicalType& type,
                                                const LogicalType& key_type) {
    auto fun = Describe(GetCollatedDiscreteQuantile(type));
    fun.GetSignature().AddParameter("key", key_type);
    return fun;
  }

  static AggregateFunction Describe(AggregateFunction fun) {
    fun.SetName("quantile_disc");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(Deserialize);
    // temporarily push an argument so we can bind the actual quantile
    fun.GetSignature().AddParameter("quantile", LogicalType::DOUBLE);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    return fun;
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data = QuantileBindData::Deserialize(deserializer, function);
    auto& quantile_data = downCast<QuantileBindData>(*bind_data);

    auto& input_type = function.GetArguments()[0];
    if (quantile_data.quantiles.size() == 1) {
      function.ReplaceImplementation(GetAggregate(input_type));
    } else {
      function.ReplaceImplementation(
        DiscreteQuantileListFunction::GetAggregate(input_type));
    }
    return bind_data;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    return BindDiscreteQuantile(input, GetAggregate, GetCollatedAggregate);
  }
};

struct ContinuousQuantileFunction {
  static AggregateFunction GetAggregate(const LogicalType& type) {
    auto fun = GetContinuousQuantile(type);
    fun.SetName("quantile_cont");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(Deserialize);
    // temporarily push an argument so we can bind the actual quantile
    fun.GetSignature().AddParameter("quantile", LogicalType::DOUBLE);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    return fun;
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data = QuantileBindData::Deserialize(deserializer, function);

    auto& input_type = function.GetArguments()[0];
    function.ReplaceImplementation(GetAggregate(input_type));
    return bind_data;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    auto impl =
      GetAggregate(function.GetArguments()[0].id() == LogicalTypeId::DECIMAL
                     ? arguments[0]->GetReturnType()
                     : function.GetArguments()[0]);
    function.ReplaceImplementation(impl);
    return BindQuantile(input);
  }
};

struct ContinuousQuantileListFunction {
  static AggregateFunction GetAggregate(const LogicalType& type) {
    auto fun = GetContinuousQuantileList(type);
    fun.SetName("quantile_cont");
    fun.SetBindCallback(Bind);
    fun.SetSerializeCallback(QuantileBindData::Serialize);
    fun.SetDeserializeCallback(Deserialize);
    // temporarily push an argument so we can bind the actual quantile
    auto list_of_double = LogicalType::LIST(LogicalType::DOUBLE);
    fun.GetSignature().AddParameter("quantile", list_of_double);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    return fun;
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto bind_data = QuantileBindData::Deserialize(deserializer, function);

    auto& input_type = function.GetArguments()[0];
    function.ReplaceImplementation(GetAggregate(input_type));
    return bind_data;
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    auto impl =
      GetAggregate(function.GetArguments()[0].id() == LogicalTypeId::DECIMAL
                     ? arguments[0]->GetReturnType()
                     : function.GetArguments()[0]);
    function.ReplaceImplementation(impl);
    return BindQuantile(input);
  }
};

template<typename OP>
static AggregateFunction EmptyQuantileFunction(LogicalType input,
                                               const LogicalType& result,
                                               const LogicalType& extra_arg) {
  AggregateFunction fun({std::move(input)}, result, nullptr, nullptr, nullptr,
                        nullptr, nullptr, nullptr, OP::Bind);
  fun.GetSignature().GetParameter(0).SetName("x");
  if (extra_arg.id() != LogicalTypeId::INVALID) {
    fun.GetSignature().AddParameter("quantile", extra_arg);
  }
  fun.SetSerializeCallback(QuantileBindData::Serialize);
  fun.SetDeserializeCallback(OP::Deserialize);
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  fun.SetIsHolistic(true);
  return fun;
}

AggregateFunctionSet MedianFun::GetFunctions() {
  AggregateFunctionSet set("median");
  set.AddFunction(EmptyQuantileFunction<MedianFunction>(
    LogicalType::ANY, LogicalType::ANY, LogicalTypeId::INVALID));
  return set;
}

AggregateFunctionSet QuantileDiscFun::GetFunctions() {
  AggregateFunctionSet set("quantile_disc");
  set.AddFunction(EmptyQuantileFunction<DiscreteQuantileFunction>(
    LogicalType::ANY, LogicalType::ANY, LogicalType::DOUBLE));
  set.AddFunction(EmptyQuantileFunction<DiscreteQuantileListFunction>(
    LogicalType::ANY, LogicalType::ANY,
    LogicalType::LIST(LogicalType::DOUBLE)));
  // this function is here for deserialization - it cannot be called by users
  set.AddFunction(EmptyQuantileFunction<DiscreteQuantileFunction>(
    LogicalType::ANY, LogicalType::ANY, LogicalType::INVALID));
  return set;
}

static std::vector<LogicalType> GetContinuousQuantileTypes() {
  return {LogicalType::TINYINT,      LogicalType::SMALLINT,
          LogicalType::INTEGER,      LogicalType::BIGINT,
          LogicalType::HUGEINT,      LogicalType::FLOAT,
          LogicalType::DOUBLE,       LogicalType::DATE,
          LogicalType::TIMESTAMP,    LogicalType::TIME,
          LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_TZ_NS,
          LogicalType::TIME_TZ};
}

AggregateFunctionSet QuantileContFun::GetFunctions() {
  AggregateFunctionSet quantile_cont("quantile_cont");
  quantile_cont.AddFunction(EmptyQuantileFunction<ContinuousQuantileFunction>(
    LogicalTypeId::DECIMAL, LogicalTypeId::DECIMAL, LogicalType::DOUBLE));
  quantile_cont.AddFunction(
    EmptyQuantileFunction<ContinuousQuantileListFunction>(
      LogicalTypeId::DECIMAL, LogicalType::LIST(LogicalTypeId::DECIMAL),
      LogicalType::LIST(LogicalType::DOUBLE)));
  for (const auto& type : GetContinuousQuantileTypes()) {
    quantile_cont.AddFunction(EmptyQuantileFunction<ContinuousQuantileFunction>(
      type, GetContinuousQuantile(type).GetReturnType(), LogicalType::DOUBLE));
    quantile_cont.AddFunction(
      EmptyQuantileFunction<ContinuousQuantileListFunction>(
        type, GetContinuousQuantileList(type).GetReturnType(),
        LogicalType::LIST(LogicalType::DOUBLE)));
  }
  return quantile_cont;
}

}  // namespace duckdb
