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
#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

//! The quantile defaults to the median
constexpr double DEFAULT_QUANTILE = 0.5;
constexpr int32_t DEFAULT_SAMPLE_SIZE = 8192;

template<typename T>
struct ReservoirQuantileState {
  template<typename Value>
  void Add(idx_t added, idx_t sample_size, ArenaAllocator& allocator,
           Value&& value) {
    const auto begin = rows;
    const auto end = begin + added;
    if (begin == 0 && added != 0) {
      random = Random{Hash(value(0))};
    }
    for (; count < sample_size && rows < end; ++rows) {
      if (count == capacity) {
        Grow(sample_size, allocator);
      }
      sample[count++] = value(rows - begin);
    }
    for (const auto drawn = std::min(end, sample_size * DRAWN_ROWS);
         rows < drawn;) {
      const auto place = Below(++rows);
      if (place < count) {
        sample[place] = value(rows - 1 - begin);
      }
    }
    if (rows == end) {
      return;
    }
    if (next == 0) {
      StartSkipping();
    }
    for (; next < end; ++next, Skip()) {
      sample[Below(count)] = value(next - begin);
      log_threshold += std::log(NextRandom()) / static_cast<double>(count);
    }
    rows = end;
  }

  void Merge(const ReservoirQuantileState& other, idx_t sample_size,
             ArenaAllocator& allocator) {
    if (other.HasEveryRow()) {
      AddSample(other, sample_size, allocator);
    } else if (HasEveryRow()) {
      const auto own = *this;
      *this = other;
      sample = Allocate(count, allocator);
      capacity = count;
      std::copy_n(other.sample, count, sample);
      AddSample(own, sample_size, allocator);
    } else {
      MergeSampled(other);
    }
  }

  T* sample = nullptr;
  idx_t count = 0;

 private:
  using Random = absl::random_internal::pcg32_oneseq_engine;

  static constexpr idx_t DRAWN_ROWS = 16;

  static T* Allocate(idx_t size, ArenaAllocator& allocator) {
    return reinterpret_cast<T*>(allocator.AllocateAligned(size * sizeof(T)));
  }

  bool HasEveryRow() const { return rows == count; }

  idx_t Below(idx_t limit) {
    return limit <= std::numeric_limits<uint32_t>::max()
             ? absl::Uniform<uint32_t>(random, 0, static_cast<uint32_t>(limit))
             : absl::Uniform<uint64_t>(random, 0, limit);
  }

  double NextRandom() {
    return absl::Uniform<double>(absl::IntervalOpen, random, 0, 1);
  }

  void AddSample(const ReservoirQuantileState& other, idx_t sample_size,
                 ArenaAllocator& allocator) {
    Add(other.count, sample_size, allocator,
        [&](idx_t row) { return other.sample[row]; });
  }

  void Grow(idx_t sample_size, ArenaAllocator& allocator) {
    constexpr idx_t kFirstCapacity = 64;
    const auto old_capacity = std::exchange(
      capacity, std::min(std::max(kFirstCapacity, 2 * capacity), sample_size));
    auto* const old_sample =
      std::exchange(sample, Allocate(capacity, allocator));
    std::copy_n(old_sample, old_capacity, sample);
  }

  void StartSkipping() {
    const auto draw = [&](idx_t shape) {
      return std::gamma_distribution<double>{static_cast<double>(shape)}(
        random);
    };
    const auto kept = draw(count);
    log_threshold = std::log(kept / (kept + draw(rows - count + 1)));
    next = rows;
    Skip();
  }

  void Skip() {
    constexpr double kFarthest = 0x1p62;
    const auto skipped =
      std::log(NextRandom()) / std::log1p(-std::exp(log_threshold));
    next += static_cast<idx_t>(std::min(skipped, kFarthest));
  }

  void Choose(const T* from, idx_t chosen, T* to) {
    for (idx_t left = count; chosen != 0; --left, ++from) {
      if (Below(left) < chosen) {
        *to++ = *from;
        --chosen;
      }
    }
  }

  void MergeSampled(const ReservoirQuantileState& other) {
    idx_t own = 0;
    for (idx_t i = 0; i < count; ++i) {
      own += Below(rows + other.rows - i) < rows - own;
    }
    Choose(sample, own, sample);
    Choose(other.sample, count - own, sample + own);
    rows += other.rows;
    next = 0;
  }

  idx_t capacity = 0;
  idx_t rows = 0;
  idx_t next = 0;
  double log_threshold = 0;
  Random random;
};

struct ReservoirQuantileBindData : public FunctionData {
  ReservoirQuantileBindData() : decimal_type(LogicalType::INVALID) {}
  ReservoirQuantileBindData(double quantile_p, idx_t sample_size_p)
    : quantiles(1, quantile_p),
      sample_size(sample_size_p),
      decimal_type(LogicalType::INVALID) {}

  ReservoirQuantileBindData(std::vector<double> quantiles_p,
                            idx_t sample_size_p)
    : quantiles(std::move(quantiles_p)),
      sample_size(sample_size_p),
      decimal_type(LogicalType::INVALID) {}

  std::unique_ptr<FunctionData> Copy() const override {
    auto result =
      std::make_unique<ReservoirQuantileBindData>(quantiles, sample_size);
    result->decimal_type = decimal_type;
    return std::move(result);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ReservoirQuantileBindData>(other_p);
    return quantiles == other.quantiles && sample_size == other.sample_size &&
           decimal_type == other.decimal_type;
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function) {
    auto& bind_data = downCast<ReservoirQuantileBindData>(*bind_data_p);
    serializer.WriteProperty(100, "quantiles", bind_data.quantiles);
    serializer.WriteProperty(101, "sample_size", bind_data.sample_size);
    serializer.WriteProperty(102, "decimal_type", bind_data.decimal_type);
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundAggregateFunction& function) {
    auto result = std::make_unique<ReservoirQuantileBindData>();
    deserializer.ReadProperty(100, "quantiles", result->quantiles);
    deserializer.ReadProperty(101, "sample_size", result->sample_size);
    result->decimal_type =
      deserializer.ReadPropertyWithExplicitDefault<LogicalType>(
        102, "decimal_type", LogicalType::INVALID);
    return std::move(result);
  }

  std::vector<double> quantiles;
  idx_t sample_size;
  LogicalType decimal_type;
};

struct ReservoirQuantileOperation {
  static idx_t SampleSize(const AggregateInputData& input) {
    return downCast<ReservoirQuantileBindData>(*input.bind_data).sample_size;
  }

  template<typename STATE>
  static void Initialize(STATE& state) {
    std::construct_at(&state);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    state.Add(count, SampleSize(unary_input.input), unary_input.input.allocator,
              [&](idx_t) { return input; });
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    ConstantOperation<INPUT_TYPE, STATE, OP>(state, input, unary_input, 1);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput& unary_input, const sel_t* sel,
                          const SelectionVector& isel,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    const auto index = [&](idx_t row) {
      return isel.get_index(sel ? sel[row] : row);
    };
    if (!validity.CanHaveNull()) {
      state.Add(end - begin, SampleSize(unary_input.input),
                unary_input.input.allocator,
                [&](idx_t row) { return values[index(begin + row)]; });
      return;
    }
    for (idx_t row = begin; row < end; ++row) {
      const auto at = index(row);
      if (validity.RowIsValidUnsafe(at)) {
        Operation<INPUT_TYPE, STATE, OP>(state, values[at], unary_input);
      }
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input) {
    target.Merge(source, SampleSize(input), input.allocator);
  }

  static bool IgnoreNull() { return true; }
};

template<typename T>
void SelectOffset(T* values, const idx_t count, const idx_t offset) {
  irs::ordering::Select(values, count, offset, [](const T& lhs, const T& rhs) {
    return LessThan::Operation(lhs, rhs);
  });
}

struct ReservoirQuantileScalarOperation : public ReservoirQuantileOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
      return;
    }
    D_ASSERT(finalize_data.input.bind_data);
    auto& bind_data =
      downCast<ReservoirQuantileBindData>(*finalize_data.input.bind_data);
    D_ASSERT(bind_data.quantiles.size() == 1);
    auto offset = (idx_t)((double)(state.count - 1) * bind_data.quantiles[0]);
    SelectOffset(state.sample, state.count, offset);
    target = state.sample[offset];
  }
};

AggregateFunction GetReservoirQuantileAggregateFunction(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT8:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<int8_t>, int8_t, int8_t,
        ReservoirQuantileScalarOperation>(LogicalType::TINYINT,
                                          LogicalType::TINYINT);

    case PhysicalType::INT16:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<int16_t>, int16_t, int16_t,
        ReservoirQuantileScalarOperation>(LogicalType::SMALLINT,
                                          LogicalType::SMALLINT);

    case PhysicalType::INT32:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<int32_t>, int32_t, int32_t,
        ReservoirQuantileScalarOperation>(LogicalType::INTEGER,
                                          LogicalType::INTEGER);

    case PhysicalType::INT64:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<int64_t>, int64_t, int64_t,
        ReservoirQuantileScalarOperation>(LogicalType::BIGINT,
                                          LogicalType::BIGINT);

    case PhysicalType::INT128:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<hugeint_t>, hugeint_t, hugeint_t,
        ReservoirQuantileScalarOperation>(LogicalType::HUGEINT,
                                          LogicalType::HUGEINT);
    case PhysicalType::FLOAT:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<float>, float, float,
        ReservoirQuantileScalarOperation>(LogicalType::FLOAT,
                                          LogicalType::FLOAT);
    case PhysicalType::DOUBLE:
      return AggregateFunction::UnaryAggregate<
        ReservoirQuantileState<double>, double, double,
        ReservoirQuantileScalarOperation>(LogicalType::DOUBLE,
                                          LogicalType::DOUBLE);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented reservoir quantile aggregate"));
  }
}

template<typename CHILD_TYPE>
struct ReservoirQuantileListOperation : public ReservoirQuantileOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
      return;
    }

    D_ASSERT(finalize_data.input.bind_data);
    auto& bind_data =
      downCast<ReservoirQuantileBindData>(*finalize_data.input.bind_data);

    auto& result = ListVector::GetChildMutable(finalize_data.result);
    auto ridx = ListVector::GetListSize(finalize_data.result);
    ListVector::Reserve(finalize_data.result,
                        ridx + bind_data.quantiles.size());
    auto rdata = FlatVector::GetDataMutable<CHILD_TYPE>(result);

    auto& entry = target;
    entry.offset = ridx;
    entry.length = bind_data.quantiles.size();
    for (size_t q = 0; q < entry.length; ++q) {
      const auto& quantile = bind_data.quantiles[q];
      auto offset = (idx_t)((double)(state.count - 1) * quantile);
      SelectOffset(state.sample, state.count, offset);
      rdata[ridx + q] = state.sample[offset];
    }

    ListVector::SetListSize(finalize_data.result, entry.offset + entry.length);
  }
};

template<typename INPUT_TYPE, typename SAVE_TYPE>
AggregateFunction GetTypedReservoirQuantileListAggregateFunction(
  const LogicalType& type) {
  using STATE = ReservoirQuantileState<SAVE_TYPE>;
  using OP = ReservoirQuantileListOperation<INPUT_TYPE>;
  return AggregateFunction::UnaryAggregate<STATE, INPUT_TYPE, list_entry_t, OP>(
    type, LogicalType::LIST(type));
}

AggregateFunction GetReservoirQuantileListAggregateFunction(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return GetTypedReservoirQuantileListAggregateFunction<int8_t, int8_t>(
        type);
    case LogicalTypeId::SMALLINT:
      return GetTypedReservoirQuantileListAggregateFunction<int16_t, int16_t>(
        type);
    case LogicalTypeId::INTEGER:
      return GetTypedReservoirQuantileListAggregateFunction<int32_t, int32_t>(
        type);
    case LogicalTypeId::BIGINT:
      return GetTypedReservoirQuantileListAggregateFunction<int64_t, int64_t>(
        type);
    case LogicalTypeId::HUGEINT:
      return GetTypedReservoirQuantileListAggregateFunction<hugeint_t,
                                                            hugeint_t>(type);
    case LogicalTypeId::FLOAT:
      return GetTypedReservoirQuantileListAggregateFunction<float, float>(type);
    case LogicalTypeId::DOUBLE:
      return GetTypedReservoirQuantileListAggregateFunction<double, double>(
        type);
    case LogicalTypeId::DECIMAL:
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return GetTypedReservoirQuantileListAggregateFunction<int16_t,
                                                                int16_t>(type);
        case PhysicalType::INT32:
          return GetTypedReservoirQuantileListAggregateFunction<int32_t,
                                                                int32_t>(type);
        case PhysicalType::INT64:
          return GetTypedReservoirQuantileListAggregateFunction<int64_t,
                                                                int64_t>(type);
        case PhysicalType::INT128:
          return GetTypedReservoirQuantileListAggregateFunction<hugeint_t,
                                                                hugeint_t>(
            type);
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Unimplemented reservoir quantile list aggregate"));
      }
    default:
      // TODO: Add quantitative temporal types
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented reservoir quantile list aggregate"));
  }
}

double CheckReservoirQuantile(const Value& quantile_val) {
  if (quantile_val.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("RESERVOIR_QUANTILE QUANTILE parameter cannot be NULL"));
  }
  auto quantile = quantile_val.GetValue<double>();
  if (Value::IsNan(quantile)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("RESERVOIR_QUANTILE parameter cannot be NaN"));
  }
  if (quantile < 0 || quantile > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG(
        "RESERVOIR_QUANTILE can only take parameters in the range [0, 1]"));
  }
  return quantile;
}

//! Binds the quantile parameter and the sample size into the bind data. They
//! stay part of the expression tree, and the aggregate is handed them along
//! with the input - the update callbacks only consume the leading input
//! argument
std::unique_ptr<FunctionData> BindReservoirQuantile(
  BindAggregateFunctionInput& input) {
  Value quantile_val = input.GetConstant(1);
  std::vector<double> quantiles;
  if (quantile_val.type().id() != LogicalTypeId::LIST) {
    quantiles.push_back(CheckReservoirQuantile(quantile_val));
  } else {
    for (const auto& element_val : ListValue::GetChildren(quantile_val)) {
      quantiles.push_back(CheckReservoirQuantile(element_val));
    }
  }

  auto sample_size_val = input.GetNonNullConstant(2);
  auto sample_size = sample_size_val.GetValue<int32_t>();
  if (sample_size <= 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Size of the RESERVOIR_QUANTILE sample must be bigger than 0"));
  }

  return std::make_unique<ReservoirQuantileBindData>(
    quantiles, NumericCast<idx_t>(sample_size));
}

static std::unique_ptr<FunctionData> DeserializeReservoirQuantileDecimal(
  Deserializer& deserializer, BoundAggregateFunction& function);

static void SetDecimalImplementation(BoundAggregateFunction& function,
                                     const LogicalType& decimal_type,
                                     bool is_list) {
  auto declared_arguments = function.GetArguments();
  if (is_list) {
    function.ReplaceImplementation(
      GetReservoirQuantileListAggregateFunction(decimal_type));
  } else {
    switch (decimal_type.InternalType()) {
      case PhysicalType::INT16:
        function.ReplaceImplementation(
          AggregateFunction::UnaryAggregate<ReservoirQuantileState<int16_t>,
                                            int16_t, int16_t,
                                            ReservoirQuantileScalarOperation>(
            decimal_type, decimal_type));
        break;
      case PhysicalType::INT32:
        function.ReplaceImplementation(
          AggregateFunction::UnaryAggregate<ReservoirQuantileState<int32_t>,
                                            int32_t, int32_t,
                                            ReservoirQuantileScalarOperation>(
            decimal_type, decimal_type));
        break;
      case PhysicalType::INT64:
        function.ReplaceImplementation(
          AggregateFunction::UnaryAggregate<ReservoirQuantileState<int64_t>,
                                            int64_t, int64_t,
                                            ReservoirQuantileScalarOperation>(
            decimal_type, decimal_type));
        break;
      case PhysicalType::INT128:
        function.ReplaceImplementation(
          AggregateFunction::UnaryAggregate<ReservoirQuantileState<hugeint_t>,
                                            hugeint_t, hugeint_t,
                                            ReservoirQuantileScalarOperation>(
            decimal_type, decimal_type));
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Invalid physical type for decimal reservoir quantile"));
    }
  }
  for (idx_t i = function.GetArguments().size(); i < declared_arguments.size();
       i++) {
    function.GetArguments().push_back(declared_arguments[i]);
  }

  function.SetName("reservoir_quantile");
  function.SetSerializeCallback(ReservoirQuantileBindData::Serialize);
  function.SetDeserializeCallback(DeserializeReservoirQuantileDecimal);
}

static std::unique_ptr<FunctionData> DeserializeReservoirQuantileDecimal(
  Deserializer& deserializer, BoundAggregateFunction& function) {
  auto result = ReservoirQuantileBindData::Deserialize(deserializer, function);
  auto& bind_data = downCast<ReservoirQuantileBindData>(*result);
  auto& return_type = deserializer.Get<const LogicalType&>();
  bool is_list = function.GetReturnType().id() == LogicalTypeId::LIST ||
                 return_type.id() == LogicalTypeId::LIST;
  if (bind_data.decimal_type.id() == LogicalTypeId::INVALID &&
      !function.GetArguments().empty() &&
      function.GetArguments()[0].id() == LogicalTypeId::DECIMAL) {
    bind_data.decimal_type = function.GetArguments()[0];
  }

  if (bind_data.decimal_type.id() != LogicalTypeId::INVALID) {
    SetDecimalImplementation(function, bind_data.decimal_type, is_list);
  }

  return result;
}

std::unique_ptr<FunctionData> BindReservoirQuantileDecimal(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  auto decimal_type = arguments[0]->GetReturnType();
  bool is_list = function.GetArguments()[1].id() == LogicalTypeId::LIST;

  auto bind_data_ptr = BindReservoirQuantile(input);
  auto& bind_data = downCast<ReservoirQuantileBindData>(*bind_data_ptr);
  bind_data.decimal_type = decimal_type;

  SetDecimalImplementation(function, decimal_type, is_list);
  return bind_data_ptr;
}

AggregateFunction GetReservoirQuantileAggregate(PhysicalType type) {
  auto fun = GetReservoirQuantileAggregateFunction(type);
  fun.SetBindCallback(BindReservoirQuantile);
  fun.SetSerializeCallback(ReservoirQuantileBindData::Serialize);
  fun.SetDeserializeCallback(ReservoirQuantileBindData::Deserialize);
  // temporarily push an argument so we can bind the actual quantile
  fun.GetSignature().GetParameter(0).SetName("x");
  fun.GetSignature().AddParameter("quantile", LogicalType::DOUBLE,
                                  Value::DOUBLE(DEFAULT_QUANTILE));
  return fun;
}

AggregateFunction GetReservoirQuantileListAggregate(const LogicalType& type) {
  auto fun = GetReservoirQuantileListAggregateFunction(type);
  fun.SetBindCallback(BindReservoirQuantile);
  fun.SetSerializeCallback(ReservoirQuantileBindData::Serialize);
  fun.SetDeserializeCallback(ReservoirQuantileBindData::Deserialize);
  // temporarily push an argument so we can bind the actual quantile
  fun.GetSignature().GetParameter(0).SetName("x");
  auto list_of_double = LogicalType::LIST(LogicalType::DOUBLE);
  fun.GetSignature().AddParameter("quantile", list_of_double);
  return fun;
}

void DefineReservoirQuantile(AggregateFunctionSet& set,
                             const LogicalType& type) {
  //    Two versions: type, scalar/list
  auto fun = GetReservoirQuantileAggregate(type.InternalType());
  fun.GetSignature().AddParameter("sample_size", LogicalType::INTEGER,
                                  Value::INTEGER(DEFAULT_SAMPLE_SIZE));
  set.AddFunction(fun);

  // List variant
  fun = GetReservoirQuantileListAggregate(type);
  fun.GetSignature().AddParameter("sample_size", LogicalType::INTEGER,
                                  Value::INTEGER(DEFAULT_SAMPLE_SIZE));
  set.AddFunction(fun);
}

void GetReservoirQuantileDecimalFunction(AggregateFunctionSet& set,
                                         std::span<const LogicalType> arguments,
                                         const LogicalType& return_value) {
  auto fun =
    AggregateFunction::UnaryAggregate<ReservoirQuantileState<int64_t>, int64_t,
                                      int64_t,
                                      ReservoirQuantileScalarOperation>(
      arguments[0], return_value);
  fun.SetBindCallback(BindReservoirQuantileDecimal);
  fun.SetSerializeCallback(ReservoirQuantileBindData::Serialize);
  fun.SetDeserializeCallback(DeserializeReservoirQuantileDecimal);

  fun.GetSignature().GetParameter(0).SetName("x");
  if (arguments[1].id() == LogicalTypeId::LIST) {
    fun.GetSignature().AddParameter("quantile", arguments[1]);
  } else {
    fun.GetSignature().AddParameter("quantile", arguments[1],
                                    Value::DOUBLE(DEFAULT_QUANTILE));
  }
  fun.GetSignature().AddParameter("sample_size", LogicalType::INTEGER,
                                  Value::INTEGER(DEFAULT_SAMPLE_SIZE));
  set.AddFunction(fun);
}

}  // namespace

AggregateFunctionSet ReservoirQuantileFun::GetFunctions() {
  AggregateFunctionSet reservoir_quantile;

  // DECIMAL
  GetReservoirQuantileDecimalFunction(
    reservoir_quantile, {LogicalTypeId::DECIMAL, LogicalType::DOUBLE},
    LogicalTypeId::DECIMAL);
  GetReservoirQuantileDecimalFunction(
    reservoir_quantile,
    {LogicalTypeId::DECIMAL, LogicalType::LIST(LogicalType::DOUBLE)},
    LogicalType::LIST(LogicalTypeId::DECIMAL));

  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::TINYINT);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::SMALLINT);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::INTEGER);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::BIGINT);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::HUGEINT);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::FLOAT);
  DefineReservoirQuantile(reservoir_quantile, LogicalTypeId::DOUBLE);
  return reservoir_quantile;
}

}  // namespace duckdb
