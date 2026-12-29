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

#include <algorithm>
#include <cmath>
#include <concepts>

#include "iresearch/types/cast/rules.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate/histogram_helpers.hpp"
#include "server/function/aggregate/nested/functions.hpp"
#include "server/function/aggregate/sql_value_map.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

template<typename T>
struct HistogramBinState {
  using TYPE = T;

  std::vector<T>* bin_boundaries;
  std::vector<idx_t>* counts;

  void Destroy() {
    if (bin_boundaries) {
      delete bin_boundaries;
      bin_boundaries = nullptr;
    }
    if (counts) {
      delete counts;
      counts = nullptr;
    }
  }

  bool IsSet() { return bin_boundaries; }

  template<typename OP>
  void InitializeBins(Vector& bin_vector, idx_t pos,
                      AggregateInputData& aggr_input) {
    bin_boundaries = new std::vector<T>();
    counts = new std::vector<idx_t>();
    auto bin_counts = bin_vector.Values<list_entry_t>();
    auto bin_entry = bin_counts[pos];
    if (!bin_entry.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Histogram bin list cannot be NULL"));
    }
    auto bin_list = bin_entry.GetValue();

    auto& bin_child = ListVector::GetChildMutable(bin_vector);
    UnifiedVectorFormat bin_child_data;
    auto extra_state = OP::CreateExtraState();
    OP::PrepareData(bin_child, extra_state, bin_child_data);

    bin_boundaries->reserve(bin_list.length);
    for (idx_t i = 0; i < bin_list.length; i++) {
      auto bin_child_idx = bin_child_data.sel->get_index(bin_list.offset + i);
      if (!bin_child_data.validity.RowIsValid(bin_child_idx)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("Histogram bin entry cannot be NULL"));
      }
      bin_boundaries->push_back(OP::template ExtractValue<T>(
        bin_child_data, bin_list.offset + i, aggr_input));
    }
    // sort the bin boundaries
    absl::c_sort(*bin_boundaries, SQLValueLessThan<T>());
    // ensure there are no duplicate bin boundaries
    for (idx_t i = 1; i < bin_boundaries->size(); i++) {
      if (Equals::Operation((*bin_boundaries)[i - 1], (*bin_boundaries)[i])) {
        bin_boundaries->erase(bin_boundaries->begin() + i);
        i--;
      }
    }

    counts->resize(bin_boundaries->size() + 1);
  }
};

struct HistogramBinFunction {
  template<typename STATE>
  static void Destroy(STATE& state, AggregateInputData& aggr_input_data) {
    state.Destroy();
  }

  static bool IgnoreNull() { return true; }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.bin_boundaries) {
      // nothing to combine
      return;
    }
    if (!target.bin_boundaries) {
      // target does not have bin boundaries - copy everything over
      target.bin_boundaries = new std::vector<typename STATE::TYPE>();
      target.counts = new std::vector<idx_t>();
      *target.bin_boundaries = *source.bin_boundaries;
      *target.counts = *source.counts;
    } else {
      // both source and target have bin boundaries
      if (!absl::c_equal(*target.bin_boundaries, *source.bin_boundaries,
                         SQLValueEquality<typename STATE::TYPE>())) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Histogram - cannot combine histograms with different bin "
                  "boundaries. Bin boundaries must be the same for all "
                  "histograms within the same group"));
      }
      if (target.counts->size() != source.counts->size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Histogram combine - bin boundaries are the "
                                "same but counts are different"));
      }
      D_ASSERT(target.counts->size() == source.counts->size());
      for (idx_t bin_idx = 0; bin_idx < target.counts->size(); bin_idx++) {
        (*target.counts)[bin_idx] += (*source.counts)[bin_idx];
      }
    }
  }
};

template<typename T>
auto FirstNotBelow(const T& value, const std::vector<T>& bin_boundaries) {
  if constexpr (std::floating_point<T>) {
    if (!std::isnan(value)) [[likely]] {
      return absl::c_lower_bound(bin_boundaries, value);
    }
  }
  return absl::c_lower_bound(bin_boundaries, value, SQLValueLessThan<T>());
}

struct HistogramRange {
  static constexpr bool EXACT = false;

  template<typename T>
  static idx_t GetBin(T value, const std::vector<T>& bin_boundaries) {
    return UnsafeNumericCast<idx_t>(FirstNotBelow(value, bin_boundaries) -
                                    bin_boundaries.begin());
  }
};

struct HistogramExact {
  static constexpr bool EXACT = true;

  template<typename T>
  static idx_t GetBin(T value, const std::vector<T>& bin_boundaries) {
    auto entry = FirstNotBelow(value, bin_boundaries);
    if (entry == bin_boundaries.end() ||
        !SQLValueEquality<T>()(*entry, value)) {
      // entry not found - return last bucket
      return bin_boundaries.size();
    }
    return UnsafeNumericCast<idx_t>(entry - bin_boundaries.begin());
  }
};

template<typename OP, typename T, typename HIST>
void HistogramBinUpdateFunction(Vector inputs[], AggregateInputData& aggr_input,
                                idx_t input_count, Vector& state_vector,
                                idx_t count) {
  auto& input = inputs[0];
  auto& bin_vector = inputs[1];

  auto extra_state = OP::CreateExtraState();
  UnifiedVectorFormat input_data;
  OP::PrepareData(input, extra_state, input_data);

  auto states = state_vector.Values<HistogramBinState<T>*>();
  auto data = UnifiedVectorFormat::GetData<T>(input_data);
  for (idx_t i = 0; i < count; i++) {
    auto idx = input_data.sel->get_index(i);
    if (!input_data.validity.RowIsValid(idx)) {
      continue;
    }
    auto& state = *states[i].GetValue();
    if (!state.IsSet()) {
      state.template InitializeBins<OP>(bin_vector, i, aggr_input);
    }
    auto bin_entry = HIST::template GetBin<T>(data[idx], *state.bin_boundaries);
    ++(*state.counts)[bin_entry];
  }
}

bool SupportsOtherBucket(const LogicalType& type) {
  if (type.Base().IsNamed()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::LIST:
      return true;
    default:
      return false;
  }
}
Value OtherBucketValue(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
      return Value::MaximumValue(type);
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return Value::Infinity(type);
    case LogicalTypeId::VARCHAR:
      return Value("");
    case LogicalTypeId::BLOB:
      return Value::BLOB("");
    case LogicalTypeId::STRUCT: {
      // for structs we can set all child members to NULL
      auto& child_types = StructType::GetChildTypes(type);
      child_list_t<Value> child_list;
      for (auto& child_type : child_types) {
        child_list.push_back(
          std::make_pair(child_type.first, Value(child_type.second)));
      }
      return Value::STRUCT(std::move(child_list));
    }
    case LogicalTypeId::LIST:
      return Value::LIST(ListType::GetChildType(type), std::vector<Value>());
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported type for other bucket"));
  }
}

void IsHistogramOtherBinFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  auto& input_type = args.data[0].GetType();
  if (!SupportsOtherBucket(input_type)) {
    result.Reference(Value::BOOLEAN(false), count_t(args.size()));
    return;
  }
  auto v = OtherBucketValue(input_type);
  Vector ref(v, count_t(args.size()));
  VectorOperations::NotDistinctFrom(args.data[0], ref, result);

  // Set NULL if input is NULL.
  UnifiedVectorFormat input_data;
  args.data[0].ToUnifiedFormat(input_data);
  if (!input_data.validity.CannotHaveNull()) {
    auto& result_validity = FlatVector::ValidityMutable(result);
    for (idx_t idx = 0; idx < args.size(); ++idx) {
      auto input_idx = input_data.sel->get_index(idx);
      if (!input_data.validity.RowIsValid(input_idx)) {
        result_validity.SetInvalid(idx);
      }
    }
  }
}

template<typename OP, typename T>
void HistogramBinFinalizeFunction(Vector& state_vector,
                                  AggregateFinalizeInputData&, Vector& result,
                                  idx_t count, idx_t offset) {
  auto states = state_vector.Values<HistogramBinState<T>*>();

  auto& mask = FlatVector::ValidityMutable(result);
  auto old_len = ListVector::GetListSize(result);
  idx_t new_entries = 0;
  bool supports_other_bucket =
    SupportsOtherBucket(MapType::KeyType(result.GetType()));
  // figure out how much space we need
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[i].GetValue();
    if (!state.bin_boundaries) {
      continue;
    }
    new_entries += state.bin_boundaries->size();
    if (state.counts->back() > 0 && supports_other_bucket) {
      // overflow bucket has entries
      new_entries++;
    }
  }
  // reserve space in the list vector
  ListVector::Reserve(result, old_len + new_entries);
  auto& keys = MapVector::GetKeys(result);
  auto& values = MapVector::GetValues(result);
  auto list_entries = FlatVector::GetDataMutable<list_entry_t>(result);
  auto count_entries = FlatVector::GetDataMutable<uint64_t>(values);

  idx_t current_offset = old_len;
  for (idx_t i = 0; i < count; i++) {
    const auto rid = i + offset;
    auto& state = *states[i].GetValue();
    if (!state.bin_boundaries) {
      mask.SetInvalid(rid);
      continue;
    }

    auto& list_entry = list_entries[rid];
    list_entry.offset = current_offset;
    for (idx_t bin_idx = 0; bin_idx < state.bin_boundaries->size(); bin_idx++) {
      OP::template HistogramFinalize<T>((*state.bin_boundaries)[bin_idx], keys,
                                        current_offset);
      count_entries[current_offset] = (*state.counts)[bin_idx];
      current_offset++;
    }
    if (state.counts->back() > 0 && supports_other_bucket) {
      // add overflow bucket ("others")
      // set bin boundary to NULL for overflow bucket
      keys.SetValue(current_offset, OtherBucketValue(keys.GetType()));
      count_entries[current_offset] = state.counts->back();
      current_offset++;
    }
    list_entry.length = current_offset - list_entry.offset;
  }
  D_ASSERT(current_offset == old_len + new_entries);
  ListVector::SetListSize(result, current_offset);
  result.Verify();
}

template<typename OP, typename T, typename HIST>
AggregateFunction GetHistogramBinFunction(const LogicalType& type) {
  using STATE_TYPE = HistogramBinState<T>;

  const char* function_name = HIST::EXACT ? "histogram_exact" : "histogram";

  auto struct_type = LogicalType::MAP(type, LogicalType::UBIGINT);
  AggregateFunction function(
    function_name, {}, struct_type, AggregateFunction::StateSize<STATE_TYPE>,
    AggregateFunction::StateInitialize<STATE_TYPE, HistogramBinFunction>,
    HistogramBinUpdateFunction<OP, T, HIST>,
    AggregateFunction::StateCombine<STATE_TYPE, HistogramBinFunction>,
    HistogramBinFinalizeFunction<OP, T>, nullptr, nullptr,
    AggregateFunction::StateDestroy<STATE_TYPE, HistogramBinFunction>);
  function.GetSignature()
    .AddParameter("arg", type)
    .AddParameter("bins", LogicalType::LIST(type));
  function.SetFallible();
  return function;
}

template<typename HIST>
AggregateFunction GetHistogramBinFunction(const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
      return GetHistogramBinFunction<HistogramFunctor, bool, HIST>(type);
    case PhysicalType::UINT8:
      return GetHistogramBinFunction<HistogramFunctor, uint8_t, HIST>(type);
    case PhysicalType::UINT16:
      return GetHistogramBinFunction<HistogramFunctor, uint16_t, HIST>(type);
    case PhysicalType::UINT32:
      return GetHistogramBinFunction<HistogramFunctor, uint32_t, HIST>(type);
    case PhysicalType::UINT64:
      return GetHistogramBinFunction<HistogramFunctor, uint64_t, HIST>(type);
    case PhysicalType::INT8:
      return GetHistogramBinFunction<HistogramFunctor, int8_t, HIST>(type);
    case PhysicalType::INT16:
      return GetHistogramBinFunction<HistogramFunctor, int16_t, HIST>(type);
    case PhysicalType::INT32:
      return GetHistogramBinFunction<HistogramFunctor, int32_t, HIST>(type);
    case PhysicalType::INT64:
      return GetHistogramBinFunction<HistogramFunctor, int64_t, HIST>(type);
    case PhysicalType::FLOAT:
      return GetHistogramBinFunction<HistogramFunctor, float, HIST>(type);
    case PhysicalType::DOUBLE:
      return GetHistogramBinFunction<HistogramFunctor, double, HIST>(type);
    case PhysicalType::VARCHAR:
      return GetHistogramBinFunction<HistogramStringFunctor, string_t, HIST>(
        type);
    default:
      return GetHistogramBinFunction<HistogramGenericFunctor, string_t, HIST>(
        type);
  }
}

LogicalType CommonBinType(ClientContext& context, const LogicalType& value,
                          const LogicalType& bins) {
  if (bins.id() != LogicalTypeId::LIST && bins.id() != LogicalTypeId::ARRAY) {
    return value;
  }
  const auto& bin = ListOrArrayChildType(bins);
  LogicalType common;
  const bool holds_both =
    bin.id() != LogicalTypeId::VARCHAR &&
    LogicalType::TryGetMaxLogicalType(context, value, bin, common) &&
    CastRules::ImplicitCast(value, common) >= 0;
  return holds_both ? common : value;
}

template<typename HIST>
std::unique_ptr<FunctionData> HistogramBinBindFunction(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
  }

  function.ReplaceImplementation(GetHistogramBinFunction<HIST>(
    CommonBinType(input.GetClientContext(), arguments[0]->GetReturnType(),
                  arguments[1]->GetReturnType())));
  return nullptr;
}

}  // namespace

AggregateFunction HistogramFun::BinnedHistogramFunction() {
  AggregateFunction function("histogram", {}, LogicalTypeId::MAP, nullptr,
                             nullptr, nullptr, nullptr, nullptr, nullptr,
                             HistogramBinBindFunction<HistogramRange>, nullptr);
  function.GetSignature()
    .AddParameter("arg", LogicalType::ANY)
    .AddParameter("bins", LogicalType::LIST(LogicalType::ANY));
  return function;
}

AggregateFunction HistogramExactFun::GetFunction() {
  AggregateFunction function("histogram_exact", {}, LogicalTypeId::MAP, nullptr,
                             nullptr, nullptr, nullptr, nullptr, nullptr,
                             HistogramBinBindFunction<HistogramExact>, nullptr);
  function.GetSignature()
    .AddParameter("arg", LogicalType::ANY)
    .AddParameter("bins", LogicalType::LIST(LogicalType::ANY));
  return function;
}

ScalarFunction IsHistogramOtherBinFun::GetFunction() {
  ScalarFunction fun("is_histogram_other_bin", {}, LogicalType::BOOLEAN,
                     IsHistogramOtherBinFunction);
  fun.GetSignature().AddParameter("val", LogicalType::ANY);
  return fun;
}

}  // namespace duckdb
