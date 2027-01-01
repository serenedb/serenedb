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
#include <optional>
#include <type_traits>

#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate/nested/functions.hpp"
#include "server/function/aggregate/sql_value_map.hpp"
#include "server/function/aggregate/value_access.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

template<typename T>
struct HistogramBinState {
  using TYPE = T;

  irs::TrackedVector<T>* bin_boundaries;
  irs::TrackedVector<idx_t>* counts;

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

  template<typename VALUE>
  void InitializeBins(Vector& bin_vector, idx_t pos,
                      AggregateInputData& aggr_input) {
    const auto& allocator = aggr_input.allocator.GetAllocator();
    bin_boundaries = new irs::TrackedVector<T>(allocator);
    counts = new irs::TrackedVector<idx_t>(allocator);
    auto bin_counts = bin_vector.Values<list_entry_t>();
    auto bin_entry = bin_counts[pos];
    if (!bin_entry.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Histogram bin list cannot be NULL"));
    }
    auto bin_list = bin_entry.GetValue();

    auto& bin_child = ListVector::GetChildMutable(bin_vector);
    UnifiedVectorFormat bin_child_data;
    auto extra_state = VALUE::CreateExtraState();
    VALUE::PrepareData(bin_child, extra_state, bin_child_data);

    bin_boundaries->reserve(bin_list.length);
    for (idx_t i = 0; i < bin_list.length; i++) {
      auto bin_child_idx = bin_child_data.sel->get_index(bin_list.offset + i);
      if (!bin_child_data.validity.RowIsValid(bin_child_idx)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("Histogram bin entry cannot be NULL"));
      }
      const auto boundary = VALUE::Create(bin_child_data, bin_child_idx);
      if constexpr (std::is_same_v<T, string_t>) {
        bin_boundaries->push_back(aggr_input.allocator.CopyString(boundary));
      } else {
        bin_boundaries->push_back(boundary);
      }
    }
    // sort the bin boundaries
    absl::c_sort(*bin_boundaries, SQLValueLessThan<T>());
    // ensure there are no duplicate bin boundaries
    const auto duplicates =
      std::ranges::unique(*bin_boundaries, SQLValueEquality<T>());
    bin_boundaries->erase(duplicates.begin(), duplicates.end());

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
      const auto& allocator = input_data.allocator.GetAllocator();
      target.bin_boundaries = new irs::TrackedVector<typename STATE::TYPE>(
        *source.bin_boundaries, allocator);
      target.counts = new irs::TrackedVector<idx_t>(*source.counts, allocator);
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
auto FirstNotBelow(const T& value,
                   const irs::TrackedVector<T>& bin_boundaries) {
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
  static idx_t GetBin(T value, const irs::TrackedVector<T>& bin_boundaries) {
    return UnsafeNumericCast<idx_t>(FirstNotBelow(value, bin_boundaries) -
                                    bin_boundaries.begin());
  }
};

struct HistogramExact {
  static constexpr bool EXACT = true;

  template<typename T>
  static idx_t GetBin(T value, const irs::TrackedVector<T>& bin_boundaries) {
    auto entry = FirstNotBelow(value, bin_boundaries);
    if (entry == bin_boundaries.end() ||
        !SQLValueEquality<T>()(*entry, value)) {
      // entry not found - return last bucket
      return bin_boundaries.size();
    }
    return UnsafeNumericCast<idx_t>(entry - bin_boundaries.begin());
  }
};

template<typename VALUE, typename HIST>
void HistogramBinUpdateFunction(Vector inputs[], AggregateInputData& aggr_input,
                                idx_t input_count, Vector& state_vector,
                                idx_t count) {
  using T = VALUE::TYPE;

  auto& input = inputs[0];
  auto& bin_vector = inputs[1];

  auto extra_state = VALUE::CreateExtraState();
  UnifiedVectorFormat input_data;
  VALUE::PrepareData(input, extra_state, input_data);

  auto states = state_vector.Values<HistogramBinState<T>*>();
  auto data = UnifiedVectorFormat::GetData<T>(input_data);
  for (idx_t i = 0; i < count; i++) {
    auto idx = input_data.sel->get_index(i);
    if (!input_data.validity.RowIsValid(idx)) {
      continue;
    }
    auto& state = *states[i].GetValue();
    if (!state.IsSet()) {
      state.template InitializeBins<VALUE>(bin_vector, i, aggr_input);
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
        child_list.emplace_back(child_type.first, Value(child_type.second));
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

template<typename VALUE>
void HistogramBinFinalizeFunction(Vector& state_vector,
                                  AggregateFinalizeInputData&, Vector& result,
                                  idx_t count, idx_t offset) {
  using T = VALUE::TYPE;

  const bool supports_other_bucket =
    SupportsOtherBucket(MapType::KeyType(result.GetType()));
  const auto has_others = [&](const HistogramBinState<T>& state) {
    return state.counts->back() > 0 && supports_other_bucket;
  };
  FinalizeLists<HistogramBinState<T>>(
    state_vector, result, count, offset,
    [&](const HistogramBinState<T>& state) -> std::optional<idx_t> {
      if (!state.bin_boundaries) {
        return {};
      }
      return state.bin_boundaries->size() + has_others(state);
    },
    [&] {
      return [&has_others, &keys = MapVector::GetKeys(result),
              counts = FlatVector::GetDataMutable<uint64_t>(
                MapVector::GetValues(result))](
               const HistogramBinState<T>& state, idx_t row) {
        for (idx_t bin_idx = 0; bin_idx < state.bin_boundaries->size();
             bin_idx++) {
          VALUE::Assign(keys, row, (*state.bin_boundaries)[bin_idx]);
          counts[row] = (*state.counts)[bin_idx];
          row++;
        }
        if (has_others(state)) {
          // add overflow bucket ("others")
          // set bin boundary to NULL for overflow bucket
          keys.SetValue(row, OtherBucketValue(keys.GetType()));
          counts[row] = state.counts->back();
          row++;
        }
        return row;
      };
    });
}

template<typename VALUE, typename HIST>
AggregateFunction GetHistogramBinFunction(const LogicalType& type) {
  using STATE_TYPE = HistogramBinState<typename VALUE::TYPE>;

  const char* function_name = HIST::EXACT ? "histogram_exact" : "histogram";

  auto struct_type = LogicalType::MAP(type, LogicalType::UBIGINT);
  AggregateFunction function(
    function_name, {}, struct_type, AggregateFunction::StateSize<STATE_TYPE>,
    AggregateFunction::StateInitialize<STATE_TYPE, HistogramBinFunction>,
    HistogramBinUpdateFunction<VALUE, HIST>,
    AggregateFunction::StateCombine<STATE_TYPE, HistogramBinFunction>,
    HistogramBinFinalizeFunction<VALUE>, nullptr, nullptr,
    AggregateFunction::StateDestroy<STATE_TYPE, HistogramBinFunction>);
  function.GetSignature()
    .AddParameter("arg", type)
    .AddParameter("bins", LogicalType::LIST(type));
  function.SetFallible();
  return function;
}

template<typename HIST>
AggregateFunction GetHistogramBinFunction(const LogicalType& type) {
  return irs::ResolveOr<IntegerTypes::With<bool, float, double, string_t>>(
    type.InternalType(),
    [&]<typename T> {
      return GetHistogramBinFunction<PlainValue<T>, HIST>(type);
    },
    [&] { return GetHistogramBinFunction<SortKeyValue, HIST>(type); });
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
  input.RequireKnownTypes();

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
