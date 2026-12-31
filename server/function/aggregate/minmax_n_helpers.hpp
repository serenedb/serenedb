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

#pragma once

#include <algorithm>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

//! The min/max/arg_min/arg_max "n" aggregates require the requested n to be
//! strictly smaller than this value
static constexpr int64_t MIN_MAX_N_MAX_VALUE = 1000000;

struct NoValue {
  void Assign(ArenaAllocator&, const NoValue&) {}
};

template<typename K, typename V, typename COMPARATOR>
class BestNValues {
 public:
  void Initialize(const idx_t n_p) {
    D_ASSERT(!IsInitialized());
    n = UnsafeNumericCast<uint32_t>(n_p);
  }

  bool IsInitialized() const { return n != 0; }
  bool IsEmpty() const { return size == 0; }
  idx_t Size() const { return size; }
  idx_t Capacity() const { return n; }

  bool Rejects(const K& key) const {
    return size == n && !COMPARATOR::Operation(key, worst);
  }

  template<idx_t COUNT>
  bool RejectsAll(const K* keys) const {
    if (IsEmpty() || size != n) {
      return false;
    }
    bool has_better = false;
    for (idx_t i = 0; i < COUNT; i++) {
      has_better |= COMPARATOR::Operation(keys[i], worst);
    }
    return !has_better;
  }

  void Insert(ArenaAllocator& allocator, const K& key, const V& value = V()) {
    D_ASSERT(IsInitialized() && !Rejects(key));
    if (size != n && size == allocated) {
      Grow(allocator);
    }
    auto entry = entries[size == n ? 0 : size];
    entry.Assign(allocator, key, value);
    size = UnsafeNumericCast<uint32_t>(
      irs::ordering::TakeBest(entries, size, n, entry, Better()));
    if (size == n) {
      worst = entries[0].key.value;
    }
  }

  void Insert(ArenaAllocator& allocator, const BestNValues& other) {
    for (const auto& entry : std::span(other.entries, other.size)) {
      if (Rejects(entry.key.value)) {
        continue;
      }
      if constexpr (HAS_VALUES) {
        Insert(allocator, entry.key.value, entry.value.value);
      } else {
        Insert(allocator, entry.key.value);
      }
    }
  }

  template<typename OP>
  void VisitSorted(OP&& operation) {
    irs::ordering::UnstableSort(
      std::span(entries, size),
      [](const Entry& lhs, const Entry& rhs) { return Better()(rhs, lhs); });
    for (auto i = size; i-- > 0;) {
      if constexpr (HAS_VALUES) {
        operation(entries[i].value.value);
      } else {
        operation(entries[i].key.value);
      }
    }
  }

 private:
  static constexpr bool HAS_VALUES = !std::is_same_v<V, NoValue>;

  struct Entry {
    void Assign(ArenaAllocator& allocator, const K& new_key,
                const V& new_value) {
      key.Assign(allocator, new_key);
      value.Assign(allocator, new_value);
    }

    ArenaValue<K> key;
    [[no_unique_address]] std::conditional_t<HAS_VALUES, ArenaValue<V>, NoValue>
      value;
  };

  struct Better {
    bool operator()(const Entry& lhs, const Entry& rhs) const {
      return COMPARATOR::Operation(lhs.key.value, rhs.key.value);
    }
  };

  void Grow(ArenaAllocator& allocator) {
    const auto grown =
      HAS_VALUES ? std::min(n, std::max(2 * allocated, uint32_t{1})) : n;
    const auto old_bytes = allocated * sizeof(Entry);
    const auto bytes = grown * sizeof(Entry);
    entries = reinterpret_cast<Entry*>(
      entries ? allocator.ReallocateAligned(
                  reinterpret_cast<data_ptr_t>(entries), old_bytes, bytes)
              : allocator.AllocateAligned(bytes));
    std::uninitialized_value_construct(entries + allocated, entries + grown);
    allocated = grown;
  }

  Entry* entries = nullptr;
  K worst;
  uint32_t n = 0;
  uint32_t allocated = 0;
  uint32_t size = 0;
};

enum class ArgMinMaxNullHandling {
  IGNORE_ANY_NULL,
  HANDLE_ARG_NULL,
  HANDLE_ANY_NULL,
};

struct ArgMinMaxFunctionData : FunctionData {
  explicit ArgMinMaxFunctionData(ArgMinMaxNullHandling null_handling_p =
                                   ArgMinMaxNullHandling::IGNORE_ANY_NULL,
                                 bool nulls_last_p = true)
    : null_handling(null_handling_p), nulls_last(nulls_last_p) {}

  std::unique_ptr<FunctionData> Copy() const override {
    auto copy = std::make_unique<ArgMinMaxFunctionData>();
    copy->null_handling = null_handling;
    copy->nulls_last = nulls_last;
    return std::move(copy);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ArgMinMaxFunctionData>(other_p);
    return other.null_handling == null_handling &&
           other.nulls_last == nulls_last;
  }

  ArgMinMaxNullHandling null_handling;
  bool nulls_last;
};

//------------------------------------------------------------------------------
// Specializations for fixed size types, strings, and anything else (using
// sortkey)
//------------------------------------------------------------------------------
template<typename T>
struct MinMaxFixedValue {
  using TYPE = T;
  using EXTRA_STATE = bool;

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<T>(format)[idx];
  }

  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last) {
    FlatVector::GetDataMutable<T>(vector)[idx] = value;
  }

  // Nothing to do here
  static EXTRA_STATE CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, EXTRA_STATE&,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    input.ToUnifiedFormat(format);
  }
};

struct MinMaxStringValue {
  using TYPE = string_t;
  using EXTRA_STATE = bool;

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<string_t>(format)[idx];
  }

  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last) {
    FlatVector::GetDataMutable<string_t>(vector)[idx] =
      StringVector::CopyBlob(vector, value);
  }

  // Nothing to do here
  static EXTRA_STATE CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, EXTRA_STATE&,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    input.ToUnifiedFormat(format);
  }
};

struct MinMaxSortKey {
  using TYPE = string_t;
  using EXTRA_STATE = Vector;

  static OrderModifiers Modifiers(const bool nulls_last) {
    return OrderModifiers(
      OrderType::ASCENDING,
      nulls_last ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST);
  }

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<string_t>(format)[idx];
  }

  static EXTRA_STATE CreateExtraState() { return Vector(LogicalTypeId::BLOB); }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    CreateSortKeyHelpers::CreateSortKeyWithValidity(
      input, extra_state, Modifiers(nulls_last), input.size());
    input.Flatten();
    extra_state.ToUnifiedFormat(format);
  }
};

// Use sort key to serialize/deserialize values
struct MinMaxFallbackValue : MinMaxSortKey {
  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last) {
    CreateSortKeyHelpers::DecodeSortKey(value, vector, idx,
                                        Modifiers(nulls_last));
  }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    CreateSortKeyHelpers::CreateExactSortKey(
      input, input.size(), Modifiers(nulls_last), extra_state);
    CreateSortKeyHelpers::CopyValidity(input, input.size(), extra_state);
    input.Flatten();
    extra_state.ToUnifiedFormat(format);
  }
};

template<typename T, bool NULLS_LAST>
struct ValueOrNull {
  T value;
  bool is_valid;

  bool operator==(const ValueOrNull& other) const {
    return is_valid == other.is_valid && value == other.value;
  }

  bool operator>(const ValueOrNull& other) const {
    if (is_valid && other.is_valid) {
      return GreaterThan::Operation(value, other.value);
    }
    if (!is_valid && !other.is_valid) {
      return false;
    }

    return is_valid ^ NULLS_LAST;
  }
};

template<typename T, bool NULLS_LAST>
struct MinMaxFixedValueOrNull {
  using TYPE = ValueOrNull<T, NULLS_LAST>;
  using EXTRA_STATE = bool;

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return TYPE{UnifiedVectorFormat::GetData<T>(format)[idx],
                format.validity.RowIsValid(idx)};
  }

  static void Assign(Vector& vector, const idx_t idx, const TYPE& value,
                     const bool nulls_last) {
    FlatVector::ValidityMutable(vector).Set(idx, value.is_valid);
    FlatVector::GetDataMutable<T>(vector)[idx] = value.value;
  }

  static EXTRA_STATE CreateExtraState() { return false; }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    input.ToUnifiedFormat(format);
  }
};

struct MinMaxWidenedValue {
  using TYPE = int64_t;
  using EXTRA_STATE = Vector;

  using Types = PhysicalTypeAxis<bool, int8_t, int16_t, uint8_t, uint16_t,
                                 uint32_t, uint64_t>;

  static TYPE Create(const UnifiedVectorFormat& format, const idx_t idx) {
    return UnifiedVectorFormat::GetData<int64_t>(format)[idx];
  }

  static EXTRA_STATE CreateExtraState() { return Vector(LogicalType::BIGINT); }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    irs::Resolve<Types>(
      input.GetType().InternalType(),
      [&]<typename T> IRS_FORCE_INLINE { Widen<T>(input, extra_state); });
    extra_state.ToUnifiedFormat(format);
  }

 private:
  template<typename T>
  static void Widen(const Vector& input, Vector& result) {
    auto writer = FlatVector::Writer<int64_t>(result, input.size());
    for (auto entry : input.Values<T>()) {
      if (!entry.IsValid()) {
        writer.WriteNull();
        continue;
      }
      if constexpr (std::is_same_v<T, uint64_t>) {
        writer.WriteValue(static_cast<int64_t>(
          static_cast<uint64_t>(entry.GetValue()) ^ (uint64_t(1) << 63)));
      } else {
        writer.WriteValue(static_cast<int64_t>(entry.GetValue()));
      }
    }
  }
};

template<bool NULLS_LAST>
struct MinMaxWidenedValueOrNull : MinMaxFixedValueOrNull<int64_t, NULLS_LAST> {
  using EXTRA_STATE = MinMaxWidenedValue::EXTRA_STATE;

  static EXTRA_STATE CreateExtraState() {
    return MinMaxWidenedValue::CreateExtraState();
  }

  static void PrepareData(const Vector& input, EXTRA_STATE& extra_state,
                          UnifiedVectorFormat& format, const bool nulls_last) {
    MinMaxWidenedValue::PrepareData(input, extra_state, format, nulls_last);
  }
};

template<typename KEY>
const KEY* KeysForBlocks(const UnifiedVectorFormat& keys) {
  if constexpr (std::is_integral_v<KEY> && !std::is_same_v<KEY, bool>) {
    if (!keys.sel->IsSet()) {
      return UnifiedVectorFormat::GetData<KEY>(keys);
    }
  }
  return nullptr;
}

//------------------------------------------------------------------------------
// MinMaxN Operation (common for both ArgMinMaxN and MinMaxN)
//------------------------------------------------------------------------------
struct MinMaxNOperation {
  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input) {
    if (!source.best.IsInitialized()) {
      // source is empty, nothing to do
      return;
    }

    if (!target.best.IsInitialized()) {
      target.best.Initialize(source.best.Capacity());
    } else if (source.best.Capacity() != target.best.Capacity()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Mismatched n values in min/max/arg_min/arg_max"));
    }

    target.best.Insert(aggr_input.allocator, source.best);
  }

  template<typename STATE>
  static void Finalize(Vector& state_vector,
                       AggregateFinalizeInputData& input_data, Vector& result,
                       idx_t count, idx_t offset) {
    // We only expect bind data from arg_max, otherwise nulls last is the
    // default
    const bool nulls_last =
      input_data.bind_data
        ? downCast<ArgMinMaxFunctionData>(*input_data.bind_data).nulls_last
        : true;

    UnifiedVectorFormat state_format;
    state_vector.ToUnifiedFormat(state_format);

    const auto states = UnifiedVectorFormat::GetData<STATE*>(state_format);

    const auto old_len = ListVector::GetListSize(result);

    // Count the number of new entries
    idx_t new_entries = 0;
    for (idx_t i = 0; i < count; i++) {
      const auto state_idx = state_format.sel->get_index(i);
      auto& state = *states[state_idx];
      new_entries += state.best.Size();
    }

    // Resize the list vector to fit the new entries
    ListVector::Reserve(result, old_len + new_entries);

    auto result_data = FlatVector::Writer<list_entry_t>(result, count, offset);
    auto& child_data = ListVector::GetChildMutable(result);

    idx_t current_offset = old_len;
    for (idx_t i = 0; i < count; i++) {
      const auto state_idx = state_format.sel->get_index(i);
      auto& state = *states[state_idx];

      if (state.best.IsEmpty()) {
        result_data.WriteNull();
        continue;
      }

      // Add the entries to the list vector
      list_entry_t list_entry;
      list_entry.offset = current_offset;
      list_entry.length = state.best.Size();
      result_data.WriteValue(list_entry);

      state.best.VisitSorted([&](const auto& value) {
        STATE::VAL_TYPE::Assign(child_data, current_offset++, value,
                                nulls_last);
      });
    }

    D_ASSERT(current_offset == old_len + new_entries);
    ListVector::SetListSize(result, current_offset);
    result.Verify();
  }

  static bool IgnoreNull() { return true; }

  template<typename STATE>
  IRS_NO_INLINE static void InitializeState(STATE& state,
                                            const UnifiedVectorFormat& n_format,
                                            const idx_t row,
                                            const char* function_name) {
    const auto n_idx = n_format.sel->get_index(row);
    if (!n_format.validity.RowIsValid(n_idx)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Invalid input for ", function_name,
                              ": n value cannot be NULL"));
    }
    const auto n = UnifiedVectorFormat::GetData<int64_t>(n_format)[n_idx];
    if (n <= 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid input for ", function_name, ": n value must be > 0"));
    }
    if (n >= MIN_MAX_N_MAX_VALUE) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid input for ", function_name,
                              ": n value must be < ", MIN_MAX_N_MAX_VALUE));
    }
    state.best.Initialize(UnsafeNumericCast<idx_t>(n));
  }

  template<typename STATE, typename ROWS>
  static void Update(Vector inputs[], AggregateInputData& aggr_input, idx_t,
                     Vector& state_vector, idx_t count) {
    ROWS rows(inputs, aggr_input);
    UnifiedVectorFormat state_format;
    state_vector.ToUnifiedFormat(state_format);
    const auto states = UnifiedVectorFormat::GetData<STATE*>(state_format);
    for (idx_t i = 0; i < count; i++) {
      rows.Insert(*states[state_format.sel->get_index(i)], i);
    }
  }

  template<typename STATE, typename ROWS>
  static void ClusterUpdate(Vector inputs[], AggregateInputData& aggr_input,
                            idx_t, const ClusteredAggr& clustered, idx_t) {
    static constexpr idx_t BLOCK = 16;
    ROWS rows(inputs, aggr_input);
    const auto* const keys = KeysForBlocks<typename ROWS::KEY>(rows.keys);
    clustered.VisitRuns([&](data_ptr_t state_ptr, const auto& run) {
      auto& state = *reinterpret_cast<STATE*>(state_ptr);
      idx_t i = 0;
      if constexpr (std::remove_cvref_t<decltype(run)>::CONSECUTIVE) {
        bool had_better = false;
        for (; keys && i + BLOCK <= run.count; i += BLOCK) {
          if (!had_better &&
              state.best.template RejectsAll<BLOCK>(keys + run[i])) {
            continue;
          }
          had_better = !had_better;
          for (idx_t row = run[i]; row < run[i] + BLOCK; row++) {
            rows.Insert(state, row);
          }
        }
      }
      for (; i < run.count; i++) {
        rows.Insert(state, run[i]);
      }
    });
  }

  template<typename STATE, typename ROWS, typename FUNCTION>
  static void SetCallbacks(FUNCTION& function) {
    function.SetStateSizeCallback(AggregateFunction::StateSize<STATE>);
    function.SetStateInitCallback(
      AggregateFunction::StateInitialize<STATE, MinMaxNOperation>);
    function.SetStateUpdateCallback(Update<STATE, ROWS>);
    function.SetStateClusterUpdateCallback(ClusterUpdate<STATE, ROWS>);
    function.SetStateCombineCallback(
      AggregateFunction::StateCombine<STATE, MinMaxNOperation>);
    function.SetStateFinalizeCallback(Finalize<STATE>);
    function.SetSortsToFinalize(true);
  }
};

}  // namespace duckdb
