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
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <optional>
#include <span>
#include <type_traits>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "server/function/aggregate/histogram_helpers.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

constexpr int64_t MAX_APPROX_K = 1000000;

struct ApproxTopKString {
  using absl_container_hash = irs::containers::KeptHash;

  bool operator==(const ApproxTopKString& other) const {
    return hash == other.hash && str == other.str;
  }

  string_t str;
  hash_t hash;
};

// approx top k algorithm based on "A parallel space saving algorithm for
// frequent items and the Hurwitz zeta distribution" arxiv link -
// https://arxiv.org/pdf/1401.0702 together with the filter extension (Filtered
// Space-Saving) from "Estimating Top-k Destinations in Data Streams"
struct ApproxTopKValue {
  //! The counter
  idx_t count = 0;
  //! Index in the values array
  idx_t index = 0;
  ArenaValue<string_t> key;
  hash_t hash = 0;
  ArenaValue<string_t>* value = nullptr;

  ApproxTopKString Key() const { return {key.value, hash}; }
  string_t Value() const {
    return value ? value->value : string_t(UINT32_C(0));
  }

  void Assign(const ApproxTopKString& new_key, const string_t& new_value,
              ArenaAllocator& allocator) {
    key.Assign(allocator, new_key.str);
    hash = new_key.hash;
    if (!value && new_value.GetSize() != 0) {
      value = allocator.Make<ArenaValue<string_t>>();
    }
    if (value) {
      value->Assign(allocator, new_value);
    }
  }
};

struct InternalApproxTopKState {
  // the top-k data structure has two components
  // a list of k values sorted on "count" (i.e. values[0] has the lowest count)
  // a lookup map: string_t -> idx in "values" array
  std::unique_ptr<ApproxTopKValue[]> stored_values;
  std::vector<std::reference_wrapper<ApproxTopKValue>> values;
  irs::containers::FlatHashMap<ApproxTopKString,
                               std::reference_wrapper<ApproxTopKValue>>
    lookup_map;
  std::vector<idx_t> filter;
  idx_t k = 0;
  idx_t capacity = 0;
  idx_t filter_mask;

  template<typename Self>
  auto& FilterSlot(this Self& self, hash_t hash) {
    return self.filter[hash & self.filter_mask];
  }

  void Initialize(idx_t kval) {
    static constexpr idx_t MONITORED_VALUES_RATIO = 3;
    static constexpr idx_t FILTER_RATIO = 8;

    D_ASSERT(values.empty());
    D_ASSERT(lookup_map.empty());
    k = kval;
    if (k > MAX_APPROX_K) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Requested 'k' (", kval, ") is bigger than accepted max (",
                MAX_APPROX_K, ")"));
    }
    capacity = kval * MONITORED_VALUES_RATIO;
    stored_values = std::make_unique_for_overwrite<ApproxTopKValue[]>(capacity);
    values.reserve(capacity);

    // we scale the filter based on the amount of values we are monitoring
    idx_t filter_size = std::bit_ceil(capacity * FILTER_RATIO);
    filter_mask = filter_size - 1;
    filter.resize(filter_size);
  }

  void InsertOrReplaceEntry(const ApproxTopKString& key,
                            const string_t& new_value,
                            AggregateInputData& aggr_input,
                            idx_t increment = 1) {
    if (values.size() < capacity) {
      D_ASSERT(increment > 0);
      // we can always add this entry
      auto& val = stored_values[values.size()];
      val.index = values.size();
      values.emplace_back(val);
    }
    auto& value = values.back().get();
    if (value.count > 0) {
      // the capacity is reached - replace the entry with the lowest count
      // erase it from the map
      // and set the filter for the minimum value back to the current minimum
      // value
      FilterSlot(value.hash) = value.count;
      lookup_map.erase(value.Key());
    }
    value.Assign(key, new_value, aggr_input.allocator);
    lookup_map.emplace(value.Key(), value);
    IncrementCount(value, increment);
  }

  bool IsFull() const { return values.size() == capacity; }

  bool HasSparseFilter() const {
    constexpr idx_t kSlotsPerValue = 4;
    const auto used =
      absl::c_count_if(filter, [](const idx_t count) { return count != 0; });
    return static_cast<idx_t>(used) * kSlotsPerValue <= filter.size();
  }

  bool CountInFilter(const ApproxTopKString& key) {
    if (!IsFull()) {
      return false;
    }
    // instead of monitoring the value immediately, we add to its slot in the
    // filter ONLY when the slot reaches the current min count, we start
    // monitoring the value this speeds up the algorithm as switching monitor
    // values means we need to erase/insert in the hash table
    auto& filter_value = FilterSlot(key.hash);
    if (filter_value + 1 < values.back().get().count) {
      filter_value++;
      return true;
    }
    return false;
  }

  void IncrementCount(ApproxTopKValue& value, idx_t increment = 1) {
    value.count += increment;
    // maintain sortedness of "values"
    // swap while we have a higher count than the next entry
    while (value.index > 0 && values[value.index].get().count >
                                values[value.index - 1].get().count) {
      // swap the elements around
      auto& left = values[value.index];
      auto& right = values[value.index - 1];
      std::swap(left.get().index, right.get().index);
      std::swap(left, right);
    }
  }

  void Verify() const {
#ifdef DEBUG
    if (values.empty()) {
      D_ASSERT(lookup_map.empty());
      return;
    }
    D_ASSERT(values.size() <= capacity);
    for (idx_t k = 0; k < values.size(); k++) {
      auto& val = values[k].get();
      D_ASSERT(val.count > 0);
      // verify map exists
      auto entry = lookup_map.find(val.Key());
      D_ASSERT(entry != lookup_map.end());
      // verify the index is correct
      D_ASSERT(val.index == k);
      if (k > 0) {
        // sortedness
        D_ASSERT(val.count <= values[k - 1].get().count);
      }
    }
    D_ASSERT(lookup_map.size() == values.size());
#endif
  }
};

struct ApproxTopKState {
  InternalApproxTopKState* state;

  InternalApproxTopKState& GetState() {
    if (!state) {
      state = new InternalApproxTopKState();
    }
    return *state;
  }

  const InternalApproxTopKState& GetState() const {
    if (!state) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("No state available"));
    }
    return *state;
  }
};

struct ApproxTopKOperation {
  static void Operation(ApproxTopKState& aggr_state,
                        const ApproxTopKString& key, const string_t& value,
                        AggregateInputData& aggr_input,
                        const Vector& top_k_vector, idx_t offset) {
    auto& state = aggr_state.GetState();
    if (state.values.empty()) {
      static constexpr int64_t MAX_APPROX_K = 1000000;
      // not initialized yet - initialize the K value and set all counters to 0
      auto top_k_format = top_k_vector.Values<int64_t>();
      auto top_k_entry = top_k_format[offset];
      if (!top_k_entry.IsValid()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG("Invalid input for approx_top_k: k value cannot be NULL"));
      }
      auto kval = top_k_entry.GetValue();
      if (kval <= 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid input for approx_top_k: k value must be > 0"));
      }
      if (kval >= MAX_APPROX_K) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid input for approx_top_k: k value must be < ",
                  MAX_APPROX_K));
      }
      state.Initialize(UnsafeNumericCast<idx_t>(kval));
    }
    auto entry = state.lookup_map.find(key);
    if (entry != state.lookup_map.end()) {
      // the input is monitored - increment the count
      state.IncrementCount(entry->second.get());
    } else if (!state.CountInFilter(key)) {
      // the input is not monitored - replace the first entry with the current
      // entry and increment
      state.InsertOrReplaceEntry(key, value, aggr_input);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input) {
    RepeatedCombine<STATE, OP>(source, target, aggr_input, 1);
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& aggr_source, STATE& aggr_target,
                              AggregateInputData& aggr_input, idx_t copies) {
    if (!aggr_source.state) {
      // source state is empty
      return;
    }
    auto& source = aggr_source.GetState();
    auto& target = aggr_target.GetState();
    if (source.values.empty()) {
      // source is empty
      return;
    }
    source.Verify();
    if (target.values.empty()) {
      target.Initialize(source.k);
    } else if (source.k != target.k) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "Approx Top K - cannot combine approx_top_K with different k values. "
          "K values must be the same for all entries within the same group"));
    }
    D_ASSERT(source.filter.size() == target.filter.size());
    const bool one_is_exact = !source.IsFull() || !target.IsFull();
    const bool source_filter_counts = one_is_exact || source.HasSparseFilter();
    const bool target_filter_counts = one_is_exact || target.HasSparseFilter();
    const auto in_copies = [copies](idx_t count) {
      return RepeatedStateValue::Multiply(count, copies);
    };
    absl::InlinedVector<idx_t, 32> untracked_counts;
    untracked_counts.reserve(source.values.size());
    for (auto& source_entry : source.values) {
      auto& val = source_entry.get();
      idx_t merged_count = 0;
      if (!target.lookup_map.contains(val.Key())) {
        merged_count = in_copies(val.count);
        if (target_filter_counts) {
          RepeatedStateValue::Add(merged_count, target.FilterSlot(val.hash));
        }
      }
      untracked_counts.push_back(merged_count);
    }
    // for all entries in target
    // check if they are tracked in source
    //     if they do - add the tracked count
    //     if they do not - add what the filter of source has counted, unless
    //     too many values share its slots
    for (idx_t target_idx = 0; target_idx < target.values.size();
         target_idx++) {
      auto& val = target.values[target_idx].get();
      auto source_entry = source.lookup_map.find(val.Key());
      idx_t increment = 0;
      if (source_entry != source.lookup_map.end()) {
        increment = in_copies(source_entry->second.get().count);
      } else if (source_filter_counts) {
        increment = in_copies(source.FilterSlot(val.hash));
      }
      if (increment == 0) {
        continue;
      }
      target.IncrementCount(val, increment);
      if (val.count < increment) {
        ThrowCombineOverflow();
      }
    }
    // copy over the filter before evicting, so that an evicted value sets its
    // slot to its merged count
    const auto add_filter = [&](const auto times) {
      const auto* const from = source.filter.data();
      auto* const to = target.filter.data();
      const auto slots = source.filter.size();
      const idx_t most = std::numeric_limits<idx_t>::max() / times;
      bool fits = true;
      for (idx_t slot = 0; slot < slots; slot++) {
        const idx_t count = from[slot] * times;
        to[slot] += count;
        fits &= (from[slot] <= most) & (to[slot] >= count);
      }
      return fits;
    };
    if (!(copies == 1 ? add_filter(std::integral_constant<idx_t, 1>{})
                      : add_filter(copies))) {
      ThrowCombineOverflow();
    }
    // now for each entry in source, if it is not tracked by the target
    for (idx_t source_idx = 0; source_idx < source.values.size();
         source_idx++) {
      const auto merged_count = untracked_counts[source_idx];
      if (merged_count == 0) {
        // already tracked - no need to add anything
        continue;
      }
      auto& source_val = source.values[source_idx].get();
      idx_t current_min = 0;
      if (target.IsFull()) {
        // target already has capacity values
        // check if we should insert this entry
        current_min = target.values.back().get().count;
        if (merged_count <= current_min) {
          // if we do not we can skip this entry
          RepeatedStateValue::Add(target.FilterSlot(source_val.hash),
                                  in_copies(source_val.count));
          continue;
        }
      }
      target.InsertOrReplaceEntry(source_val.Key(), source_val.Value(),
                                  aggr_input, merged_count - current_min);
    }
    target.Verify();
  }

  template<typename STATE>
  static void Destroy(STATE& state, AggregateInputData& aggr_input_data) {
    delete state.state;
  }

  static bool IgnoreNull() { return true; }
};

template<typename OP, bool HAS_KEY>
struct ApproxTopKInput {
  ApproxTopKInput(const Vector& value_vector, const Vector& key_vector,
                  idx_t count)
    : hash_state(LogicalType::HASH, std::max<idx_t>(count, 1)) {
    OP::PrepareData(value_vector, value_state, values);
    if constexpr (HAS_KEY) {
      auto& sort_keys = key_state.emplace(
        LogicalType::BLOB, std::max<idx_t>(key_vector.size(), 1));
      CreateSortKeyHelpers::CreateSortKey(key_vector, OrderModifiers(),
                                          sort_keys);
      sort_keys.ToUnifiedFormat(keys);
    }
    VectorOperations::Hash(HashedVector(value_vector), hash_state, count);
    hash_state.ToUnifiedFormat(hashes);
  }

  bool IsValid(idx_t row) const {
    return values.validity.RowIsValid(values.sel->get_index(row));
  }
  ApproxTopKString Key(idx_t row) const {
    return {At<string_t>(HAS_KEY ? keys : values, row),
            At<hash_t>(hashes, row)};
  }
  string_t Value(idx_t row) const {
    return HAS_KEY ? At<string_t>(values, row) : string_t(UINT32_C(0));
  }

 private:
  const Vector& HashedVector(const Vector& value_vector) const {
    if constexpr (HAS_KEY) {
      return *key_state;
    } else if constexpr (std::is_same_v<decltype(value_state), Vector>) {
      return value_state;
    } else {
      return value_vector;
    }
  }
  template<typename T>
  static T At(const UnifiedVectorFormat& format, idx_t row) {
    return UnifiedVectorFormat::GetData<T>(format)[format.sel->get_index(row)];
  }

  decltype(OP::CreateExtraState()) value_state = OP::CreateExtraState();
  std::optional<Vector> key_state;
  Vector hash_state;
  UnifiedVectorFormat values;
  UnifiedVectorFormat keys;
  UnifiedVectorFormat hashes;
};

template<typename OP, bool HAS_KEY>
void ApproxTopKUpdate(Vector inputs[], AggregateInputData& aggr_input,
                      idx_t input_count, Vector& state_vector, idx_t count) {
  const ApproxTopKInput<OP, HAS_KEY> input(inputs[0], inputs[input_count - 1],
                                           count);
  auto states = state_vector.Values<ApproxTopKState*>();
  for (idx_t i = 0; i < count; i++) {
    if (input.IsValid(i)) {
      ApproxTopKOperation::Operation(*states[i].GetValue(), input.Key(i),
                                     input.Value(i), aggr_input, inputs[1], i);
    }
  }
}

template<typename OP, bool HAS_KEY>
void WriteApproxTopKValue(const ApproxTopKValue& value, Vector& result,
                          idx_t offset) {
  OP::template HistogramFinalize<string_t>(
    HAS_KEY ? value.Value() : value.key.value, result, offset);
}

template<typename OP, bool HAS_KEY>
void ApproxTopKFinalize(Vector& state_vector, AggregateFinalizeInputData&,
                        Vector& result, idx_t count, idx_t offset) {
  auto states = state_vector.Values<ApproxTopKState*>();

  auto old_len = ListVector::GetListSize(result);
  idx_t new_entries = 0;
  // figure out how much space we need
  for (idx_t i = 0; i < count; i++) {
    auto& state = states[i].GetValue()->GetState();
    if (state.values.empty()) {
      continue;
    }
    // get up to k values for each state
    // this can be less of fewer unique values were found
    new_entries += std::min<idx_t>(state.values.size(), state.k);
  }
  // reserve space in the list vector
  ListVector::Reserve(result, old_len + new_entries);
  auto list_entries = FlatVector::Writer<list_entry_t>(result, count, offset);
  auto& child_data = ListVector::GetChildMutable(result);

  idx_t current_offset = old_len;
  for (idx_t i = 0; i < count; i++) {
    auto& state = states[i].GetValue()->GetState();
    if (state.values.empty()) {
      list_entries.WriteNull();
      continue;
    }
    list_entry_t list_entry;
    list_entry.offset = current_offset;
    for (idx_t val_idx = 0;
         val_idx < std::min<idx_t>(state.values.size(), state.k); val_idx++) {
      auto& val = state.values[val_idx].get();
      D_ASSERT(val.count > 0);
      WriteApproxTopKValue<OP, HAS_KEY>(val, child_data, current_offset);
      current_offset++;
    }
    list_entry.length = current_offset - list_entry.offset;
    list_entries.WriteValue(list_entry);
  }
  D_ASSERT(current_offset == old_len + new_entries);
  ListVector::SetListSize(result, current_offset);
  result.Verify();
}

//===--------------------------------------------------------------------===//
// State Export
//===--------------------------------------------------------------------===//
//! Exported state: STRUCT(k, values LIST(STRUCT(value, count)), filter) - the
//! monitored values (descending count) and the Filtered Space-Saving counters.
//! Values are decoded to the input type on export, re-encoded on import.
AggregateStateLayout ApproxTopKGetStateType(AggregateLayoutInput& input) {
  auto& arguments = input.function.GetArguments();
  child_list_t<LogicalType> value_children;
  value_children.emplace_back("value", arguments[0]);
  value_children.emplace_back("count", LogicalType::UBIGINT);
  if (arguments.size() > 2) {
    value_children.emplace_back("key", arguments[2]);
  }

  child_list_t<LogicalType> children;
  children.emplace_back("k", LogicalType::UBIGINT);
  children.emplace_back(
    "values",
    LogicalType::LIST(LogicalType::STRUCT(std::move(value_children))));
  children.emplace_back("filter", LogicalType::LIST(LogicalType::UBIGINT));

  AggregateStateLayout layout;
  layout.type = LogicalType::STRUCT(std::move(children));
  layout.total_state_size = AlignValue<idx_t>(sizeof(ApproxTopKState));
  return layout;
}

template<typename OP, bool HAS_KEY>
void ApproxTopKExportState(Vector& state_vector,
                           AggregateFinalizeInputData& aggr_input_data,
                           Vector& result, idx_t count, idx_t offset) {
  auto states = state_vector.Values<ApproxTopKState*>();

  auto& mask = FlatVector::ValidityMutable(result);
  auto& fields = StructVector::GetEntries(result);
  auto k_data = FlatVector::GetDataMutable<uint64_t>(fields[0]);
  auto& value_lists = fields[1];
  auto& filter_lists = fields[2];
  auto& k_validity = FlatVector::ValidityMutable(fields[0]);
  auto& value_validity = FlatVector::ValidityMutable(value_lists);
  auto& filter_validity = FlatVector::ValidityMutable(filter_lists);
  auto value_entries = FlatVector::ScatterWriter<list_entry_t>(value_lists);
  auto filter_entries = FlatVector::ScatterWriter<list_entry_t>(filter_lists);
  idx_t total_values = ListVector::GetListSize(value_lists);
  idx_t total_filters = ListVector::GetListSize(filter_lists);
  for (idx_t i = 0; i < count; i++) {
    const idx_t row = offset + i;
    auto state_ptr = states[i].GetValue()->state;
    value_entries[row].offset = total_values;
    filter_entries[row].offset = total_filters;
    if (!state_ptr || state_ptr->values.empty()) {
      // no values have been added to this state - export NULL (children of a
      // NULL struct must also be NULL)
      mask.SetInvalid(row);
      k_validity.SetInvalid(row);
      value_validity.SetInvalid(row);
      filter_validity.SetInvalid(row);
      value_entries[row].length = 0;
      filter_entries[row].length = 0;
      k_data[row] = 0;
      continue;
    }
    k_data[row] = state_ptr->k;
    value_entries[row].length = state_ptr->values.size();
    filter_entries[row].length = state_ptr->filter.size();
    total_values += state_ptr->values.size();
    total_filters += state_ptr->filter.size();
  }

  ListVector::Reserve(value_lists, total_values);
  ListVector::Reserve(filter_lists, total_filters);
  auto& value_structs = ListVector::GetChildMutable(value_lists);
  auto& value_fields = StructVector::GetEntries(value_structs);
  auto& value_child = value_fields[0];
  auto count_data = FlatVector::GetDataMutable<uint64_t>(value_fields[1]);
  auto filter_data = FlatVector::GetDataMutable<uint64_t>(
    ListVector::GetChildMutable(filter_lists));
  for (idx_t i = 0; i < count; i++) {
    const idx_t row = offset + i;
    auto state_ptr = states[i].GetValue()->state;
    if (!state_ptr || state_ptr->values.empty()) {
      continue;
    }
    auto& state = *state_ptr;
    // write the values (in descending count order) - decoding them back to the
    // input type
    idx_t value_offset = value_entries[row].offset;
    for (auto& val_ref : state.values) {
      auto& val = val_ref.get();
      WriteApproxTopKValue<OP, HAS_KEY>(val, value_child, value_offset);
      if constexpr (HAS_KEY) {
        HistogramGenericFunctor::HistogramFinalize(
          val.key.value, value_fields[2], value_offset);
      }
      count_data[value_offset] = val.count;
      value_offset++;
    }
    for (idx_t filter_idx = 0; filter_idx < state.filter.size(); filter_idx++) {
      filter_data[filter_entries[row].offset + filter_idx] =
        state.filter[filter_idx];
    }
  }
  ListVector::SetListSize(value_lists, total_values);
  ListVector::SetListSize(filter_lists, total_filters);
  FlatVector::SetSize(fields[0], offset + count);
  FlatVector::SetSize(value_lists, offset + count);
  FlatVector::SetSize(filter_lists, offset + count);
  FlatVector::SetSize(result, offset + count);
}

template<typename OP, bool HAS_KEY>
void ApproxTopKImportState(AggregateImportInputData& input) {
  const auto& layout = input.layout;
  const auto count = input.input_vec.size();
  // the input can be any vector type (e.g. dictionary-encoded from a compressed
  // scan) - flatten it so the struct/list children can be read by position
  Vector input_vec(input.input_vec, 0, count);
  input_vec.Flatten();
  const auto dest_buffer = input.dest_buffer;
  auto& allocator = input.allocator;
  const auto validity = input_vec.Validity();
  const auto& fields = StructVector::GetEntries(input_vec);
  auto k_data = FlatVector::GetData<uint64_t>(fields[0]);
  auto& value_lists = fields[1];
  auto& filter_lists = fields[2];
  auto value_entries = FlatVector::GetData<list_entry_t>(value_lists);
  auto filter_entries = FlatVector::GetData<list_entry_t>(filter_lists);
  auto& value_structs = ListVector::GetChild(value_lists);
  const auto& value_fields = StructVector::GetEntries(value_structs);

  // encode the values - this maps them to the same representation the state
  // stores (e.g. as sort keys)
  const ApproxTopKInput<OP, HAS_KEY> values(
    value_fields[0], value_fields.back(), ListVector::GetListSize(value_lists));
  auto count_data = FlatVector::GetData<uint64_t>(value_fields[1]);
  auto filter_data =
    FlatVector::GetData<uint64_t>(ListVector::GetChild(filter_lists));

  for (idx_t i = 0; i < count; i++) {
    auto& state = *reinterpret_cast<ApproxTopKState*>(
      dest_buffer + i * layout.total_state_size);
    state.state = nullptr;
    if (!validity.IsValid(i)) {
      // NULL input - leave the state empty
      continue;
    }
    auto internal_state = std::make_unique<InternalApproxTopKState>();
    auto& target = *internal_state;
    target.Initialize(k_data[i]);
    if (value_entries[i].length > target.capacity ||
        filter_entries[i].length != target.filter.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid approx_top_k state - the values/filter "
                              "sizes do not match the k value"));
    }
    // insert the values - these are ordered by descending count, keeping
    // "values" sorted
    for (idx_t value_idx = 0; value_idx < value_entries[i].length;
         value_idx++) {
      const auto idx = value_entries[i].offset + value_idx;
      if (!values.IsValid(idx)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG(
            "Invalid approx_top_k state - the state values cannot be NULL"));
      }

      auto& val = target.stored_values[target.values.size()];
      val.index = target.values.size();
      target.values.emplace_back(val);

      val.Assign(values.Key(idx), values.Value(idx), allocator);
      if (!target.lookup_map.emplace(val.Key(), val).second) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "Invalid approx_top_k state - the state values must be unique"));
      }
      val.count = count_data[idx];
      if (val.count == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid approx_top_k state - the state values "
                                "must have a count > 0"));
      }
      if (value_idx > 0 &&
          val.count > target.values[value_idx - 1].get().count) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid approx_top_k state - the state values "
                                "must be ordered by descending count"));
      }
    }
    const std::span filter(filter_data + filter_entries[i].offset,
                           filter_entries[i].length);
    if (target.values.size() < target.capacity &&
        absl::c_any_of(filter, [](const auto value) { return value != 0; })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid approx_top_k state - the filter must be "
                              "empty unless the state holds 3 * k values"));
    }
    absl::c_copy(filter, target.filter.begin());
    target.Verify();
    state.state = internal_state.release();
  }
}

template<typename OP, bool HAS_KEY>
void SetApproxTopKCallbacks(BoundAggregateFunction& function) {
  function.SetStateUpdateCallback(ApproxTopKUpdate<OP, HAS_KEY>);
  function.SetStateFinalizeCallback(ApproxTopKFinalize<OP, HAS_KEY>);
  function.SetExportAggregateStateCallback(ApproxTopKExportState<OP, HAS_KEY>);
  function.SetImportAggregateStateCallback(ApproxTopKImportState<OP, HAS_KEY>);
}

std::unique_ptr<FunctionData> ApproxTopKBind(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
  }
  // k must be constant
  auto k = input.GetConstant(1);
  const auto type = arguments[0]->GetReturnType();
  auto key = arguments[0]->Copy();
  const bool has_key =
    ExpressionBinder::PushCollation(input.GetClientContext(), key, type,
                                    CollationType::EQUALITY_COLLATIONS) ||
    TypeVisitor::Contains(type, LogicalTypeId::INTERVAL);
  irs::Resolve(has_key, [&]<bool HAS_KEY> {
    if (type.id() == LogicalTypeId::VARCHAR) {
      SetApproxTopKCallbacks<HistogramStringFunctor, HAS_KEY>(function);
    } else {
      SetApproxTopKCallbacks<HistogramGenericFunctor, HAS_KEY>(function);
    }
  });
  // resolve the (originally ANY) value argument type so the exported state
  // layout uses the actual input type
  function.GetArguments()[0] = type;
  function.SetReturnType(LogicalType::LIST(type));
  if (has_key) {
    function.GetArguments().push_back(key->GetReturnType());
    arguments.push_back(std::move(key));
  }
  return nullptr;
}

std::unique_ptr<FunctionExpression> ApproxTopKUnbind(
  AggregateFunctionUnbindInput& input) {
  auto& function = input.expression.Function();
  input.children.resize(function.GetLogicalArguments().size());
  return FunctionExpression::Builtin(function.GetDefinition()->name,
                                     std::move(input.children),
                                     sdb::catalog::Kind::Aggregate);
}

}  // namespace

AggregateFunction ApproxTopKFun::GetFunction() {
  using STATE = ApproxTopKState;
  using OP = ApproxTopKOperation;
  using VALUES = HistogramGenericFunctor;
  auto fun = AggregateFunction(
    "approx_top_k", {}, LogicalType::LIST(LogicalType::ANY),
    AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP>,
    ApproxTopKUpdate<VALUES, false>, AggregateFunction::StateCombine<STATE, OP>,
    ApproxTopKFinalize<VALUES, false>, nullptr, ApproxTopKBind,
    AggregateFunction::StateDestroy<STATE, OP>);
  fun.GetSignature()
    .AddParameter("val", LogicalTypeId::ANY)
    .AddParameter("k", LogicalType::BIGINT);
  AggregateFunction::WireCombineExported<STATE, OP>(fun);
  fun.SetStateExportCallbacks(ApproxTopKGetStateType,
                              ApproxTopKExportState<VALUES, false>,
                              ApproxTopKImportState<VALUES, false>);
  fun.SetUnbindCallback(ApproxTopKUnbind);
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
