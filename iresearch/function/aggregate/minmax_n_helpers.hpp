#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/clustered_aggregate.hpp"
#include <utility>
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/function/aggregate/arena_value.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

#include <absl/container/fixed_array.h>

#include <array>
#include <type_traits>

namespace duckdb {

//! The min/max/arg_min/arg_max "n" aggregates require the requested n to be strictly smaller than this value
static constexpr int64_t MIN_MAX_N_MAX_VALUE = 1000000;

struct NoKeys {};

struct NoValue {};

template <typename K, typename COMPARATOR>
struct BestNKeys {
	struct Node {
		K key;
		uint32_t slot;
	};

	struct WorstFirst {
		bool operator()(const Node &other, const Node &current) const {
			return COMPARATOR::Operation(current.key, other.key);
		}
	};

	static void BuildTree(Node *nodes, const idx_t count) {
		absl::FixedArray<Node, 64> winners(count);
		irs::ordering::BuildLosers(nodes, count, winners.data(), WorstFirst());
	}

	static void Sort(Node *nodes, const idx_t count) {
		irs::ordering::UnstableSort(nodes, count, [](const Node &lhs, const Node &rhs) {
			return COMPARATOR::Operation(lhs.key, rhs.key);
		});
	}
};

template <typename K, typename V, typename COMPARATOR>
class BestNValues {
	using Keys = BestNKeys<K, COMPARATOR>;
	using Node = typename Keys::Node;

	static constexpr bool OWNS_KEYS = std::is_same_v<K, string_t>;
	static constexpr bool HAS_VALUES = !std::is_same_v<V, NoValue>;

	using OwnedKeys = std::conditional_t<OWNS_KEYS, ArenaValue<K> *, NoKeys>;
	using Values = std::conditional_t<HAS_VALUES, ArenaValue<V> *, NoValue>;

public:
	void Initialize(const idx_t capacity_p) {
		D_ASSERT(!IsInitialized());
		capacity = UnsafeNumericCast<uint32_t>(capacity_p);
	}

	bool IsInitialized() const {
		return capacity != 0;
	}
	bool IsEmpty() const {
		return size == 0;
	}
	idx_t Size() const {
		return size;
	}
	idx_t Capacity() const {
		return capacity;
	}

	bool Rejects(const K &key) const {
		return size == capacity && !COMPARATOR::Operation(key, worst);
	}

	void Insert(ArenaAllocator &allocator, const K &key, const V &value = V()) {
		D_ASSERT(IsInitialized() && !Rejects(key));
		if (IsFlat()) {
			if (size == capacity) {
				Store(allocator, worst_slot, key, value);
			} else {
				if (size == allocated) {
					Grow(allocator);
				}
				Store(allocator, size, key, value);
				if (++size != capacity) {
					return;
				}
			}
			FindWorst();
			return;
		}
		if (size == capacity) {
			const auto slot = nodes[0].slot;
			irs::ordering::ReplayLosers(nodes, capacity, slot, Store(allocator, slot, key, value),
			                            typename Keys::WorstFirst());
			worst = nodes[0].key;
			return;
		}
		if (size == allocated) {
			Grow(allocator);
		}
		nodes[size] = Store(allocator, size, key, value);
		if (++size == capacity) {
			Keys::BuildTree(nodes, capacity);
			worst = nodes[0].key;
		}
	}

	void Insert(ArenaAllocator &allocator, const BestNValues &other) {
		const auto add = [&](const K &key, const uint32_t slot) {
			if (Rejects(key)) {
				return;
			}
			if constexpr (HAS_VALUES) {
				Insert(allocator, key, other.values[slot].value);
			} else {
				Insert(allocator, key);
			}
		};
		if (other.IsFlat()) {
			for (uint32_t slot = 0; slot < other.size; slot++) {
				add(other.KeyOf(slot), slot);
			}
			return;
		}
		for (idx_t i = 0; i < other.size; i++) {
			add(other.nodes[i].key, other.nodes[i].slot);
		}
	}

	template <typename OP>
	void VisitSorted(OP &&operation) {
		if (!IsFlat()) {
			Visit(nodes, operation);
			return;
		}
		std::array<Node, FLAT_CAPACITY> flat;
		for (uint32_t slot = 0; slot < size; slot++) {
			flat[slot] = {KeyOf(slot), slot};
		}
		Visit(flat.data(), operation);
	}

private:
	static constexpr uint32_t FLAT_CAPACITY = 16;

	bool IsFlat() const {
		return capacity <= FLAT_CAPACITY;
	}

	const K &KeyOf(const uint32_t slot) const {
		if constexpr (OWNS_KEYS) {
			return keys[slot].value;
		} else {
			return slot_keys[slot];
		}
	}

	void FindWorst() {
		uint32_t at = 0;
		for (uint32_t slot = 1; slot < size; slot++) {
			at = COMPARATOR::Operation(KeyOf(at), KeyOf(slot)) ? slot : at;
		}
		worst_slot = at;
		worst = KeyOf(at);
	}

	template <typename OP>
	void Visit(Node *sorted, OP &operation) {
		Keys::Sort(sorted, size);
		for (idx_t i = 0; i < size; i++) {
			if constexpr (HAS_VALUES) {
				operation(values[sorted[i].slot].value);
			} else {
				operation(sorted[i].key);
			}
		}
	}

	Node Store(ArenaAllocator &allocator, const uint32_t slot, const K &key, const V &value) {
		if constexpr (HAS_VALUES) {
			values[slot].Assign(allocator, value);
		}
		if constexpr (OWNS_KEYS) {
			keys[slot].Assign(allocator, key);
			return {keys[slot].value, slot};
		} else {
			if (IsFlat()) {
				slot_keys[slot] = key;
			}
			return {key, slot};
		}
	}

	void Grow(ArenaAllocator &allocator) {
		const auto grown = HAS_VALUES ? MinValue(capacity, MaxValue(2 * allocated, uint32_t {1})) : capacity;
		if (!IsFlat()) {
			GrowArray(allocator, nodes, grown);
		} else if constexpr (!OWNS_KEYS) {
			GrowArray(allocator, slot_keys, grown);
		}
		if constexpr (OWNS_KEYS) {
			GrowArray(allocator, keys, grown);
		}
		if constexpr (HAS_VALUES) {
			GrowArray(allocator, values, grown);
		}
		allocated = grown;
	}

	template <typename T>
	void GrowArray(ArenaAllocator &allocator, T *&items, const idx_t grown) {
		const auto old_size = allocated * sizeof(T);
		const auto new_size = grown * sizeof(T);
		auto ptr = items ? allocator.ReallocateAligned(reinterpret_cast<data_ptr_t>(items), old_size, new_size)
		                 : allocator.AllocateAligned(new_size);
		if constexpr (std::is_same_v<T, ArenaValue<string_t>>) {
			memset(ptr + old_size, 0, new_size - old_size);
		}
		items = reinterpret_cast<T *>(ptr);
	}

	union {
		Node *nodes = nullptr;
		K *slot_keys;
	};
	[[no_unique_address]] OwnedKeys keys {};
	[[no_unique_address]] Values values {};
	K worst;
	uint32_t capacity = 0;
	uint32_t allocated = 0;
	uint32_t size = 0;
	uint32_t worst_slot = 0;
};

enum class ArgMinMaxNullHandling { IGNORE_ANY_NULL, HANDLE_ARG_NULL, HANDLE_ANY_NULL };

struct ArgMinMaxFunctionData : FunctionData {
	explicit ArgMinMaxFunctionData(ArgMinMaxNullHandling null_handling_p = ArgMinMaxNullHandling::IGNORE_ANY_NULL,
	                               bool nulls_last_p = true)
	    : null_handling(null_handling_p), nulls_last(nulls_last_p) {
	}

	std::unique_ptr<FunctionData> Copy() const override {
		auto copy = std::make_unique<ArgMinMaxFunctionData>();
		copy->null_handling = null_handling;
		copy->nulls_last = nulls_last;
		return std::move(copy);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<ArgMinMaxFunctionData>();
		return other.null_handling == null_handling && other.nulls_last == nulls_last;
	}

	ArgMinMaxNullHandling null_handling;
	bool nulls_last;
};

//------------------------------------------------------------------------------
// Specializations for fixed size types, strings, and anything else (using sortkey)
//------------------------------------------------------------------------------
template <class T>
struct MinMaxFixedValue {
	using TYPE = T;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<T>(format)[idx];
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::GetDataMutable<T>(vector)[idx] = value;
	}

	// Nothing to do here
	static EXTRA_STATE CreateExtraState() {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

struct MinMaxStringValue {
	using TYPE = string_t;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<string_t>(format)[idx];
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::GetDataMutable<string_t>(vector)[idx] = StringVector::AddStringOrBlob(vector, value);
	}

	// Nothing to do here
	static EXTRA_STATE CreateExtraState() {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

struct MinMaxSortKey {
	using TYPE = string_t;
	using EXTRA_STATE = Vector;

	static OrderModifiers Modifiers(const bool nulls_last) {
		return OrderModifiers(OrderType::ASCENDING,
		                      nulls_last ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST);
	}

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<string_t>(format)[idx];
	}

	static EXTRA_STATE CreateExtraState() {
		return Vector(LogicalTypeId::BLOB);
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		CreateSortKeyHelpers::CreateSortKeyWithValidity(input, extra_state, Modifiers(nulls_last));
		input.Flatten();
		extra_state.ToUnifiedFormat(format);
	}
};

// Use sort key to serialize/deserialize values
struct MinMaxFallbackValue : MinMaxSortKey {
	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		CreateSortKeyHelpers::DecodeSortKey(value, vector, idx, Modifiers(nulls_last));
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		CreateSortKeyHelpers::CreateExactSortKey(input, input.size(), Modifiers(nulls_last), extra_state);
		CreateSortKeyHelpers::CopyValidity(input, input.size(), extra_state);
		input.Flatten();
		extra_state.ToUnifiedFormat(format);
	}
};

template <class T, bool NULLS_LAST>
struct ValueOrNull {
	T value;
	bool is_valid;

	bool operator==(const ValueOrNull &other) const {
		return is_valid == other.is_valid && value == other.value;
	}

	bool operator>(const ValueOrNull &other) const {
		if (is_valid && other.is_valid) {
			return GreaterThan::Operation(value, other.value);
		}
		if (!is_valid && !other.is_valid) {
			return false;
		}

		return is_valid ^ NULLS_LAST;
	}
};

template <class T, bool NULLS_LAST>
struct MinMaxFixedValueOrNull {
	using TYPE = ValueOrNull<T, NULLS_LAST>;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return TYPE {UnifiedVectorFormat::GetData<T>(format)[idx], format.validity.RowIsValid(idx)};
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::ValidityMutable(vector).Set(idx, value.is_valid);
		FlatVector::GetDataMutable<T>(vector)[idx] = value.value;
	}

	static EXTRA_STATE CreateExtraState() {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

struct MinMaxWidenedValue {
	using TYPE = int64_t;
	using EXTRA_STATE = Vector;

	static bool CanWiden(PhysicalType type) {
		switch (type) {
		case PhysicalType::BOOL:
		case PhysicalType::INT8:
		case PhysicalType::INT16:
		case PhysicalType::UINT8:
		case PhysicalType::UINT16:
		case PhysicalType::UINT32:
		case PhysicalType::UINT64:
			return true;
		default:
			return false;
		}
	}

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<int64_t>(format)[idx];
	}

	static EXTRA_STATE CreateExtraState() {
		return Vector(LogicalType::BIGINT);
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		switch (input.GetType().InternalType()) {
		case PhysicalType::BOOL:
			Widen<bool>(input, extra_state);
			break;
		case PhysicalType::INT8:
			Widen<int8_t>(input, extra_state);
			break;
		case PhysicalType::INT16:
			Widen<int16_t>(input, extra_state);
			break;
		case PhysicalType::UINT8:
			Widen<uint8_t>(input, extra_state);
			break;
		case PhysicalType::UINT16:
			Widen<uint16_t>(input, extra_state);
			break;
		case PhysicalType::UINT32:
			Widen<uint32_t>(input, extra_state);
			break;
		case PhysicalType::UINT64:
			Widen<uint64_t>(input, extra_state);
			break;
		default:
			throw InternalException("MinMaxWidenedValue: unsupported type %s", input.GetType().ToString());
		}
		extra_state.ToUnifiedFormat(format);
	}

private:
	template <class T>
	static void Widen(const Vector &input, Vector &result) {
		auto writer = FlatVector::Writer<int64_t>(result, input.size());
		for (auto entry : input.Values<T>()) {
			if (!entry.IsValid()) {
				writer.WriteNull();
			} else if (std::is_same_v<T, uint64_t>) {
				writer.WriteValue(static_cast<int64_t>(static_cast<uint64_t>(entry.GetValue()) ^ (uint64_t(1) << 63)));
			} else {
				writer.WriteValue(static_cast<int64_t>(entry.GetValue()));
			}
		}
	}
};

template <bool NULLS_LAST>
struct MinMaxWidenedValueOrNull : MinMaxFixedValueOrNull<int64_t, NULLS_LAST> {
	using EXTRA_STATE = MinMaxWidenedValue::EXTRA_STATE;

	static EXTRA_STATE CreateExtraState() {
		return MinMaxWidenedValue::CreateExtraState();
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		MinMaxWidenedValue::PrepareData(input, extra_state, format, nulls_last);
	}
};

//------------------------------------------------------------------------------
// MinMaxN Operation (common for both ArgMinMaxN and MinMaxN)
//------------------------------------------------------------------------------
struct MinMaxNOperation {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &aggr_input) {
		if (!source.best.IsInitialized()) {
			// source is empty, nothing to do
			return;
		}

		if (!target.best.IsInitialized()) {
			target.best.Initialize(source.best.Capacity());
		} else if (source.best.Capacity() != target.best.Capacity()) {
			throw InvalidInputException("Mismatched n values in min/max/arg_min/arg_max");
		}

		target.best.Insert(aggr_input.allocator, source.best);
	}

	template <class STATE>
	static void Finalize(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
	                     idx_t offset) {
		// We only expect bind data from arg_max, otherwise nulls last is the default
		const bool nulls_last =
		    input_data.bind_data ? input_data.bind_data->Cast<ArgMinMaxFunctionData>().nulls_last : true;

		UnifiedVectorFormat state_format;
		state_vector.ToUnifiedFormat(state_format);

		const auto states = UnifiedVectorFormat::GetData<STATE *>(state_format);

		const auto old_len = ListVector::GetListSize(result);

		// Count the number of new entries
		idx_t new_entries = 0;
		for (idx_t i = 0; i < count; i++) {
			const auto state_idx = state_format.sel->get_index(i);
			auto &state = *states[state_idx];
			new_entries += state.best.Size();
		}

		// Resize the list vector to fit the new entries
		ListVector::Reserve(result, old_len + new_entries);

		auto result_data = FlatVector::Writer<list_entry_t>(result, count, offset);
		auto &child_data = ListVector::GetChildMutable(result);

		idx_t current_offset = old_len;
		for (idx_t i = 0; i < count; i++) {
			const auto state_idx = state_format.sel->get_index(i);
			auto &state = *states[state_idx];

			if (state.best.IsEmpty()) {
				result_data.WriteNull();
				continue;
			}

			// Add the entries to the list vector
			list_entry_t list_entry;
			list_entry.offset = current_offset;
			list_entry.length = state.best.Size();
			result_data.WriteValue(list_entry);

			state.best.VisitSorted([&](const auto &value) {
				STATE::VAL_TYPE::Assign(child_data, current_offset++, value, nulls_last);
			});
		}

		D_ASSERT(current_offset == old_len + new_entries);
		ListVector::SetListSize(result, current_offset);
		result.Verify();
	}

	static bool IgnoreNull() {
		return true;
	}

	template <typename STATE>
	IRS_NO_INLINE static void InitializeState(STATE &state, const UnifiedVectorFormat &n_format, const idx_t row,
	                                          const char *function_name) {
		const auto n_idx = n_format.sel->get_index(row);
		if (!n_format.validity.RowIsValid(n_idx)) {
			throw InvalidInputException("Invalid input for %s: n value cannot be NULL", function_name);
		}
		const auto n = UnifiedVectorFormat::GetData<int64_t>(n_format)[n_idx];
		if (n <= 0) {
			throw InvalidInputException("Invalid input for %s: n value must be > 0", function_name);
		}
		if (n >= MIN_MAX_N_MAX_VALUE) {
			throw InvalidInputException("Invalid input for %s: n value must be < %d", function_name,
			                            MIN_MAX_N_MAX_VALUE);
		}
		state.best.Initialize(UnsafeNumericCast<idx_t>(n));
	}

	template <typename STATE, typename ROWS>
	static void Update(Vector inputs[], AggregateInputData &aggr_input, idx_t, Vector &state_vector, idx_t count) {
		ROWS rows(inputs, aggr_input);
		UnifiedVectorFormat state_format;
		state_vector.ToUnifiedFormat(state_format);
		const auto states = UnifiedVectorFormat::GetData<STATE *>(state_format);
		for (idx_t i = 0; i < count; i++) {
			rows.Insert(*states[state_format.sel->get_index(i)], i);
		}
	}

	template <typename STATE, typename ROWS>
	static void ClusterUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t, const ClusteredAggr &clustered,
	                          idx_t) {
		ROWS rows(inputs, aggr_input);
		for (const auto &run : clustered.runs()) {
			auto &state = *reinterpret_cast<STATE *>(run.state);
			for (idx_t i = 0; i < run.count; i++) {
				rows.Insert(state, run.sel ? run.sel[i] : i);
			}
		}
	}

	template <typename STATE, typename ROWS, typename FUNCTION>
	static void SetCallbacks(FUNCTION &function) {
		function.SetStateSizeCallback(AggregateFunction::StateSize<STATE>);
		function.SetStateInitCallback(AggregateFunction::StateInitialize<STATE, MinMaxNOperation>);
		function.SetStateUpdateCallback(Update<STATE, ROWS>);
		function.SetStateClusterUpdateCallback(ClusterUpdate<STATE, ROWS>);
		function.SetStateCombineCallback(AggregateFunction::StateCombine<STATE, MinMaxNOperation>);
		function.SetStateFinalizeCallback(Finalize<STATE>);
	}
};

} // namespace duckdb
