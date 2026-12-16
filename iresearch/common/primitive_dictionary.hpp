//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/primitive_dictionary.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"
#include "iresearch/utils/arena_allocator.hpp"

#include <optional>

namespace duckdb {

struct ParquetOperatorPageState;

struct PrimitiveDictionaryTargetData {
	AllocatedData data;
	idx_t size = 0;
};

struct PrimitiveCastOperator {
	template <class SRC, class TGT>
	static TGT Operation(SRC input, ParquetOperatorPageState *state) {
		return TGT(input);
	}
	template <class SRC, class TGT>
	static constexpr idx_t WriteSize(const TGT &input) {
		return sizeof(TGT);
	}
	template <class SRC, class TGT>
	static void WriteToStream(const TGT &input, WriteStream &ser) {
		ser.WriteData(const_data_ptr_cast(&input), sizeof(TGT));
	}
};

template <class SRC, class TGT = SRC, class OP = PrimitiveCastOperator>
class PrimitiveDictionary {
private:
	static constexpr idx_t LOAD_FACTOR = 2;
	static constexpr idx_t INITIAL_CAPACITY = 1024;

	static constexpr uint32_t INVALID_INDEX = static_cast<uint32_t>(-1);
	struct primitive_dictionary_entry_t {
		SRC value;
		uint32_t index;
		bool IsEmpty() const {
			return index == INVALID_INDEX;
		}
	};

public:
	static constexpr uint32_t MAXIMUM_POSSIBLE_SIZE = INVALID_INDEX - 1;
	static constexpr idx_t INITIAL_TARGET_CAPACITY = 262144;

	//! PrimitiveDictionary is a fixed-size linear probing hash table for primitive types
	//! It is used to dictionary-encode data in, e.g., Parquet files
	PrimitiveDictionary(irs::TrackedAllocator<> allocator_p, idx_t maximum_size_p, idx_t maximum_target_capacity_p)
	    : PrimitiveDictionary(allocator_p, nullptr, maximum_size_p, maximum_target_capacity_p) {
	}

	//! A dictionary whose buffers come from the arena and live as long as it does
	PrimitiveDictionary(irs::ArenaAllocator &arena_p, idx_t maximum_size_p, idx_t maximum_target_capacity_p)
	    : PrimitiveDictionary(std::nullopt, &arena_p, maximum_size_p, maximum_target_capacity_p) {
	}

private:
	PrimitiveDictionary(std::optional<irs::TrackedAllocator<>> allocator_p, optional_ptr<irs::ArenaAllocator> arena_p,
	                    idx_t maximum_size_p, idx_t maximum_target_capacity_p)
	    : allocator(allocator_p), arena(arena_p), maximum_size(maximum_size_p), size(0),
	      maximum_capacity(NextPowerOfTwo(maximum_size * LOAD_FACTOR)),
	      capacity(MinValue(maximum_capacity, INITIAL_CAPACITY)), capacity_mask(capacity - 1),
	      maximum_target_capacity(maximum_target_capacity_p),
	      allocated_dictionary(Allocate(capacity * sizeof(primitive_dictionary_entry_t))),
	      allocated_target(Allocate(std::is_same<TGT, string_t>::value
	                                    ? MinValue(INITIAL_TARGET_CAPACITY, maximum_target_capacity)
	                                    : maximum_capacity * sizeof(TGT))),
	      target_stream(allocated_target.get(), allocated_target.GetSize()),
	      dictionary(reinterpret_cast<primitive_dictionary_entry_t *>(allocated_dictionary.get())), full(false) {
		Clear();
	}

	AllocatedData Allocate(idx_t bytes) {
		if (arena) {
			return AllocatedData(arena->AllocateAligned(bytes), bytes);
		}
		return AllocatedData(*allocator, bytes);
	}

public:
	//! Insert value into dictionary (if not full)
	template <bool ADD_TO_TARGET = false>
	uint32_t Insert(SRC value) {
		if (full) {
			return INVALID_INDEX;
		}
		auto *entry = &Lookup(value);
		if (entry->IsEmpty()) {
			if (size + 1 > maximum_size || (ADD_TO_TARGET && !AddToTarget(value))) {
				full = true;
				return INVALID_INDEX;
			}
			if ((size + 1) * LOAD_FACTOR > capacity) {
				Grow();
				entry = &Lookup(value);
			}
			entry->value = value;
			entry->index = size++;
		}
		return entry->index;
	}

	//! Get dictionary index of an already inserted value
	uint32_t GetIndex(const SRC &value) const {
		const auto &entry = Lookup(value);
		D_ASSERT(!entry.IsEmpty());
		return entry.index;
	}

	//! Iterates over inserted values
	template <typename U = SRC, typename std::enable_if<!std::is_same<U, string_t>::value, int>::type = 0>
	void IterateValues(const std::function<void(const SRC &, const TGT &)> &fun) const {
		const auto target_values = reinterpret_cast<const TGT *>(allocated_target.get());
		for (idx_t i = 0; i < capacity; i++) {
			auto &entry = dictionary[i];
			if (entry.IsEmpty()) {
				continue;
			}
			fun(entry.value, target_values[entry.index]);
		}
	}

	//! Specialized template to iterate over string_t values
	template <typename U = SRC, typename std::enable_if<std::is_same<U, string_t>::value, int>::type = 0>
	void IterateValues(const std::function<void(const SRC &, const TGT &)> &fun) const {
		for (idx_t i = 0; i < capacity; i++) {
			auto &entry = dictionary[i];
			if (entry.IsEmpty()) {
				continue;
			}
			fun(entry.value, entry.value);
		}
	}

	//! Get the number of unique values in the dictionary
	idx_t GetSize() const {
		return size;
	}

	//! If any of the inserts caused the dictionary to be full, this returns true
	bool IsFull() const {
		return full;
	}

	//! Get the target written values as a memory stream (zero-copy)
	std::unique_ptr<MemoryStream> GetTargetMemoryStream() const {
		auto result = std::make_unique<MemoryStream>(target_stream.GetData(), target_stream.GetCapacity());
		result->SetPosition(target_stream.GetPosition());
		return result;
	}

	//! Take ownership of the target written values
	PrimitiveDictionaryTargetData TakeTargetData() {
		PrimitiveDictionaryTargetData result;
		result.size = target_stream.GetPosition();
		result.data = std::move(allocated_target);
		target_stream = MemoryStream(nullptr, 0);
		return result;
	}

	void Reset() {
		allocated_dictionary.Reset();
		allocated_target.Reset();
	}

	void Clear() {
		for (idx_t i = 0; i < capacity; i++) {
			dictionary[i].index = INVALID_INDEX;
		}
		size = 0;
		full = false;
	}
	//! Look up a value in the dictionary using linear probing
	primitive_dictionary_entry_t &Lookup(const SRC &value) const {
		auto offset = Hash(value) & capacity_mask;
		while (!dictionary[offset].IsEmpty() && dictionary[offset].value != value) {
			++offset &= capacity_mask;
		}
		return dictionary[offset];
	}

private:
	void Grow() {
		const idx_t grown_capacity = capacity * 2;
		D_ASSERT(grown_capacity <= maximum_capacity);
		auto grown = Allocate(grown_capacity * sizeof(primitive_dictionary_entry_t));
		auto grown_dictionary = reinterpret_cast<primitive_dictionary_entry_t *>(grown.get());
		for (idx_t i = 0; i < grown_capacity; i++) {
			grown_dictionary[i].index = INVALID_INDEX;
		}
		const idx_t grown_mask = grown_capacity - 1;
		for (idx_t i = 0; i < capacity; i++) {
			const auto &entry = dictionary[i];
			if (entry.IsEmpty()) {
				continue;
			}
			auto offset = Hash(entry.value) & grown_mask;
			while (!grown_dictionary[offset].IsEmpty()) {
				++offset &= grown_mask;
			}
			grown_dictionary[offset] = entry;
		}
		allocated_dictionary = std::move(grown);
		dictionary = grown_dictionary;
		capacity = grown_capacity;
		capacity_mask = grown_mask;
	}

	//! Write a value to the target data (if source is not string)
	template <typename S = SRC, typename std::enable_if<!std::is_same<S, string_t>::value, int>::type = 0>
	bool AddToTarget(const SRC &src_value) {
		const auto tgt_value = OP::template Operation<SRC, TGT>(src_value);
		if (target_stream.GetPosition() + OP::template WriteSize<SRC, TGT>(tgt_value) > target_stream.GetCapacity()) {
			return false; // Out of capacity
		}
		OP::template WriteToStream<SRC, TGT>(tgt_value, target_stream);
		return true;
	}

	//! Write a value to the target data (if source is string)
	template <typename S = SRC, typename std::enable_if<std::is_same<S, string_t>::value, int>::type = 0>
	bool AddToTarget(SRC &src_value) {
		// If source is string, target must also be string
		const auto required_size = target_stream.GetPosition() + OP::template WriteSize<SRC, TGT>(src_value);
		if (required_size > allocated_target.GetSize()) {
			// Out of capacity, allocate a new buffer
			idx_t new_target_capacity = allocated_target.GetSize();
			while (new_target_capacity < required_size) {
				if (new_target_capacity == maximum_target_capacity) {
					return false; // Maximum capacity isn't enough
				}
				// Double the size, or add the maximum increment
				new_target_capacity += MinValue(new_target_capacity, MAXIMUM_TARGET_CAPACITY_INCREMENT);
				// Bound by maximum capacity
				new_target_capacity = MinValue(new_target_capacity, maximum_target_capacity);
			}
			auto new_allocated_target = Allocate(new_target_capacity);

			// Copy over data and replace
			const auto old_ptr = allocated_target.get();
			const auto new_ptr = new_allocated_target.get();
			memcpy(new_ptr, old_ptr, allocated_target.GetSize());
			allocated_target = std::move(new_allocated_target);

			// Also replace the stream
			MemoryStream new_target_stream(allocated_target.get(), allocated_target.GetSize());
			new_target_stream.SetPosition(target_stream.GetPosition());
			target_stream = std::move(new_target_stream);

			// Recompute string pointers from old to new buffer
			for (idx_t i = 0; i < capacity; i++) {
				auto &entry = dictionary[i];
				if (entry.IsEmpty() || entry.value.IsInlined()) {
					continue;
				}
				entry.value.SetPointer(
				    char_ptr_cast(new_ptr + (const_data_ptr_cast(entry.value.GetPointer()) - old_ptr)));
			}
		}

		const auto ptr = target_stream.GetData() + target_stream.GetPosition() + sizeof(uint32_t);
		OP::template WriteToStream<SRC, TGT>(src_value, target_stream);

		if (!src_value.IsInlined()) {
			src_value.SetPointer(char_ptr_cast(ptr));
		}

		return true;
	}

private:
	std::optional<irs::TrackedAllocator<>> allocator;
	optional_ptr<irs::ArenaAllocator> arena;

	//! Maximum size and current size
	const idx_t maximum_size;
	uint32_t size;

	//! Dictionary capacity (power of two) and corresponding mask
	const idx_t maximum_capacity;
	idx_t capacity;
	idx_t capacity_mask;

	//! Capacity of target encoded data
	const idx_t maximum_target_capacity;
	static constexpr idx_t MAXIMUM_TARGET_CAPACITY_INCREMENT = 33554432ULL;

	//! Allocated regions for dictionary/target
	AllocatedData allocated_dictionary;
	AllocatedData allocated_target;
	MemoryStream target_stream;

	//! Pointers to allocated regions for convenience
	primitive_dictionary_entry_t *dictionary;

	//! More values inserted than possible
	bool full;
};

} // namespace duckdb
