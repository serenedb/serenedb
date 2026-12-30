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

#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <functional>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/types/float_bits.hpp"
#include "iresearch/types/interval_exact.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

struct PrimitiveDictionaryTargetData {
  AllocatedData data;
  idx_t size = 0;
};

struct PrimitiveCastOperator {
  template<typename SRC, typename TGT>
  static TGT Operation(SRC input) {
    return TGT(input);
  }
  template<typename SRC, typename TGT>
  static constexpr idx_t WriteSize(const TGT& input) {
    return sizeof(TGT);
  }
  template<typename SRC, typename TGT>
  static void WriteToStream(const TGT& input, WriteStream& ser) {
    ser.WriteData(const_data_ptr_cast(&input), sizeof(TGT));
  }
};

template<typename SRC, typename TGT = SRC, typename OP = PrimitiveCastOperator>
class PrimitiveDictionary {
 private:
  static constexpr idx_t LOAD_FACTOR = 2;
  static constexpr idx_t INITIAL_CAPACITY = 1024;
  static constexpr idx_t HASHED_TOGETHER = 128;

  static constexpr uint32_t INVALID_INDEX = static_cast<uint32_t>(-1);

  static uint32_t HashOf(const SRC& value) {
    return static_cast<uint32_t>(absl::StableHash(value));
  }

  static void HashesOf(std::span<const SRC> values, hash_t* hashes) {
    auto type = GetTypeId<SRC>();
    // told apart by their bits
    if constexpr (std::is_same_v<SRC, FloatBits<float>>) {
      type = PhysicalType::UINT32;
    } else if constexpr (std::is_same_v<SRC, FloatBits<double>>) {
      type = PhysicalType::UINT64;
    } else if constexpr (std::is_same_v<SRC, interval_exact_t>) {
      type = PhysicalType::UINT128;
    }
    VectorOperations::Hash(type, const_data_ptr_cast(values.data()),
                           values.size(), hashes);
  }

  struct NoHash {};
  static constexpr bool KEEPS_HASH = std::is_same_v<SRC, string_t>;

  struct primitive_dictionary_entry_t {
    SRC value;
    uint32_t index;
    //! Kept where the entry has room for it, so that a text is not read again
    //! to grow the table or to see that another one differs
    [[no_unique_address]] std::conditional_t<KEEPS_HASH, uint32_t, NoHash> hash;

    bool IsEmpty() const { return index == INVALID_INDEX; }
    uint32_t Hash() const {
      if constexpr (KEEPS_HASH) {
        return hash;
      } else {
        return HashOf(value);
      }
    }
    bool Holds(const SRC& other, uint32_t other_hash) const {
      if constexpr (KEEPS_HASH) {
        return hash == other_hash && value == other;
      } else {
        return value == other;
      }
    }
  };

 public:
  static constexpr uint32_t MAXIMUM_POSSIBLE_SIZE = INVALID_INDEX - 1;
  static constexpr idx_t INITIAL_TARGET_CAPACITY = 262144;

  //! PrimitiveDictionary is a fixed-size linear probing hash table for
  //! primitive types It is used to dictionary-encode data in, e.g., Parquet
  //! files
  PrimitiveDictionary(Allocator& allocator_p, idx_t maximum_size_p,
                      idx_t maximum_target_capacity_p)
    : allocator(allocator_p),
      maximum_size(std::min<idx_t>(maximum_size_p, MAXIMUM_POSSIBLE_SIZE)),
      size(0),
      maximum_capacity(std::bit_ceil(maximum_size * LOAD_FACTOR)),
      capacity(std::min(maximum_capacity, INITIAL_CAPACITY)),
      capacity_mask(capacity - 1),
      maximum_target_capacity(maximum_target_capacity_p),
      allocated_dictionary(
        allocator.Allocate(capacity * sizeof(primitive_dictionary_entry_t))),
      allocated_target(allocator.Allocate(
        std::is_same<TGT, string_t>::value
          ? std::min(INITIAL_TARGET_CAPACITY, maximum_target_capacity)
          : capacity * sizeof(TGT))),
      target_stream(allocated_target.get(), allocated_target.GetSize()),
      dictionary(reinterpret_cast<primitive_dictionary_entry_t*>(
        allocated_dictionary.get())),
      full(false) {
    Clear();
  }

 public:
  //! Insert value into dictionary (if not full)
  template<bool ADD_TO_TARGET = false>
  uint32_t Insert(SRC value) {
    return InsertHashed<ADD_TO_TARGET>(value, HashOf(value));
  }

  //! Insert values into dictionary (if not full) and pass on their indices
  template<bool ADD_TO_TARGET = false, typename F>
  void Insert(std::span<const SRC> values, F&& take_index) {
    std::array<hash_t, HASHED_TOGETHER> hashes;
    while (!values.empty()) {
      const auto block = values.first(std::min(values.size(), hashes.size()));
      HashesOf(block, hashes.data());
      for (idx_t i = 0; i < block.size(); i++) {
        take_index(InsertHashed<ADD_TO_TARGET>(
          block[i], static_cast<uint32_t>(hashes[i])));
      }
      values = values.subspan(block.size());
    }
  }

  //! Get dictionary index of an already inserted value
  uint32_t GetIndex(const SRC& value) const {
    const auto& entry = Lookup(value, HashOf(value));
    D_ASSERT(!entry.IsEmpty());
    return entry.index;
  }

  //! Iterates over inserted values
  template<
    typename U = SRC,
    typename std::enable_if<!std::is_same<U, string_t>::value, int>::type = 0>
  void IterateValues(
    const std::function<void(const SRC&, const TGT&)>& fun) const {
    const auto target_values =
      reinterpret_cast<const TGT*>(allocated_target.get());
    for (idx_t i = 0; i < capacity; i++) {
      auto& entry = dictionary[i];
      if (entry.IsEmpty()) {
        continue;
      }
      fun(entry.value, target_values[entry.index]);
    }
  }

  //! Specialized template to iterate over string_t values
  template<typename U = SRC, typename std::enable_if<
                               std::is_same<U, string_t>::value, int>::type = 0>
  void IterateValues(
    const std::function<void(const SRC&, const TGT&)>& fun) const {
    for (idx_t i = 0; i < capacity; i++) {
      auto& entry = dictionary[i];
      if (entry.IsEmpty()) {
        continue;
      }
      fun(entry.value, entry.value);
    }
  }

  //! Get the number of unique values in the dictionary
  idx_t GetSize() const { return size; }

  //! If any of the inserts caused the dictionary to be full, this returns true
  bool IsFull() const { return full; }

  //! Get the target written values as a memory stream (zero-copy)
  std::unique_ptr<MemoryStream> GetTargetMemoryStream() const {
    auto result = std::make_unique<MemoryStream>(target_stream.GetData(),
                                                 target_stream.GetCapacity());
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

 private:
  template<bool ADD_TO_TARGET>
  uint32_t InsertHashed(SRC value, uint32_t hash) {
    if (full) {
      return INVALID_INDEX;
    }
    auto* entry = &Lookup(value, hash);
    if (entry->IsEmpty()) {
      if (size + 1 > maximum_size || (ADD_TO_TARGET && !AddToTarget(value))) {
        full = true;
        return INVALID_INDEX;
      }
      if ((size + 1) * LOAD_FACTOR > capacity) {
        Grow();
        entry = &Lookup(value, hash);
      }
      entry->value = value;
      entry->index = size++;
      if constexpr (KEEPS_HASH) {
        entry->hash = hash;
      }
    }
    return entry->index;
  }

  //! Look up a value in the dictionary using linear probing
  primitive_dictionary_entry_t& Lookup(const SRC& value, uint32_t hash) const {
    auto offset = hash & capacity_mask;
    while (!dictionary[offset].IsEmpty() &&
           !dictionary[offset].Holds(value, hash)) {
      ++offset &= capacity_mask;
    }
    return dictionary[offset];
  }

  void Grow() {
    const idx_t grown_capacity = capacity * 2;
    D_ASSERT(grown_capacity <= maximum_capacity);
    auto grown =
      allocator.Allocate(grown_capacity * sizeof(primitive_dictionary_entry_t));
    auto grown_dictionary =
      reinterpret_cast<primitive_dictionary_entry_t*>(grown.get());
    for (idx_t i = 0; i < grown_capacity; i++) {
      grown_dictionary[i].index = INVALID_INDEX;
    }
    const idx_t grown_mask = grown_capacity - 1;
    for (idx_t i = 0; i < capacity; i++) {
      const auto& entry = dictionary[i];
      if (entry.IsEmpty()) {
        continue;
      }
      auto offset = entry.Hash() & grown_mask;
      while (!grown_dictionary[offset].IsEmpty()) {
        ++offset &= grown_mask;
      }
      grown_dictionary[offset] = entry;
    }
    allocated_dictionary = std::move(grown);
    dictionary = grown_dictionary;
    capacity = grown_capacity;
    capacity_mask = grown_mask;
    if constexpr (!std::is_same_v<TGT, string_t>) {
      GrowTarget(capacity * sizeof(TGT));
    }
  }

  void GrowTarget(idx_t target_capacity) {
    auto grown = allocator.Allocate(target_capacity);
    const auto position = target_stream.GetPosition();
    memcpy(grown.get(), allocated_target.get(), position);
    allocated_target = std::move(grown);
    target_stream =
      MemoryStream(allocated_target.get(), allocated_target.GetSize());
    target_stream.SetPosition(position);
  }

  //! Write a value to the target data (if source is not string)
  template<
    typename S = SRC,
    typename std::enable_if<!std::is_same<S, string_t>::value, int>::type = 0>
  bool AddToTarget(const SRC& src_value) {
    const auto tgt_value = OP::template Operation<SRC, TGT>(src_value);
    if (target_stream.GetPosition() +
          OP::template WriteSize<SRC, TGT>(tgt_value) >
        target_stream.GetCapacity()) {
      return false;  // Out of capacity
    }
    OP::template WriteToStream<SRC, TGT>(tgt_value, target_stream);
    return true;
  }

  //! Write a value to the target data (if source is string)
  template<typename S = SRC, typename std::enable_if<
                               std::is_same<S, string_t>::value, int>::type = 0>
  bool AddToTarget(SRC& src_value) {
    // If source is string, target must also be string
    const auto required_size =
      target_stream.GetPosition() + OP::template WriteSize<SRC, TGT>(src_value);
    if (required_size > allocated_target.GetSize()) {
      // Out of capacity, allocate a new buffer
      idx_t new_target_capacity = allocated_target.GetSize();
      while (new_target_capacity < required_size) {
        if (new_target_capacity == maximum_target_capacity) {
          return false;  // Maximum capacity isn't enough
        }
        // Double the size, or add the maximum increment
        new_target_capacity +=
          std::min(new_target_capacity, MAXIMUM_TARGET_CAPACITY_INCREMENT);
        // Bound by maximum capacity
        new_target_capacity =
          std::min(new_target_capacity, maximum_target_capacity);
      }
      const auto old_ptr = allocated_target.get();
      GrowTarget(new_target_capacity);
      const auto new_ptr = allocated_target.get();

      // Recompute string pointers from old to new buffer
      for (idx_t i = 0; i < capacity; i++) {
        auto& entry = dictionary[i];
        if (entry.IsEmpty() || entry.value.IsInlined()) {
          continue;
        }
        entry.value.SetPointer(char_ptr_cast(
          new_ptr + (const_data_ptr_cast(entry.value.GetPointer()) - old_ptr)));
      }
    }

    const auto ptr =
      target_stream.GetData() + target_stream.GetPosition() + sizeof(uint32_t);
    OP::template WriteToStream<SRC, TGT>(src_value, target_stream);

    if (!src_value.IsInlined()) {
      src_value.SetPointer(char_ptr_cast(ptr));
    }

    return true;
  }

 private:
  Allocator& allocator;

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
  primitive_dictionary_entry_t* dictionary;

  //! More values inserted than possible
  bool full;
};

}  // namespace duckdb
