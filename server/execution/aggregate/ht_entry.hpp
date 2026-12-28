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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

#if !defined(DUCKDB_DISABLE_POINTER_SALT) && defined(__ANDROID__)
// Google, why does Android need 18446744 TB of address space?
#define DUCKDB_DISABLE_POINTER_SALT
#endif

//! The ht_entry_t struct represents an individual entry within a hash table.
/*!
    This struct is used by the JoinHashTable and AggregateHashTable to store
   entries within the hash table. It stores a pointer to the data and a salt
   value in a single hash_t and can return or modify the pointer and salt
    individually.
*/
struct ht_entry_t {  // NOLINT
 public:
#ifdef DUCKDB_DISABLE_POINTER_SALT
  //! No salt, all pointer
  static constexpr const hash_t SALT_MASK = 0x0000000000000000;
  static constexpr const hash_t POINTER_MASK = 0xFFFFFFFFFFFFFFFF;
#else
  //! Upper 16 bits are salt, lower 48 bits are the pointer
  static constexpr const hash_t SALT_MASK = 0xFFFF000000000000;
  static constexpr const hash_t POINTER_MASK = 0x0000FFFFFFFFFFFF;
#endif

  ht_entry_t() noexcept : value(0) {}

  explicit ht_entry_t(hash_t value_p) noexcept : value(value_p) {}

  ht_entry_t(const hash_t& salt, const data_ptr_t& pointer)
    : value(cast_pointer_to_uint64(pointer) | (salt & SALT_MASK)) {}

  inline bool IsOccupied() const { return value != 0; }

  //! Returns a pointer based on the stored value (asserts if the cell is
  //! occupied)
  inline data_ptr_t GetPointer() const {
    D_ASSERT(IsOccupied());
    return GetPointerOrNull();
  }

  //! Returns a pointer based on the stored value
  inline data_ptr_t GetPointerOrNull() const {
    return cast_uint64_to_pointer(value & POINTER_MASK);
  }

  inline void SetPointer(const data_ptr_t& pointer) {
    // Pointer shouldn't use upper bits
    D_ASSERT((cast_pointer_to_uint64(pointer) & SALT_MASK) == 0);
    // Value should have all 1's in the pointer area
    D_ASSERT((value & POINTER_MASK) == POINTER_MASK);
    // Set upper bits to 1 in pointer so the salt stays intact
    value &= cast_pointer_to_uint64(pointer) | SALT_MASK;
  }

  // Returns the salt, leaves upper salt bits intact, sets lower bits to all 1's
  static inline hash_t ExtractSalt(const hash_t& hash) {
    return hash | POINTER_MASK;
  }

  inline hash_t GetSalt() const { return ExtractSalt(value); }

  inline hash_t GetSaltWithNulls() const { return value & SALT_MASK; }

  inline void SetSalt(const hash_t& salt) {
    // Shouldn't be occupied when we set this
    D_ASSERT(!IsOccupied());
    // Salt should have all 1's in the pointer field
    D_ASSERT((salt & POINTER_MASK) == POINTER_MASK);
    // No need to mask, just put the whole thing there
    value = salt;
  }

 private:
  hash_t value;
};

inline constexpr idx_t PREFETCH_MIN_COUNT = 128;
inline constexpr idx_t PREFETCH_MIN_BYTES = 1024 * 1024;

//! Visits all rows in order. With prefetch, the entry of a later row is
//! requested before each one.
template<typename GET_ENTRY, typename VISIT>
IRS_FORCE_INLINE inline void VisitPrefetched(const idx_t count,
                                             const bool prefetch,
                                             GET_ENTRY&& get_entry,
                                             VISIT&& visit) {
  constexpr idx_t DISTANCE = 64;
  const idx_t prefetched = prefetch && count > DISTANCE ? count - DISTANCE : 0;
  idx_t i = 0;
  for (; i < prefetched; i++) {
    __builtin_prefetch(get_entry(i + DISTANCE), 0, 3);
    visit(i);
  }
  for (; i < count; i++) {
    visit(i);
  }
}

// uses an AND operation to apply the modulo operation instead of an if
// condition that could be branch mispredicted
inline void IncrementAndWrap(idx_t& offset, const uint64_t& capacity_mask) {
  ++offset &= capacity_mask;
}

}  // namespace duckdb
