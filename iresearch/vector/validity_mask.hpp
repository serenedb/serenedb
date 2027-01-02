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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <span>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

struct SelectionVector;
struct ValidityMask;

template<typename V>
struct TemplatedValidityData {
  static constexpr const idx_t BITS_PER_VALUE = sizeof(V) * 8;
  static constexpr const V MAX_ENTRY = V(~V(0));

 public:
  explicit TemplatedValidityData(idx_t count) : capacity(count) {
    owned_data = irs::MakeTrackedArrayForOverwrite<V>(EntryCount(count));
    SetAllValid(count);
  }
  TemplatedValidityData(const idx_t count, const V entry) : capacity(count) {
    owned_data = irs::MakeTrackedArrayForOverwrite<V>(EntryCount(count));
    std::fill_n(owned_data.get(), EntryCount(count), entry);
  }
  inline void SetAllValid(idx_t count) {
    D_ASSERT(count <= capacity);
    auto entry_count = EntryCount(count);
    for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
      owned_data[entry_idx] = MAX_ENTRY;
    }
  }
  inline TemplatedValidityData(const V* validity_mask, idx_t count)
    : capacity(count) {
    D_ASSERT(validity_mask);
    auto entry_count = EntryCount(count);
    owned_data = irs::MakeTrackedArrayForOverwrite<V>(entry_count);
    for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
      owned_data[entry_idx] = validity_mask[entry_idx];
    }
  }

  irs::TrackedArray<V> owned_data;
  idx_t capacity;

 public:
  static idx_t EntryCount(idx_t count) {
    return (count + (BITS_PER_VALUE - 1)) / BITS_PER_VALUE;
  }
};

using validity_t = uint64_t;

using ValidityData = TemplatedValidityData<validity_t>;

//! Type used for validity masks
template<typename V>
struct TemplatedValidityMask {
  using ValidityBuffer = TemplatedValidityData<V>;

 public:
  static constexpr const idx_t BITS_PER_VALUE = ValidityBuffer::BITS_PER_VALUE;
  static constexpr const idx_t STANDARD_ENTRY_COUNT =
    (STANDARD_VECTOR_SIZE + (BITS_PER_VALUE - 1)) / BITS_PER_VALUE;
  static constexpr const idx_t STANDARD_MASK_SIZE =
    STANDARD_ENTRY_COUNT * sizeof(V);

 public:
  TemplatedValidityMask()
    : validity_mask(nullptr), capacity(STANDARD_VECTOR_SIZE) {}
  explicit TemplatedValidityMask(idx_t target_count)
    : validity_mask(nullptr), capacity(target_count) {}
  explicit TemplatedValidityMask(V* ptr, idx_t capacity)
    : validity_mask(ptr), capacity(capacity) {}
  TemplatedValidityMask(const TemplatedValidityMask& original, idx_t count) {
    Copy(original, count);
  }

  static idx_t ValidityMaskSize(idx_t count = STANDARD_VECTOR_SIZE) {
    return ValidityBuffer::EntryCount(count) * sizeof(V);
  }
  bool CannotHaveNull() const { return !validity_mask; }
  bool CanHaveNull() const { return validity_mask; }
  bool CheckAllValid(idx_t count) const { return CheckAllValid(count, 0); }
  bool CheckAllInvalid(idx_t count) const { return CountValid(count) == 0; }

  inline bool CheckAllValid(idx_t to, idx_t from) const {
    if (CannotHaveNull() || from >= to) {
      return true;
    }
    const auto first = from / BITS_PER_VALUE;
    const auto last = (to - 1) / BITS_PER_VALUE;
    const V before = EntryWithValidBits(from % BITS_PER_VALUE);
    const V after = ~EntryWithValidBits((to - 1) % BITS_PER_VALUE + 1);
    if (first == last) {
      return AllValid(validity_mask[first] | before | after);
    }
    V valid = (validity_mask[first] | before) & (validity_mask[last] | after);
    auto entry = first + 1;
    for (; last - entry >= 4; entry += 4) {
      if (!AllValid(valid)) {
        return false;
      }
      valid = validity_mask[entry] & validity_mask[entry + 1] &
              validity_mask[entry + 2] & validity_mask[entry + 3];
    }
    for (; entry != last; ++entry) {
      valid &= validity_mask[entry];
    }
    return AllValid(valid);
  }

  idx_t CountValid(idx_t count) const { return CountValid(0, count); }

  idx_t CountValid(idx_t from, idx_t to) const {
    D_ASSERT(from <= to);
    if (CannotHaveNull() || from == to) {
      return to - from;
    }
    const auto first = from / BITS_PER_VALUE;
    const auto last = (to - 1) / BITS_PER_VALUE;
    const V head =
      validity_mask[first] & ~EntryWithValidBits(from % BITS_PER_VALUE);
    const V until = EntryWithValidBits((to - 1) % BITS_PER_VALUE + 1);
    if (first == last) {
      return static_cast<idx_t>(std::popcount(head & until));
    }
    auto valid = static_cast<idx_t>(std::popcount(head)) +
                 static_cast<idx_t>(std::popcount(validity_mask[last] & until));
    for (auto entry = first + 1; entry != last; ++entry) {
      valid += static_cast<idx_t>(std::popcount(validity_mask[entry]));
    }
    return valid;
  }

  V* GetData() const { return validity_mask; }
  inline void Reset(idx_t target_count_p = STANDARD_VECTOR_SIZE) {
    validity_mask = nullptr;
    if (validity_data && validity_data.use_count() != 1) {
      validity_data.reset();
    }
    capacity = target_count_p;
  }

  static idx_t EntryCount(idx_t count) {
    return ValidityBuffer::EntryCount(count);
  }
  inline V GetValidityEntry(idx_t entry_idx) const {
    if (!validity_mask) {
      return ValidityBuffer::MAX_ENTRY;
    }
    return GetValidityEntryUnsafe(entry_idx);
  }
  V& GetValidityEntryUnsafe(idx_t entry_idx) const {
    return validity_mask[entry_idx];
  }
  static bool AllValid(V entry) {
    // Check if all the tuples that are covered by this entry (usually 64) are
    // valid
    return entry == ValidityBuffer::MAX_ENTRY;
  }
  static bool NoneValid(V entry) { return entry == 0; }
  static bool RowIsValid(const V& entry, const idx_t& idx_in_entry) {
    return entry & (V(1) << V(idx_in_entry));
  }
  static void GetEntryIndex(idx_t row_idx, idx_t& entry_idx,
                            idx_t& idx_in_entry) {
    entry_idx = row_idx / BITS_PER_VALUE;
    idx_in_entry = row_idx % BITS_PER_VALUE;
  }
  //! Get an entry that has first-n bits set as valid and rest set as invalid
  static inline V EntryWithValidBits(idx_t n) {
    if (n == 0) {
      return V(0);
    }
    return ValidityBuffer::MAX_ENTRY >> (BITS_PER_VALUE - n);
  }
  static idx_t SizeInBytes(idx_t n) {
    return (n + BITS_PER_VALUE - 1) / BITS_PER_VALUE;
  }

  //! RowIsValidUnsafe should only be used if CannotHaveNull() is false: it
  //! achieves the same as RowIsValid but skips a not-null check
  inline bool RowIsValidUnsafe(idx_t row_idx) const {
    D_ASSERT(validity_mask);
    idx_t entry_idx, idx_in_entry;
    GetEntryIndex(row_idx, entry_idx, idx_in_entry);
    auto entry = GetValidityEntryUnsafe(entry_idx);
    return RowIsValid(entry, idx_in_entry);
  }

  //! Returns true if a row is valid (i.e. not null), false otherwise
  inline bool RowIsValid(idx_t row_idx) const {
#ifdef DEBUG
    if (row_idx >= capacity) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ValidityMask::RowIsValid - row_idx ", row_idx,
                " is out-of-range for mask with capacity ", capacity));
    }
#endif
    if (!validity_mask) {
      return true;
    }
    return RowIsValidUnsafe(row_idx);
  }

  template<typename FUNC>
  IRS_FORCE_INLINE void ForEachValidRow(idx_t begin, idx_t end,
                                        FUNC&& func) const {
    D_ASSERT(begin % BITS_PER_VALUE == 0);
    for (auto row = begin; row < end;) {
      const auto entry = GetValidityEntry(row / BITS_PER_VALUE);
      const auto start = row;
      const auto next = std::min<idx_t>(start + BITS_PER_VALUE, end);
      if (AllValid(entry)) {
        for (; row < next; row++) {
          func(row);
        }
      } else if (NoneValid(entry)) {
        row = next;
      } else {
        for (; row < next; row++) {
          if (RowIsValid(entry, row - start)) {
            func(row);
          }
        }
      }
    }
  }

  //! Same as SetValid, but skips a null check on validity_mask
  inline void SetValidUnsafe(idx_t row_idx) {
    D_ASSERT(validity_mask);
    idx_t entry_idx, idx_in_entry;
    GetEntryIndex(row_idx, entry_idx, idx_in_entry);
    validity_mask[entry_idx] |= (V(1) << V(idx_in_entry));
  }

  //! Marks the entry at the specified row index as valid (i.e. not-null)
  inline void SetValid(idx_t row_idx) {
#ifdef DEBUG
    if (row_idx >= capacity) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ValidityMask::SetValid - row_idx ", row_idx,
                " is out-of-range for mask with capacity ", capacity));
    }
#endif
    if (!validity_mask) {
      // if CannotHaveNull() we don't need to do anything
      // the row is already valid
      return;
    }
    SetValidUnsafe(row_idx);
  }

  //! Marks the bit at the specified entry as invalid (i.e. null)
  void SetInvalidUnsafe(idx_t entry_idx, idx_t idx_in_entry) {
    D_ASSERT(validity_mask);
    validity_mask[entry_idx] &= ~(V(1) << V(idx_in_entry));
  }

  //! Marks the bit at the specified row index as invalid (i.e. null)
  void SetInvalidUnsafe(idx_t row_idx) {
    idx_t entry_idx, idx_in_entry;
    GetEntryIndex(row_idx, entry_idx, idx_in_entry);
    SetInvalidUnsafe(entry_idx, idx_in_entry);
  }

  //! Marks the entry at the specified row index as invalid (i.e. null)
  inline void SetInvalid(idx_t row_idx) {
#ifdef DEBUG
    if (row_idx >= capacity) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ValidityMask::SetInvalid - row_idx ", row_idx,
                " is out-of-range for mask with capacity ", capacity));
    }
#endif
    if (!validity_mask) {
      Initialize(capacity);
    }
    SetInvalidUnsafe(row_idx);
  }

  //! Mark the entry at the specified index as either valid or invalid (non-null
  //! or null)
  inline void Set(idx_t row_idx, bool valid) {
    if (valid) {
      SetValid(row_idx);
    } else {
      SetInvalid(row_idx);
    }
  }

  //! Ensure the validity mask is writable, allocating space if it is not
  //! initialized
  void EnsureWritable() {
    if (!validity_mask) {
      Initialize();
    }
  }

  //! Marks a range of entries in the validity mask as invalid (null)
  //! This is useful for initialising large masks in parallel.
  inline void SetRangeInvalid(const idx_t count, const idx_t begin_entry,
                              const idx_t end_entry) {
    EnsureWritable();
    if (count == 0) {
      return;
    }
    const auto last_entry_index = ValidityBuffer::EntryCount(count) - 1;
    for (idx_t i = begin_entry; i < std::min(last_entry_index, end_entry);
         i++) {
      validity_mask[i] = 0;
    }
    if (end_entry <= last_entry_index) {
      return;
    }
    const auto last_entry_bits = count % BITS_PER_VALUE;
    validity_mask[last_entry_index] =
      (last_entry_bits == 0)
        ? 0
        : static_cast<V>(ValidityBuffer::MAX_ENTRY << (last_entry_bits));
  }

  //! Marks exactly "count" bits in the validity mask as invalid (null)
  void SetAllInvalid(idx_t count) {
    SetRangeInvalid(count, 0, EntryCount(count));
  }

  //! Marks exactly "count" bits in the validity mask as valid (not null)
  inline void SetAllValid(idx_t count) {
    EnsureWritable();
    if (count == 0) {
      return;
    }
    auto last_entry_index = ValidityBuffer::EntryCount(count) - 1;
    for (idx_t i = 0; i < last_entry_index; i++) {
      validity_mask[i] = ValidityBuffer::MAX_ENTRY;
    }
    auto last_entry_bits = count % BITS_PER_VALUE;
    validity_mask[last_entry_index] |=
      (last_entry_bits == 0)
        ? ValidityBuffer::MAX_ENTRY
        : ~static_cast<V>(ValidityBuffer::MAX_ENTRY << (last_entry_bits));
  }

  inline bool IsMaskSet() const {
    if (validity_mask) {
      return true;
    }
    return false;
  }

  idx_t GetAllocationSize() const {
    if (!validity_mask) {
      return 0;
    }
    return EntryCount(capacity) * sizeof(V);
  }

 public:
  void Initialize(validity_t* validity, idx_t new_capacity) {
    validity_data.reset();
    validity_mask = validity;
    capacity = new_capacity;
  }
  void Initialize(const TemplatedValidityMask& other) {
    validity_mask = other.validity_mask;
    validity_data = other.validity_data;
    capacity = other.capacity;
  }
  inline void Initialize(idx_t count) {
    capacity = count;
    if (!validity_mask && validity_data && validity_data.use_count() == 1 &&
        validity_data->capacity >= count) {
      validity_data->SetAllValid(count);
    } else {
      validity_data = std::make_shared<ValidityBuffer>(count);
    }
    validity_mask = validity_data->owned_data.get();
  }
  void Initialize() { Initialize(capacity); }
  void InitializeInvalid(const idx_t count) {
    capacity = count;
    validity_data = std::make_shared<ValidityBuffer>(count, V(0));
    validity_mask = validity_data->owned_data.get();
  }
  inline void Copy(const TemplatedValidityMask& other, idx_t count) {
    capacity = count;
    if (other.CannotHaveNull()) {
      validity_data = nullptr;
      validity_mask = nullptr;
    } else {
      validity_data =
        std::make_shared<ValidityBuffer>(other.validity_mask, count);
      validity_mask = validity_data->owned_data.get();
    }
  }

 protected:
  V* validity_mask;
  std::shared_ptr<ValidityBuffer> validity_data;
  idx_t capacity;
};

struct ValidityMask : public TemplatedValidityMask<validity_t> {
 public:
  ValidityMask() : TemplatedValidityMask(nullptr, STANDARD_VECTOR_SIZE) {}
  explicit ValidityMask(idx_t capacity) : TemplatedValidityMask(capacity) {}
  explicit ValidityMask(validity_t* ptr, idx_t capacity)
    : TemplatedValidityMask(ptr, capacity) {}
  ValidityMask(const ValidityMask& original, idx_t count)
    : TemplatedValidityMask(original, count) {}

 public:
  void Resize(idx_t new_size);
  idx_t Capacity() const { return capacity; }
  void SliceInPlace(const ValidityMask& other, idx_t target_offset,
                    idx_t source_offset, idx_t count);
  void Slice(const ValidityMask& other, idx_t source_offset, idx_t count);
  void SetInvalidRange(idx_t from, idx_t to);
  void IntersectWith(const ValidityMask& other, idx_t count);
  void CopySel(const ValidityMask& other, const SelectionVector& sel,
               idx_t source_offset, idx_t target_offset, idx_t count);
  void Combine(const ValidityMask& other, idx_t count);
  void Combine(const Vector& other, idx_t count);

  static bool IsAligned(idx_t count) { return count % BITS_PER_VALUE == 0; }
};

//===--------------------------------------------------------------------===//
// ValidityArray
//===--------------------------------------------------------------------===//
struct ValidityArray {
  ValidityArray() {}

  bool CannotHaveNull() const { return !validity_mask; }
  bool CanHaveNull() const { return validity_mask; }

  std::span<bool> Allocate(idx_t count) {
    capacity = count;
    validity_data = irs::MakeTrackedArrayForOverwrite<bool>(count);
    validity_mask = validity_data.get();
    return {validity_mask, count};
  }
  inline void Initialize(idx_t count, bool initial = true) {
    absl::c_fill(Allocate(count), initial);
  }
  void InitializeEmpty(idx_t count) { capacity = count; }

  idx_t Capacity() const { return capacity; }

  //! RowIsValidUnsafe should only be used if CannotHaveNull() is false: it
  //! achieves the same as RowIsValid but skips a not-null check
  bool RowIsValidUnsafe(idx_t row_idx) const {
    D_ASSERT(validity_mask);
    return validity_mask[row_idx];
  }

  //! Returns true if a row is valid (i.e. not null), false otherwise
  inline bool RowIsValid(idx_t row_idx) const {
#ifdef DEBUG
    if (row_idx >= capacity) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ValidityData::RowIsValid - row_idx ", row_idx,
                " is out-of-range for mask with capacity ", capacity));
    }
#endif
    if (!validity_mask) {
      return true;
    }
    return RowIsValidUnsafe(row_idx);
  }

  //! Same as SetValid, but skips a null check on validity_mask
  void SetValidUnsafe(idx_t row_idx) {
    D_ASSERT(validity_mask);
    validity_mask[row_idx] = true;
  }

  //! Marks the entry at the specified row index as valid (i.e. not-null)
  inline void SetValid(idx_t row_idx) {
#ifdef DEBUG
    if (row_idx >= capacity) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ValidityData::SetValid - row_idx ", row_idx,
                " is out-of-range for mask with capacity ", capacity));
    }
#endif
    if (!validity_mask) {
      // if CannotHaveNull() we don't need to do anything
      // the row is already valid
      return;
    }

    SetValidUnsafe(row_idx);
  }

  inline void Pack(ValidityMask& mask, const idx_t count) const {
    if (CannotHaveNull()) {
      mask.Reset(count);
      return;
    }
    mask.Initialize(count);
    VisitWords(
      0, count,
      [bits = mask.GetData()](const idx_t word_idx, const validity_t word) {
        bits[word_idx] = word;
      });
  }

  template<typename OP>
  void VisitWords(const idx_t begin, const idx_t end, OP&& operation) const {
    static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
    D_ASSERT(begin % BITS == 0);
    for (idx_t row = begin; row < end; row += BITS) {
      const auto bits = std::min(BITS, end - row);
      validity_t word = 0;
      for (idx_t bit = 0; bit < bits; ++bit) {
        word |= validity_t{validity_mask[row + bit]} << bit;
      }
      operation(row / BITS, word);
    }
  }

 private:
  bool* validity_mask = nullptr;
  irs::TrackedArray<bool> validity_data;
  idx_t capacity = 0;
};

}  // namespace duckdb
