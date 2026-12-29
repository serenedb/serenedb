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

#include <memory>
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

class VectorBuffer;

struct SelectionData {
  explicit SelectionData(idx_t count);
  // Out-of-line destructor: prevents GCC IPA-ICF from folding
  // _Sp_counted_ptr_inplace<SelectionData>::_M_dispose with the
  // corresponding instantiation for TemplatedValidityData, which produces
  // a spurious -Warray-bounds with g++ >= 14.
  ~SelectionData();

  AllocatedData owned_data;
};

struct SelectionVector {
  SelectionVector() : sel_vector(nullptr), capacity(0) {}
  explicit SelectionVector(sel_t* sel, idx_t capacity) {
    Initialize(sel, capacity);
  }
  explicit SelectionVector(idx_t count) { Initialize(count); }
  SelectionVector(idx_t start, idx_t count) {
    Initialize(std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
    for (idx_t i = 0; i < count; i++) {
      set_index(i, start + i);
    }
  }
  SelectionVector(const SelectionVector& sel_vector) { Initialize(sel_vector); }
  SelectionVector(SelectionVector&& other) noexcept
    : sel_vector(other.sel_vector),
      selection_data(std::move(other.selection_data)),
      capacity(other.capacity) {
    other.sel_vector = nullptr;
  }
  explicit SelectionVector(std::shared_ptr<SelectionData>&& data) {
    Initialize(std::move(data));
  }
  SelectionVector& operator=(SelectionVector&& other) noexcept {
    sel_vector = other.sel_vector;
    other.sel_vector = nullptr;
    selection_data = std::move(other.selection_data);
    capacity = other.capacity;
    return *this;
  }

 public:
  //! Generate an incremental selection vector with start "start" going up to
  //! "count"
  static SelectionVector Incremental(idx_t start, idx_t count) {
    SelectionVector result(std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
    for (idx_t i = 0; i < count; i++) {
      result.set_index(i, start + i);
    }
    return result;
  }
  //! Generate an incremental selection vector with start "0" going up to
  //! "count"
  static SelectionVector Incremental(idx_t count) {
    return Incremental(0ULL, count);
  }
  static idx_t Inverted(const SelectionVector& src, SelectionVector& dst,
                        idx_t source_size, idx_t count) {
    idx_t src_idx = 0;
    idx_t dst_idx = 0;
    for (idx_t i = 0; i < count; i++) {
      if (src_idx < source_size && src.get_index(src_idx) == i) {
        src_idx++;
        // This index is selected by 'src', skip it in 'dst'
        continue;
      }
      // This index does not exist in 'src', add it to the selection of 'dst'
      dst.set_index(dst_idx++, i);
    }
    return dst_idx;
  }

  void Initialize(sel_t* sel, idx_t capacity_p) {
#ifdef DEBUG
    D_ASSERT(sel || capacity_p == 0);
    if (sel && capacity_p > 0) {
      (void)sel[capacity_p - 1];
    }
#endif
    selection_data.reset();
    sel_vector = sel;
    capacity = capacity_p;
  }
  void Initialize(idx_t count = STANDARD_VECTOR_SIZE) {
    selection_data = std::make_shared<SelectionData>(count);
    sel_vector = reinterpret_cast<sel_t*>(selection_data->owned_data.get());
    capacity = count;
  }
  void Initialize(std::shared_ptr<SelectionData> data) {
    selection_data = std::move(data);
    if (selection_data) {
      sel_vector = reinterpret_cast<sel_t*>(selection_data->owned_data.get());
      capacity = selection_data->owned_data.GetSize() / sizeof(sel_t);
    } else {
      sel_vector = nullptr;
      capacity = 0ULL;
    }
  }
  void Initialize(const SelectionVector& other) {
    selection_data = other.selection_data;
    sel_vector = other.sel_vector;
    capacity = other.capacity;
  }

  inline void set_index(idx_t idx,
                        idx_t loc) {  // NOLINT: allow casing for legacy reasons
    D_ASSERT(idx < capacity);
    sel_vector[idx] = UnsafeNumericCast<sel_t>(loc);
  }
  //! Writes loc at position count and advances count only if keep is set,
  //! without a branch
  inline void AppendIf(idx_t& count, idx_t loc, bool keep) {
    set_index(count, loc);
    count += keep;
  }
  inline void swap(idx_t i,
                   idx_t j) {  // NOLINT: allow casing for legacy reasons
    D_ASSERT(i < capacity && j < capacity);
    sel_t tmp = sel_vector[i];
    sel_vector[i] = sel_vector[j];
    sel_vector[j] = tmp;
  }
  inline idx_t get_index(
    idx_t idx) const {  // NOLINT: allow casing for legacy reasons
    return sel_vector ? get_index_unsafe(idx) : idx;
  }
  inline idx_t get_index_unsafe(
    idx_t idx) const {  // NOLINT: allow casing for legacy reasons
    D_ASSERT(idx < capacity);
    return sel_vector[idx];
  }
  sel_t* data() {  // NOLINT: allow casing for legacy reasons
    return sel_vector;
  }
  const sel_t* data() const {  // NOLINT: allow casing for legacy reasons
    return sel_vector;
  }
  const std::shared_ptr<SelectionData>&
  sel_data() {  // NOLINT: allow casing for legacy reasons
    return selection_data;
  }
  idx_t Capacity() const { return capacity; }
  std::shared_ptr<SelectionData> Slice(const SelectionVector& sel, idx_t count,
                                       idx_t offset = 0) const;
  idx_t SliceInPlace(const SelectionVector& sel, idx_t count);
  idx_t SelectMask(const uint64_t* mask, idx_t count,
                   const SelectionVector* sel = nullptr);

  inline const sel_t& operator[](idx_t index) const {
    D_ASSERT(index < capacity);
    return sel_vector[index];
  }
  inline sel_t& operator[](idx_t index) {
    D_ASSERT(index < capacity);
    return sel_vector[index];
  }
  inline bool IsSet() const { return sel_vector; }
  void Verify(idx_t count, idx_t vector_size) const;
  void Sort(idx_t count);
  idx_t GetAllocationSize() const;

  //! Select stable i + offset positions from optionally mapped matches; return
  //! the true count. Outputs need count entries, including scratch; all buffers
  //! must be disjoint.
  static idx_t SelectFromBoolean(const bool* matches,
                                 optional_ptr<const SelectionVector> match_sel,
                                 idx_t count, std::span<sel_t> true_sel,
                                 std::span<sel_t> false_sel = {},
                                 idx_t offset = 0);

 private:
  sel_t* sel_vector;
  std::shared_ptr<SelectionData> selection_data;
  idx_t capacity;
};

template<typename T>
std::span<const T> RowsInOrder(const T* __restrict values,
                               const sel_t* __restrict rows, idx_t begin,
                               idx_t count, T* __restrict room) {
  if (!rows) {
    return {values + begin, count};
  }
  for (idx_t row = 0; row != count; ++row) {
    room[row] = values[rows[begin + row]];
  }
  return {room, count};
}

}  // namespace duckdb
