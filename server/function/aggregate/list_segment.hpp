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

#include <span>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct ListSegment {
  constexpr static const uint16_t INITIAL_CAPACITY = 4;

  uint16_t count;
  uint16_t capacity;
  ListSegment* next;
};

template<typename T>
idx_t GetValuesOffset(uint16_t capacity) {
  return sizeof(ListSegment) +
         AlignValue<idx_t, alignof(T)>(capacity * sizeof(bool));
}

template<typename T>
const T* GetPrimitiveData(const ListSegment* segment) {
  const auto values =
    const_data_ptr_cast(segment) + GetValuesOffset<T>(segment->capacity);
  D_ASSERT(cast_pointer_to_uint64(values) % alignof(T) == 0);
  return reinterpret_cast<const T*>(values);
}

struct LinkedList {
  LinkedList()
    : total_capacity(0), first_segment(nullptr), last_segment(nullptr) {}
  LinkedList(idx_t total_capacity_p, ListSegment* first_segment_p,
             ListSegment* last_segment_p)
    : total_capacity(total_capacity_p),
      first_segment(first_segment_p),
      last_segment(last_segment_p) {}

  idx_t total_capacity;
  ListSegment* first_segment;
  ListSegment* last_segment;
};

struct ListSegmentScanState {
  //! The current segment
  const ListSegment* segment = nullptr;
  //! The offset of the next row to be scanned within the current segment
  idx_t offset = 0;
  //! The scan states for the children of the current segment (if any)
  //! These are (re-)initialized by the scan whenever it moves to a new segment
  std::vector<ListSegmentScanState> children;
};

// forward declarations
struct ListSegmentFunctions;
using create_segment_t = ListSegment* (*)(const ListSegmentFunctions& functions,
                                          ArenaAllocator& allocator,
                                          uint16_t capacity);
using write_data_to_segment_t =
  void (*)(const ListSegmentFunctions& functions, ArenaAllocator& allocator,
           ListSegment* segment, RecursiveUnifiedVectorFormat& input_data,
           idx_t offset, idx_t count);
//! Scans up to "count" rows from the state's current position into the result
//! vector at result_offset, advancing the state - returns the number of rows
//! scanned (less than "count" only if the scan is exhausted)
using scan_data_t = idx_t (*)(const ListSegmentFunctions& functions,
                              ListSegmentScanState& state, idx_t count,
                              Vector& result, idx_t result_offset);
using nested_bytes_t = idx_t (*)(const ListSegmentFunctions& functions,
                                 const ListSegment* segment);

struct ListSegmentFunctions {
  create_segment_t create_segment;
  write_data_to_segment_t write_data;
  scan_data_t scan_data;
  nested_bytes_t nested_bytes = nullptr;
  idx_t value_bytes = 0;
  uint16_t initial_capacity = ListSegment::INITIAL_CAPACITY;

  std::vector<ListSegmentFunctions> child_functions;

  //! Append "count" rows of input_data (starting at "offset") to the linked
  //! list
  void AppendRows(ArenaAllocator& allocator, LinkedList& linked_list,
                  RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                  idx_t count) const;
  //! Append all rows of the given list entry (indexing into child_data) to the
  //! linked list
  void AppendListEntry(ArenaAllocator& allocator, LinkedList& linked_list,
                       RecursiveUnifiedVectorFormat& child_data,
                       const list_entry_t& list_entry) const;
  void BuildListVector(const LinkedList& linked_list, Vector& result,
                       idx_t total_count) const;

  idx_t NestedBytes(const LinkedList& linked_list) const;

  void InitializeScan(const LinkedList& linked_list,
                      ListSegmentScanState& state) const;
  //! Scans up to STANDARD_VECTOR_SIZE rows into the (freshly initialized)
  //! result vector, returning the number of rows scanned - 0 when the scan is
  //! exhausted
  idx_t Scan(ListSegmentScanState& state, Vector& result) const {
    return scan_data(*this, state, STANDARD_VECTOR_SIZE, result, 0);
  }

  //! Build a LIST result vector from a set of linked lists - one per row,
  //! written at rows [offset, offset + count). Rows with an empty linked list
  //! (total_capacity == 0) are set to NULL, or to an empty list.
  void BuildLists(std::span<const LinkedList> linked_lists, Vector& result,
                  idx_t offset, bool empty_is_null = true) const;
};

void GetSegmentDataFunctions(ListSegmentFunctions& functions,
                             const LogicalType& type);

}  // namespace duckdb
