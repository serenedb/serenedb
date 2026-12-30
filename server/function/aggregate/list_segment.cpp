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

#include "server/function/aggregate/list_segment.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

constexpr idx_t MAX_SEGMENT_CAPACITY = std::numeric_limits<uint16_t>::max();

//===--------------------------------------------------------------------===//
// Layout
//===--------------------------------------------------------------------===//
template<typename T, typename Segment>
auto* At(Segment* segment, idx_t offset) {
  D_ASSERT((cast_pointer_to_uint64(segment) + offset) % alignof(T) == 0);
  if constexpr (std::is_const_v<Segment>) {
    return reinterpret_cast<const T*>(const_data_ptr_cast(segment) + offset);
  } else {
    return reinterpret_cast<T*>(data_ptr_cast(segment) + offset);
  }
}

template<typename Segment>
auto* NullMaskOf(Segment* segment) {
  return At<bool>(segment, sizeof(ListSegment));
}

template<typename Segment>
auto* CharsOf(Segment* segment) {
  return At<char>(segment, sizeof(ListSegment));
}

template<typename T, typename Segment>
auto* ValuesOf(Segment* segment) {
  return At<T>(segment, GetValuesOffset<T>(segment->capacity));
}

//! The linked list of the children stands behind the lengths of lists and
//! strings. Arrays store no lengths, all of them are the same
template<bool HasLengths>
idx_t ChildListOffset(uint16_t capacity) {
  if constexpr (HasLengths) {
    return GetValuesOffset<uint64_t>(capacity) + capacity * sizeof(uint64_t);
  } else {
    return GetValuesOffset<LinkedList>(capacity);
  }
}

template<bool HasLengths, typename Segment>
auto* ChildListOf(Segment* segment) {
  return At<data_t>(segment, ChildListOffset<HasLengths>(segment->capacity));
}

//===--------------------------------------------------------------------===//
// Create
//===--------------------------------------------------------------------===//
ListSegment* NewSegment(ArenaAllocator& allocator, idx_t size,
                        uint16_t capacity) {
  auto* segment =
    reinterpret_cast<ListSegment*>(allocator.Allocate(AlignValue(size)));
  segment->capacity = capacity;
  segment->count = 0;
  segment->next = nullptr;
  return segment;
}

template<typename T>
ListSegment* CreatePrimitives(const ListSegmentFunctions&,
                              ArenaAllocator& allocator, uint16_t capacity) {
  return NewSegment(
    allocator, GetValuesOffset<T>(capacity) + capacity * sizeof(T), capacity);
}

ListSegment* CreateChars(const ListSegmentFunctions&, ArenaAllocator& allocator,
                         uint16_t capacity) {
  return NewSegment(allocator, sizeof(ListSegment) + capacity, capacity);
}

template<bool HasLengths>
ListSegment* CreateLists(const ListSegmentFunctions&, ArenaAllocator& allocator,
                         uint16_t capacity) {
  auto* segment = NewSegment(
    allocator, ChildListOffset<HasLengths>(capacity) + sizeof(LinkedList),
    capacity);
  Store<LinkedList>(LinkedList(), ChildListOf<HasLengths>(segment));
  return segment;
}

ListSegment* CreateStructs(const ListSegmentFunctions& functions,
                           ArenaAllocator& allocator, uint16_t capacity) {
  const auto child_count = functions.child_functions.size();
  auto* segment = NewSegment(allocator,
                             GetValuesOffset<ListSegment*>(capacity) +
                               child_count * sizeof(ListSegment*),
                             capacity);
  // create a child ListSegment with exactly the same capacity for each child
  // vector
  auto* const child_segments = ValuesOf<ListSegment*>(segment);
  for (idx_t i = 0; i < child_count; i++) {
    const auto& child = functions.child_functions[i];
    Store<ListSegment*>(child.create_segment(child, allocator, capacity),
                        data_ptr_cast(child_segments + i));
  }
  return segment;
}

bool HasRoom(const LinkedList& linked_list) {
  const auto* last = linked_list.last_segment;
  return last && last->count < last->capacity;
}

ListSegment* AddSegment(const ListSegmentFunctions& functions,
                        ArenaAllocator& allocator, LinkedList& linked_list,
                        idx_t expected_values) {
  static constexpr idx_t MAX_GROWN_CAPACITY = 32768;
  auto* last = linked_list.last_segment;
  const auto grown = last
                       ? std::min(idx_t(last->capacity) * 2, MAX_GROWN_CAPACITY)
                       : idx_t(functions.initial_capacity);
  const auto capacity =
    std::max(grown, std::min(expected_values, MAX_SEGMENT_CAPACITY));
  auto* segment =
    functions.create_segment(functions, allocator, uint16_t(capacity));
  (last ? last->next : linked_list.first_segment) = segment;
  linked_list.last_segment = segment;
  return segment;
}

//===--------------------------------------------------------------------===//
// Append
//===--------------------------------------------------------------------===//
//! Writes the NULL mask and calls write(input row, segment row, valid) per row
template<typename Write>
IRS_FORCE_INLINE void WriteRows(ListSegment* segment,
                                const UnifiedVectorFormat& input, idx_t offset,
                                idx_t count, Write&& write) {
  auto* const null_mask = NullMaskOf(segment);
  const idx_t first = segment->count;
  for (idx_t i = 0; i < count; i++) {
    const auto source = input.sel->get_index(offset + i);
    const bool valid = input.validity.RowIsValid(source);
    null_mask[first + i] = !valid;
    write(source, first + i, valid);
  }
}

template<typename T>
void WritePrimitives(const ListSegmentFunctions&, ArenaAllocator&,
                     ListSegment* segment,
                     RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                     idx_t count) {
  auto* const values = ValuesOf<T>(segment);
  const auto* const input = UnifiedVectorFormat::GetData<T>(input_data.unified);
  WriteRows(segment, input_data.unified, offset, count,
            [&](idx_t source, idx_t target, bool valid) IRS_FORCE_INLINE {
              if (valid) {
                Store<T>(input[source], data_ptr_cast(values + target));
              }
            });
}

void WriteStrings(const ListSegmentFunctions& functions,
                  ArenaAllocator& allocator, ListSegment* segment,
                  RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                  idx_t count) {
  auto* const lengths = ValuesOf<uint64_t>(segment);
  const auto* const strings =
    UnifiedVectorFormat::GetData<string_t>(input_data.unified);
  const auto expected_bytes = [&](idx_t from, idx_t written) {
    idx_t bytes = 0;
    for (idx_t i = from; i < count && bytes < MAX_SEGMENT_CAPACITY + written;
         i++) {
      const auto idx = input_data.unified.sel->get_index(offset + i);
      if (input_data.unified.validity.RowIsValid(idx)) {
        bytes += strings[idx].GetSize();
      }
    }
    return bytes - written;
  };

  // load the linked list of child segments once, and store it back after
  // writing all strings
  auto* const child_list = ChildListOf<true>(segment);
  auto child_segments = Load<LinkedList>(child_list);
  WriteRows(
    segment, input_data.unified, offset, count,
    [&](idx_t source, idx_t target, bool valid) IRS_FORCE_INLINE {
      // we can reconstruct the offset from the length
      const idx_t length = valid ? strings[source].GetSize() : 0;
      Store<uint64_t>(length, data_ptr_cast(lengths + target));
      if (!valid) {
        return;
      }
      // write the characters to the linked list of child segments
      const auto* const data = strings[source].GetData();
      idx_t written = 0;
      while (written < length) {
        auto* const chars =
          HasRoom(child_segments)
            ? child_segments.last_segment
            : AddSegment(functions.child_functions.back(), allocator,
                         child_segments,
                         expected_bytes(target - segment->count, written));
        const auto copy_count =
          std::min<idx_t>(length - written, chars->capacity - chars->count);
        memcpy(CharsOf(chars) + chars->count, data + written, copy_count);
        written += copy_count;
        chars->count += copy_count;
      }
      child_segments.total_capacity += length;
    });
  // store the updated linked list
  Store<LinkedList>(child_segments, child_list);
}

void WriteLists(const ListSegmentFunctions& functions,
                ArenaAllocator& allocator, ListSegment* segment,
                RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                idx_t count) {
  auto* const lengths = ValuesOf<uint64_t>(segment);
  const auto* const lists =
    UnifiedVectorFormat::GetData<list_entry_t>(input_data.unified);

  D_ASSERT(functions.child_functions.size() == 1);
  // load the linked list of child segments once, and store it back after
  // writing all lists
  auto* const child_list = ChildListOf<true>(segment);
  auto child_segments = Load<LinkedList>(child_list);
  WriteRows(segment, input_data.unified, offset, count,
            [&](idx_t source, idx_t target, bool valid) IRS_FORCE_INLINE {
              const auto list = valid ? lists[source] : list_entry_t(0, 0);
              if (valid) {
                functions.child_functions[0].AppendRows(
                  allocator, child_segments, input_data.children.back(),
                  list.offset, list.length);
              }
              Store<uint64_t>(list.length, data_ptr_cast(lengths + target));
            });
  // store the updated linked list
  Store<LinkedList>(child_segments, child_list);
}

void WriteArrays(const ListSegmentFunctions& functions,
                 ArenaAllocator& allocator, ListSegment* segment,
                 RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                 idx_t count) {
  const auto array_size = ArrayType::GetSize(input_data.logical_type);

  D_ASSERT(functions.child_functions.size() == 1);
  // load the linked list of child segments once, and store it back after
  // writing all arrays
  auto* const child_list = ChildListOf<false>(segment);
  auto child_segments = Load<LinkedList>(child_list);
  WriteRows(segment, input_data.unified, offset, count,
            [&](idx_t source, idx_t, bool) IRS_FORCE_INLINE {
              // Arrays require there to be values in the child even when the
              // entry is NULL.
              functions.child_functions[0].AppendRows(
                allocator, child_segments, input_data.children.back(),
                source * array_size, array_size);
            });
  // store the updated linked list
  Store<LinkedList>(child_segments, child_list);
}

void WriteStructs(const ListSegmentFunctions& functions,
                  ArenaAllocator& allocator, ListSegment* segment,
                  RecursiveUnifiedVectorFormat& input_data, idx_t offset,
                  idx_t count) {
  WriteRows(segment, input_data.unified, offset, count,
            [](idx_t, idx_t, bool) IRS_FORCE_INLINE {});

  // write the data of each of the children of the struct
  D_ASSERT(input_data.children.size() == functions.child_functions.size());
  auto* const child_segments = ValuesOf<ListSegment*>(segment);
  for (idx_t i = 0; i < input_data.children.size(); i++) {
    auto* const child_segment =
      Load<ListSegment*>(data_ptr_cast(child_segments + i));
    const auto& child = functions.child_functions[i];
    child.write_data(child, allocator, child_segment, input_data.children[i],
                     offset, count);
    child_segment->count += count;
  }
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
//! Calls scan(segment, rows, row of the result) for every segment that has rows
//! left to read, until it read 'count' rows
template<typename Scan>
IRS_FORCE_INLINE idx_t ScanSegments(ListSegmentScanState& state, idx_t count,
                                    idx_t result_offset, Scan&& scan) {
  idx_t total_read = 0;
  while (total_read < count && state.segment) {
    const auto* const segment = state.segment;
    const auto read_count =
      std::min<idx_t>(count - total_read, segment->count - state.offset);
    scan(segment, read_count, result_offset + total_read);
    total_read += read_count;
    state.offset += read_count;
    if (state.offset == segment->count) {
      state.segment = segment->next;
      state.offset = 0;
      state.children.clear();
    }
  }
  return total_read;
}

//! The state of the children, at their start when the segment is entered
template<bool HasLengths>
ListSegmentScanState& ChildStateOf(ListSegmentScanState& state) {
  if (state.children.empty()) {
    state.children.emplace_back().segment =
      Load<LinkedList>(ChildListOf<HasLengths>(state.segment)).first_segment;
  }
  return state.children.back();
}

IRS_FORCE_INLINE void ScanNulls(const ListSegmentScanState& state, idx_t count,
                                ValidityMask& validity, idx_t target) {
  const auto* const null_mask = NullMaskOf(state.segment) + state.offset;
  for (idx_t i = 0; i < count; i++) {
    if (null_mask[i]) {
      validity.SetInvalid(target + i);
    }
  }
}

template<typename T>
idx_t ScanPrimitives(const ListSegmentFunctions&, ListSegmentScanState& state,
                     idx_t count, Vector& result, idx_t result_offset) {
  auto& validity = FlatVector::ValidityMutable(result);
  auto* const result_data = FlatVector::GetDataMutable<T>(result);
  return ScanSegments(
    state, count, result_offset,
    [&](const ListSegment* segment, idx_t read_count, idx_t target)
      IRS_FORCE_INLINE {
        const auto* const null_mask = NullMaskOf(segment) + state.offset;
        const auto* const values = ValuesOf<T>(segment) + state.offset;
        for (idx_t i = 0; i < read_count; i++) {
          if (null_mask[i]) {
            validity.SetInvalid(target + i);
          } else {
            result_data[target + i] = Load<T>(const_data_ptr_cast(values + i));
          }
        }
      });
}

idx_t ScanStrings(const ListSegmentFunctions&, ListSegmentScanState& state,
                  idx_t count, Vector& result, idx_t result_offset) {
  auto& validity = FlatVector::ValidityMutable(result);
  auto* const result_data = FlatVector::GetDataMutable<string_t>(result);
  return ScanSegments(
    state, count, result_offset,
    [&](const ListSegment* segment, idx_t read_count,
        idx_t target) IRS_FORCE_INLINE {
      auto& chars = ChildStateOf<true>(state);
      const auto advance = [&](idx_t size) IRS_FORCE_INLINE {
        chars.offset += size;
        D_ASSERT(chars.offset <= chars.segment->capacity);
        if (chars.offset == chars.segment->capacity) {
          chars.segment = chars.segment->next;
          chars.offset = 0;
        }
      };
      const auto* const null_mask = NullMaskOf(segment) + state.offset;
      const auto* const lengths = ValuesOf<uint64_t>(segment) + state.offset;
      for (idx_t i = 0; i < read_count; i++) {
        if (null_mask[i]) {
          validity.SetInvalid(target + i);
          continue;
        }
        auto& value = result_data[target + i];
        const auto length = Load<uint64_t>(const_data_ptr_cast(lengths + i));
        if (chars.segment && chars.offset + length <= chars.segment->capacity) {
          // the string fits in the current segment - reference it directly
          // instead of copying
          value = string_t(CharsOf(chars.segment) + chars.offset,
                           NumericCast<uint32_t>(length));
          advance(length);
          continue;
        }
        // allocate an empty string for the given size
        value = StringVector::EmptyString(result, length);
        auto* const data = value.GetDataWriteable();
        idx_t copied = 0;
        while (copied < length) {
          if (!chars.segment) {
            throw InternalException("Insufficient data to read string");
          }
          const auto size = std::min<idx_t>(
            length - copied, chars.segment->capacity - chars.offset);
          memcpy(data + copied, CharsOf(chars.segment) + chars.offset, size);
          copied += size;
          advance(size);
        }
        value.Finalize();
      }
    });
}

idx_t ScanLists(const ListSegmentFunctions& functions,
                ListSegmentScanState& state, idx_t count, Vector& result,
                idx_t result_offset) {
  auto& validity = FlatVector::ValidityMutable(result);
  auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);

  D_ASSERT(functions.child_functions.size() == 1);
  const auto& child = functions.child_functions[0];
  return ScanSegments(
    state, count, result_offset,
    [&](const ListSegment* segment, idx_t read_count, idx_t target)
      IRS_FORCE_INLINE {
        auto& child_state = ChildStateOf<true>(state);
        // get the starting offset in the result child vector
        const idx_t first_child =
          target ? lists[target - 1].offset + lists[target - 1].length : 0;
        idx_t offset = first_child;

        // set length and offsets
        const auto* const null_mask = NullMaskOf(segment) + state.offset;
        const auto* const lengths = ValuesOf<uint64_t>(segment) + state.offset;
        for (idx_t i = 0; i < read_count; i++) {
          if (null_mask[i]) {
            validity.SetInvalid(target + i);
          }
          const auto length = Load<uint64_t>(const_data_ptr_cast(lengths + i));
          lists[target + i] = list_entry_t(offset, length);
          offset += length;
        }

        // recurse into the linked list of child values
        ListVector::Reserve(result, offset);
        const auto child_read =
          child.scan_data(child, child_state, offset - first_child,
                          ListVector::GetChildMutable(result), first_child);
        if (child_read != offset - first_child) {
          throw InternalException(
            "Insufficient data in linked list to read list entries");
        }
        ListVector::SetListSize(result, offset);
      });
}

idx_t ScanArrays(const ListSegmentFunctions& functions,
                 ListSegmentScanState& state, idx_t count, Vector& result,
                 idx_t result_offset) {
  auto& validity = FlatVector::ValidityMutable(result);
  auto& child_vector = ArrayVector::GetChildMutable(result);
  const auto array_size = ArrayType::GetSize(result.GetType());

  D_ASSERT(functions.child_functions.size() == 1);
  const auto& child = functions.child_functions[0];
  return ScanSegments(state, count, result_offset,
                      [&](const ListSegment*, idx_t read_count, idx_t target)
                        IRS_FORCE_INLINE {
                          ScanNulls(state, read_count, validity, target);
                          child.scan_data(child, ChildStateOf<false>(state),
                                          read_count * array_size, child_vector,
                                          target * array_size);
                        });
}

idx_t ScanStructs(const ListSegmentFunctions& functions,
                  ListSegmentScanState& state, idx_t count, Vector& result,
                  idx_t result_offset) {
  auto& validity = FlatVector::ValidityMutable(result);
  auto& children = StructVector::GetEntries(result);
  D_ASSERT(children.size() == functions.child_functions.size());
  return ScanSegments(
    state, count, result_offset,
    [&](const ListSegment* segment, idx_t read_count, idx_t target)
      IRS_FORCE_INLINE {
        if (state.children.empty()) {
          // entering this segment - point the child states at the segment's
          // child segments
          const auto* const child_segments = ValuesOf<ListSegment*>(segment);
          state.children.resize(children.size());
          for (idx_t i = 0; i < children.size(); i++) {
            state.children[i].segment =
              Load<ListSegment*>(const_data_ptr_cast(child_segments + i));
          }
        }
        ScanNulls(state, read_count, validity, target);
        // the child segments are aligned with the parent segment, so they
        // advance in lockstep
        for (idx_t i = 0; i < children.size(); i++) {
          const auto& child = functions.child_functions[i];
          child.scan_data(child, state.children[i], read_count, children[i],
                          target);
        }
      });
}

template<bool HasLengths>
idx_t NestedBytesOfLists(const ListSegmentFunctions& functions,
                         const ListSegment* segment) {
  const auto& child = functions.child_functions[0];
  const auto children = Load<LinkedList>(ChildListOf<HasLengths>(segment));
  return children.total_capacity * child.value_bytes +
         child.NestedBytes(children);
}

idx_t NestedBytesOfStructs(const ListSegmentFunctions& functions,
                           const ListSegment* segment) {
  idx_t bytes = 0;
  const auto* const child_segments = ValuesOf<ListSegment*>(segment);
  for (idx_t i = 0; i < functions.child_functions.size(); i++) {
    const auto& child = functions.child_functions[i];
    if (child.nested_bytes) {
      bytes += child.nested_bytes(
        child, Load<ListSegment*>(const_data_ptr_cast(child_segments + i)));
    }
  }
  return bytes;
}

}  // namespace

void ListSegmentFunctions::AppendRows(ArenaAllocator& allocator,
                                      LinkedList& linked_list,
                                      RecursiveUnifiedVectorFormat& input_data,
                                      idx_t offset, idx_t count) const {
  auto& write_data_to_segment = *this;
  idx_t appended = 0;
  while (appended < count) {
    // write into the last segment, filling it up to its capacity before moving
    // to a new one
    auto segment = HasRoom(linked_list)
                     ? linked_list.last_segment
                     : AddSegment(write_data_to_segment, allocator, linked_list,
                                  count - appended);
    auto append_count =
      std::min<idx_t>(count - appended, segment->capacity - segment->count);
    write_data_to_segment.write_data(write_data_to_segment, allocator, segment,
                                     input_data, offset + appended,
                                     append_count);

    segment->count = NumericCast<uint16_t>(segment->count + append_count);
    linked_list.total_capacity += append_count;
    appended += append_count;
  }
}

void ListSegmentFunctions::AppendListEntry(
  ArenaAllocator& allocator, LinkedList& linked_list,
  RecursiveUnifiedVectorFormat& child_data,
  const list_entry_t& list_entry) const {
  allocator.AlignNext();
  AppendRows(allocator, linked_list, child_data, list_entry.offset,
             list_entry.length);
}

idx_t ListSegmentFunctions::NestedBytes(const LinkedList& linked_list) const {
  idx_t bytes = 0;
  if (nested_bytes) {
    for (const auto* segment = linked_list.first_segment; segment;
         segment = segment->next) {
      bytes += nested_bytes(*this, segment);
    }
  }
  return bytes;
}

void ListSegmentFunctions::InitializeScan(const LinkedList& linked_list,
                                          ListSegmentScanState& state) const {
  state.segment = linked_list.first_segment;
  state.offset = 0;
  state.children.clear();
}

void ListSegmentFunctions::BuildListVector(const LinkedList& linked_list,
                                           Vector& result,
                                           idx_t total_count) const {
  ListSegmentScanState state;
  InitializeScan(linked_list, state);
  scan_data(*this, state, std::numeric_limits<idx_t>::max(), result,
            total_count);
}

void ListSegmentFunctions::BuildLists(std::span<const LinkedList> linked_lists,
                                      Vector& result, idx_t offset) const {
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
  const idx_t count = linked_lists.size();

  auto& mask = FlatVector::ValidityMutable(result);
  auto result_data = FlatVector::ScatterWriter<list_entry_t>(result);
  idx_t total_len = ListVector::GetListSize(result);

  // first iterate over all entries and set up the list entries, and get the
  // newly required total length
  for (idx_t i = 0; i < count; i++) {
    auto& linked_list = linked_lists[i];
    const auto rid = offset + i;
    result_data[rid].offset = total_len;
    if (linked_list.total_capacity == 0) {
      // empty linked list - set the result row to NULL
      mask.SetInvalid(rid);
      result_data[rid].length = 0;
      continue;
    }
    result_data[rid].length = linked_list.total_capacity;
    total_len += linked_list.total_capacity;
  }

  // reserve capacity, then iterate over all entries again and copy over the
  // data to the child vector
  ListVector::Reserve(result, total_len);
  auto& result_child = ListVector::GetChildMutable(result);
  for (idx_t i = 0; i < count; i++) {
    auto& linked_list = linked_lists[i];
    if (linked_list.total_capacity == 0) {
      continue;
    }
    BuildListVector(linked_list, result_child, result_data[offset + i].offset);
  }

  ListVector::SetListSize(result, total_len);
  FlatVector::SetSize(result, offset + count);
}

//===--------------------------------------------------------------------===//
// Functions
//===--------------------------------------------------------------------===//
namespace {

template<typename T>
void SegmentPrimitiveFunction(ListSegmentFunctions& functions) {
  functions.create_segment = CreatePrimitives<T>;
  functions.write_data = WritePrimitives<T>;
  functions.scan_data = ScanPrimitives<T>;
  functions.value_bytes = sizeof(T);
  if constexpr (sizeof(T) == 1) {
    functions.initial_capacity = 8;
  }
}

void GetVariableSizeFunctions(ListSegmentFunctions& functions,
                              const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::BIT:
      SegmentPrimitiveFunction<bool>(functions);
      break;
    case PhysicalType::VARCHAR: {
      functions.create_segment = CreateLists<true>;
      functions.write_data = WriteStrings;
      functions.scan_data = ScanStrings;
      functions.nested_bytes = NestedBytesOfLists<true>;
      functions.value_bytes = sizeof(string_t);

      auto& child_function = functions.child_functions.emplace_back();
      child_function.create_segment = CreateChars;
      child_function.write_data = nullptr;
      child_function.scan_data = nullptr;
      child_function.value_bytes = 1;
      child_function.initial_capacity = 16;
      break;
    }
    case PhysicalType::LIST: {
      functions.create_segment = CreateLists<true>;
      functions.write_data = WriteLists;
      functions.scan_data = ScanLists;
      functions.nested_bytes = NestedBytesOfLists<true>;
      functions.value_bytes = sizeof(list_entry_t);

      // recurse
      functions.child_functions.emplace_back();
      GetSegmentDataFunctions(functions.child_functions.back(),
                              ListType::GetChildType(type));
      break;
    }
    case PhysicalType::STRUCT: {
      functions.create_segment = CreateStructs;
      functions.write_data = WriteStructs;
      functions.scan_data = ScanStructs;

      // recurse
      const auto& child_types = StructType::GetChildTypes(type);
      functions.child_functions.reserve(child_types.size());
      for (const auto& child_type : child_types) {
        functions.child_functions.emplace_back();
        auto& child_functions = functions.child_functions.back();
        GetSegmentDataFunctions(child_functions, child_type.second);
        functions.value_bytes += child_functions.value_bytes;
        if (child_functions.nested_bytes) {
          functions.nested_bytes = NestedBytesOfStructs;
        }
      }
      break;
    }
    case PhysicalType::ARRAY: {
      functions.create_segment = CreateLists<false>;
      functions.write_data = WriteArrays;
      functions.scan_data = ScanArrays;
      functions.nested_bytes = NestedBytesOfLists<false>;

      // recurse
      functions.child_functions.emplace_back();
      GetSegmentDataFunctions(functions.child_functions.back(),
                              ArrayType::GetChildType(type));
      break;
    }
    default:
      throw InternalException(absl::StrCat(
        "LIST aggregate not yet implemented for ", type.ToString()));
  }
}

}  // namespace

void GetSegmentDataFunctions(ListSegmentFunctions& functions,
                             const LogicalType& type) {
  if (type.id() == LogicalTypeId::UNKNOWN) {
    throw ParameterNotResolvedException();
  }

  irs::ResolveOr<FixedWidthTypes>(
    type.InternalType(),
    [&]<typename T> { SegmentPrimitiveFunction<T>(functions); },
    [&] { GetVariableSizeFunctions(functions, type); });
}

}  // namespace duckdb
