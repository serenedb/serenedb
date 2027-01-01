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

#include "iresearch/vector/list.hpp"

#include <absl/container/fixed_array.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/rows.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/validity_range.hpp"

namespace duckdb {

VectorListBuffer::VectorListBuffer(Allocator& allocator, capacity_t capacity,
                                   std::unique_ptr<Vector> vector)
  : StandardVectorBuffer(allocator, capacity, sizeof(list_entry_t)),
    child(std::move(vector)) {
  buffer_type = VectorBufferType::LIST_BUFFER;
  FlatVector::SetSize(*child, 0ULL);
}
VectorListBuffer::VectorListBuffer(Allocator& allocator, capacity_t capacity,
                                   const LogicalType& list_type,
                                   capacity_t child_capacity)
  : VectorListBuffer(allocator, capacity,
                     std::make_unique<Vector>(ListType::GetChildType(list_type),
                                              child_capacity)) {}

VectorListBuffer::VectorListBuffer(capacity_t capacity,
                                   const LogicalType& list_type,
                                   capacity_t child_capacity)
  : VectorListBuffer(Allocator::DefaultAllocator(), capacity, list_type,
                     child_capacity) {}

VectorListBuffer::VectorListBuffer(data_ptr_t data, count_t count,
                                   const Vector& vector)
  : StandardVectorBuffer(data, count, sizeof(list_entry_t)) {
  buffer_type = VectorBufferType::LIST_BUFFER;
  child = std::make_unique<Vector>(Vector::Ref(vector));
}

VectorListBuffer::VectorListBuffer(AllocatedData allocated_data_p,
                                   count_t count, const Vector& vector)
  : StandardVectorBuffer(std::move(allocated_data_p), count,
                         sizeof(list_entry_t)) {
  buffer_type = VectorBufferType::LIST_BUFFER;
  child = std::make_unique<Vector>(Vector::Ref(vector));
}

void VectorListBuffer::AppendToChild(const Vector& to_append,
                                     const SelectionVector& sel,
                                     idx_t to_append_size) {
  child->Append(to_append, sel, to_append_size, VectorAppendMode::ALLOW_RESIZE);
}

idx_t VectorListBuffer::GetDataSize(const LogicalType& type,
                                    idx_t count) const {
  idx_t size = StandardVectorBuffer::GetDataSize(type, count);
  size += child->GetDataSize(child->size());
  return size;
}

idx_t VectorListBuffer::GetAllocationSize() const {
  idx_t size = StandardVectorBuffer::GetAllocationSize();
  size += GetChild().GetAllocationSize();
  return size;
}

void VectorListBuffer::VerifyInternal(const LogicalType& type,
                                      const SelectionVector& sel,
                                      idx_t count) const {
  StandardVectorBuffer::VerifyInternal(type, sel, count);

  D_ASSERT(type.InternalType() == PhysicalType::LIST);
  if (type.id() == LogicalTypeId::MAP) {
    // FIXME: verify map
    // auto &child = ListType::GetChildType(vector_p.GetType());
    // D_ASSERT(StructType::GetChildCount(child) == 2);
    // D_ASSERT(StructType::GetChildName(child, 0) == "key");
    // D_ASSERT(StructType::GetChildName(child, 1) == "value");
    //
    // auto valid_check = MapVector::CheckMapValidity(vector_p, count, sel_p);
    // D_ASSERT(valid_check == MapInvalidReason::VALID);
  }

  // NOTE: size > capacity can occur in valid intermediate states (e.g. after
  // SetListSize before Reserve) D_ASSERT(size <= capacity);
  idx_t total_size = 0;
  auto list_data = reinterpret_cast<list_entry_t*>(data_ptr);
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    idx = vector_type == VectorType::CONSTANT_VECTOR ? 0 : idx;
    auto& le = list_data[idx];
    if (validity.RowIsValid(idx)) {
      if (le.offset + le.length > child->size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("List entry offset + length out of range (offset ", le.offset,
                  ", size ", le.length, ", child size ", child->size(), ")"));
      }
      total_size += le.length;
    }
  }
  if (!sel.IsSet() && count == Size()) {
    child->Verify();
    return;
  }
  SelectionVector child_sel(total_size);
  idx_t child_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    idx = vector_type == VectorType::CONSTANT_VECTOR ? 0 : idx;
    auto& le = list_data[idx];
    if (validity.RowIsValid(idx)) {
      D_ASSERT(le.offset + le.length <= child->size());
      for (idx_t k = 0; k < le.length; k++) {
        child_sel.set_index(child_count++, le.offset + k);
      }
    }
  }
  child->Verify(child_sel, child_count);
}

std::shared_ptr<VectorBuffer> VectorListBuffer::SliceInternal(
  const LogicalType& type, idx_t offset, idx_t end) {
  return FinishSlice(
    std::make_shared<VectorListBuffer>(data_ptr + type_size * offset,
                                       count_t(end - offset), *child),
    offset);
}

std::shared_ptr<VectorBuffer> VectorListBuffer::ConstantSliceInternal(
  const LogicalType& type, count_t count) {
  return FinishConstantSlice(
    std::make_shared<VectorListBuffer>(data_ptr, count, *child));
}

std::shared_ptr<VectorBuffer> VectorListBuffer::CreateBuffer(
  AllocatedData&& new_data, count_t count) const {
  return std::make_shared<VectorListBuffer>(std::move(new_data), count, *child);
}

void VectorListBuffer::CopyInternal(const Vector& source,
                                    const SelectionVector& source_sel,
                                    idx_t source_offset, idx_t target_offset,
                                    idx_t copy_count) {
  D_ASSERT(source.GetType().InternalType() == PhysicalType::LIST);

  const auto& source_child = ListVector::GetChild(source);
  const auto* entries = FlatVector::GetData<list_entry_t>(source);
  std::span target{reinterpret_cast<list_entry_t*>(data_ptr) + target_offset,
                   copy_count};
  const auto visit = [&](idx_t begin, auto&& copy) {
    if (validity.CannotHaveNull()) {
      while (begin < copy_count && copy(begin)) {
        ++begin;
      }
      return begin;
    }
    for (const auto word : ValidityWords(validity, target_offset + begin,
                                         target_offset + copy_count)) {
      for (auto bits = word.valid; bits; bits = irs::PopBit(bits)) {
        const auto i = word.row - target_offset + std::countr_zero(bits);
        if (!copy(i)) {
          return i;
        }
      }
    }
    return copy_count;
  };
  const auto entry_at = [&](idx_t i) {
    return entries[source_sel.get_index(source_offset + i)];
  };
  const auto base = child->size();
  idx_t first = 0;
  idx_t count = 0;
  const auto copied = visit(0, [&](idx_t i) {
    const auto entry = entry_at(i);
    if (!count) {
      first = entry.offset;
    }
    if (entry.length && entry.offset != first + count) {
      return false;
    }
    target[i] = {base + count, entry.length};
    count += entry.length;
    return true;
  });
  if (copied == copy_count) {
    if (count) {
      Reserve(base + count);
      child->Copy(source_child, *FlatVector::IncrementalSelectionVector(),
                  first, base, count);
      SetChildSize(base + count);
    }
    return;
  }

  const auto prefix = count;
  visit(copied, [&](idx_t row) {
    target[row] = entry_at(row);
    count += target[row].length;
    return true;
  });
  absl::FixedArray<sel_t> rows(count);
  std::iota(rows.data(), rows.data() + prefix, UnsafeNumericCast<sel_t>(first));
  idx_t next = prefix;
  visit(copied, [&](idx_t row) {
    auto& entry = target[row];
    const auto offset = entry.offset;
    entry.offset = base + next;
    for (idx_t j = 0; j < entry.length; ++j) {
      rows[next++] = UnsafeNumericCast<sel_t>(offset + j);
    }
    return true;
  });
  AppendToChild(source_child, SelectionVector(rows.data(), count), count);
}

std::shared_ptr<VectorBuffer> VectorListBuffer::Flatten(
  const LogicalType& type) const {
  if (vector_type == VectorType::FLAT_VECTOR) {
    // already flat - flatten the child
    child->Flatten();
    return nullptr;
  }
  return FlattenSlice(type, *FlatVector::IncrementalSelectionVector(), Size());
}

std::shared_ptr<VectorBuffer> VectorListBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  // flatten the list offsets
  auto result = StandardVectorBuffer::FlattenSliceInternal(type, sel, count);
  // now flatten the child
  auto& list_result = downCast<VectorListBuffer>(*result);
  auto& list_child = list_result.GetChild();
  list_child.Flatten();
  return result;
}

void VectorListBuffer::SetValueInternal(const LogicalType& type, idx_t index,
                                        const Value& val) {
  validity.Set(index, !val.IsNull());
  auto offset = GetChildSize();
  if (val.IsNull()) {
    PushBack(Value());
    auto& entry = reinterpret_cast<list_entry_t*>(data_ptr)[index];
    entry.length = 1;
    entry.offset = offset;
  } else {
    auto& val_children = ListValue::GetChildren(val);
    for (const auto& child : val_children) {
      PushBack(child);
    }
    auto& entry = reinterpret_cast<list_entry_t*>(data_ptr)[index];
    entry.length = val_children.size();
    entry.offset = offset;
  }
}

Value VectorListBuffer::GetValue(const LogicalType& type, idx_t index) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    index = 0;
  }
  if (!validity.RowIsValid(index)) {
    return Value(type);
  }
  auto offlen = reinterpret_cast<const list_entry_t*>(data_ptr)[index];
  std::vector<Value> children;
  for (idx_t i = offlen.offset; i < offlen.offset + offlen.length; i++) {
    children.push_back(child->GetValue(i));
  }
  if (type.id() == LogicalTypeId::MAP) {
    return Value::MAP(ListType::GetChildType(type), std::move(children));
  }
  return Value::LIST(ListType::GetChildType(type), std::move(children));
}

template<typename T>
T& ListVector::GetEntryInternal(T& vector) {
  StackDepth::Check();
  D_ASSERT(vector.GetType().id() == LogicalTypeId::LIST ||
           vector.GetType().id() == LogicalTypeId::MAP);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    auto& child = DictionaryVector::Child(vector);
    return GetEntryInternal<T>(child);
  }
  D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR ||
           vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
  D_ASSERT(vector.GetBufferRef());
  D_ASSERT(vector.Buffer().GetBufferType() == VectorBufferType::LIST_BUFFER);
  return downCast<VectorListBuffer>(*vector.GetBufferRef()).GetChild();
}

const Vector& ListVector::GetChild(const Vector& vector) {
  return GetEntryInternal<const Vector>(vector);
}

Vector& ListVector::GetChildMutable(Vector& vector) {
  return GetEntryInternal<Vector>(vector);
}

void ListVector::Reserve(Vector& vector, idx_t required_capacity) {
  D_ASSERT(vector.GetType().id() == LogicalTypeId::LIST ||
           vector.GetType().id() == LogicalTypeId::MAP);
  D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR ||
           vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
  D_ASSERT(vector.GetBufferRef());
  D_ASSERT(vector.Buffer().GetBufferType() == VectorBufferType::LIST_BUFFER);
  auto& child_buffer = downCast<VectorListBuffer>(vector.BufferMutable());
  child_buffer.Reserve(required_capacity);
}

idx_t ListVector::GetListSize(const Vector& vec) {
  if (vec.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    auto& child = DictionaryVector::Child(vec);
    return ListVector::GetListSize(child);
  }
  D_ASSERT(vec.GetBufferRef());
  return downCast<VectorListBuffer>(vec.Buffer()).GetChildSize();
}

idx_t ListVector::GetListCapacity(const Vector& vec) {
  if (vec.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ListVector::GetListCapacity called on dictionary vector"));
  }
  D_ASSERT(vec.GetBufferRef());
  return downCast<VectorListBuffer>(vec.Buffer()).GetChildCapacity();
}

void ListVector::SetListSize(Vector& vec, idx_t size) {
  if (vec.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ListVector::SetListSize called on dictionary vector"));
  }
  auto& list_buffer = downCast<VectorListBuffer>(vec.BufferMutable());
  // ensure the child has enough capacity before setting its size (if the child
  // is a flat/constant buffer)
  auto& child_buffer = list_buffer.GetChild().GetBufferRef();
  if (child_buffer) {
    auto vtype = child_buffer->GetVectorType();
    if ((vtype == VectorType::FLAT_VECTOR ||
         vtype == VectorType::CONSTANT_VECTOR) &&
        size > child_buffer->Capacity()) {
      list_buffer.Reserve(size);
    }
  }
  list_buffer.SetChildSize(size);
}

void ListVector::Append(Vector& target, const Vector& source,
                        idx_t source_size) {
  if (source_size == 0) {
    //! Nothing to add
    return;
  }
  auto& target_buffer = downCast<VectorListBuffer>(target.BufferMutable());
  target_buffer.AppendToChild(source, source_size);
}

void ListVector::Append(Vector& target, const Vector& source,
                        const SelectionVector& sel, idx_t source_size) {
  if (source_size == 0) {
    //! Nothing to add
    return;
  }
  auto& target_buffer = downCast<VectorListBuffer>(target.BufferMutable());
  target_buffer.AppendToChild(source, sel, source_size);
}

list_entry_t ListVector::Extend(Vector& vector, idx_t count) {
  D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR ||
           vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
  auto& lists = downCast<VectorListBuffer>(vector.BufferMutable());
  const auto offset = lists.GetChildSize();
  lists.Reserve(offset + count);
  lists.SetChildSize(offset + count);
  return {offset, count};
}

idx_t ListVector::AppendList(Vector& vector, idx_t row, idx_t count) {
  const auto entry = Extend(vector, count);
  FlatVector::GetDataMutable<list_entry_t>(vector)[row] = entry;
  return entry.offset;
}

idx_t ListVector::GetTotalEntryCount(const Vector& list) {
  idx_t total_count = 0;
  for (auto entry : list.ValidValues<list_entry_t>()) {
    total_count += entry.GetValue().length;
  }
  return total_count;
}

std::optional<Vector> ListVector::SelectUsedElements(const Vector& vector,
                                                     idx_t begin, idx_t end) {
  static constexpr idx_t MOST_ELEMENTS_PER_USED = 2;
  const auto& type = vector.GetType();
  const auto count = std::max(vector.size(), end);
  if (type.InternalType() == PhysicalType::STRUCT) {
    const auto& children = StructVector::GetEntries(vector);
    std::vector<Vector> selected;
    for (idx_t i = 0; i < children.size(); i++) {
      const auto child = SelectUsedElements(children[i], begin, end);
      if (!child) {
        continue;
      }
      if (selected.empty()) {
        selected.reserve(children.size());
        for (const auto& other : children) {
          selected.push_back(Vector::Ref(other));
        }
      }
      selected[i].Reference(*child);
    }
    if (selected.empty()) {
      return {};
    }
    auto buffer = std::make_shared<VectorStructBuffer>(std::move(selected),
                                                       capacity_t(count));
    buffer->GetValidityMask().Copy(FlatVector::Validity(vector), count);
    buffer->SetVectorSize(count);
    return Vector(type, std::move(buffer));
  }
  if (type.InternalType() != PhysicalType::LIST ||
      vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return {};
  }

  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  const VectorRows rows(format);
  const auto* const lists = UnifiedVectorFormat::GetData<list_entry_t>(format);
  idx_t used = 0;
  idx_t first = std::numeric_limits<idx_t>::max();
  idx_t last = 0;
  for (idx_t row = begin; row < end; row++) {
    const auto idx = rows.Index(row);
    if (rows.Valid(idx) && lists[idx].length != 0) {
      const auto& list = lists[idx];
      used += list.length;
      first = std::min<idx_t>(first, list.offset);
      last = std::max<idx_t>(last, list.offset + list.length);
    }
  }
  if (used == 0 || last - first <= MOST_ELEMENTS_PER_USED * used) {
    return {};
  }

  auto data =
    Allocator::DefaultAllocator().Allocate(count * sizeof(list_entry_t));
  auto* const selected = reinterpret_cast<list_entry_t*>(data.get());
  std::fill_n(selected, begin, list_entry_t(0, 0));
  std::fill_n(selected + end, count - end, list_entry_t(0, 0));
  SelectionVector elements(used);
  idx_t size = 0;
  for (idx_t row = begin; row < end; row++) {
    const auto idx = rows.Index(row);
    const auto list = rows.Valid(idx) ? lists[idx] : list_entry_t(0, 0);
    selected[row] = list_entry_t(size, list.length);
    for (idx_t i = 0; i < list.length; i++) {
      elements.set_index(size++, list.offset + i);
    }
  }
  Vector child(GetChild(vector), elements, used);
  if (const auto inner = SelectUsedElements(child, 0, used)) {
    child.Reference(*inner);
  }
  auto buffer =
    std::make_shared<VectorListBuffer>(std::move(data), count_t(count), child);
  buffer->GetValidityMask().CopySel(format.validity, *format.sel, begin, begin,
                                    end - begin);
  return Vector(type, std::move(buffer));
}

ConsecutiveChildListInfo ListVector::GetConsecutiveChildListInfo(
  const Vector& list, idx_t offset, idx_t count) {
  ConsecutiveChildListInfo info;
  auto list_data = list.Values<list_entry_t>();

  // find the first non-NULL entry
  idx_t first_length = 0;
  for (idx_t i = offset; i < offset + count; i++) {
    auto entry = list_data[i];
    if (!entry.IsValid()) {
      continue;
    }
    auto& list_val = entry.GetValue();
    info.child_list_info.offset = list_val.offset;
    first_length = list_val.length;
    break;
  }

  // small performance improvement for constant vectors
  // avoids iterating over all their (constant) elements
  if (list.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    info.child_list_info.length = first_length;
    return info;
  }

  // now get the child count and determine whether the children are stored
  // consecutively also determine if a flat vector has pseudo constant values
  // (all offsets + length the same) this can happen e.g. for UNNESTs
  bool is_consecutive = true;
  for (idx_t i = offset; i < offset + count; i++) {
    auto entry = list_data[i];
    if (!entry.IsValid()) {
      continue;
    }
    auto& list_val = entry.GetValue();
    if (list_val.offset != info.child_list_info.offset ||
        list_val.length != first_length) {
      info.is_constant = false;
    }
    if (list_val.offset !=
        info.child_list_info.offset + info.child_list_info.length) {
      is_consecutive = false;
    }
    info.child_list_info.length += list_val.length;
  }

  if (info.is_constant) {
    info.child_list_info.length = first_length;
  }
  if (!info.is_constant && !is_consecutive) {
    info.needs_slicing = true;
  }

  return info;
}

void ListVector::GetConsecutiveChildSelVector(const Vector& list,
                                              SelectionVector& sel,
                                              idx_t offset, idx_t count) {
  auto list_data = list.Values<list_entry_t>();

  // SelectionVector child_sel(info.second.length);
  idx_t entry = 0;
  for (idx_t i = offset; i < offset + count; i++) {
    auto list_entry = list_data[i];
    if (!list_entry.IsValid()) {
      continue;
    }
    auto& list_val = list_entry.GetValue();
    for (idx_t k = 0; k < list_val.length; k++) {
      //     child_sel.set_index(entry++, list_data[idx].offset + k);
      sel.set_index(entry++, list_val.offset + k);
    }
  }
  //
  // result.Slice(child_sel, info.second.length);
  // result.Flatten(info.second.length);
  // info.second.offset = 0;
}

const Vector& VectorIteratorGetListChild(const Vector& vector) {
  return ListVector::GetChild(vector);
}

Vector& VectorWriterGetListChild(Vector& vector) {
  return ListVector::GetChildMutable(vector);
}

idx_t VectorWriterGetListSize(const Vector& vector) {
  return ListVector::GetListSize(vector);
}

void VectorWriterReserveList(Vector& vector, idx_t required_capacity) {
  ListVector::Reserve(vector, required_capacity);
}

void VectorWriterSetListSize(Vector& vector, idx_t size) {
  ListVector::SetListSize(vector, size);
}

}  // namespace duckdb
