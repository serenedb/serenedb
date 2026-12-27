////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/vector/array_vector.hpp"

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

SelectionVector SelectElements(const SelectionVector& sel, idx_t offset,
                               idx_t count, idx_t array_size) {
  SelectionVector elements(count * array_size);
  for (idx_t i = 0; i < count; i++) {
    const auto source = sel.get_index(offset + i) * array_size;
    const auto target = i * array_size;
    for (idx_t j = 0; j < array_size; j++) {
      elements.set_index(target + j, source + j);
    }
  }
  return elements;
}

bool HasOnlyValues(const VectorBuffer& elements) {
  return elements.GetVectorType() == VectorType::FLAT_VECTOR &&
         elements.GetBufferType() == VectorBufferType::STANDARD_BUFFER &&
         elements.GetValidityMask().CannotHaveNull();
}

}  // namespace

VectorArrayBuffer::VectorArrayBuffer(std::unique_ptr<Vector> child_vector,
                                     idx_t array_size,
                                     capacity_t initial_capacity)
  : VectorBuffer(VectorType::FLAT_VECTOR, VectorBufferType::ARRAY_BUFFER,
                 count_t(0)),
    child(std::move(child_vector)),
    array_size(array_size),
    capacity(initial_capacity) {
  D_ASSERT(array_size != 0);
  validity.Resize(initial_capacity);
}

VectorArrayBuffer::VectorArrayBuffer(const LogicalType& array,
                                     capacity_t initial)
  : VectorArrayBuffer(
      std::make_unique<Vector>(ArrayType::GetChildType(array),
                               initial * ArrayType::GetSize(array)),
      ArrayType::GetSize(array), initial) {}

VectorArrayBuffer::~VectorArrayBuffer() = default;

Vector& VectorArrayBuffer::GetChild() { return *child; }

idx_t VectorArrayBuffer::GetChildSize() const { return capacity * array_size; }

void VectorArrayBuffer::SetVectorSize(idx_t new_size) {
  VectorBuffer::SetVectorSize(new_size);
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    FlatVector::SetSize(*child, array_size);
    return;
  }
  FlatVector::SetSize(*child, new_size * array_size);
}

void VectorArrayBuffer::SetVectorType(VectorType new_vector_type) {
  vector_type = new_vector_type;
}

void VectorArrayBuffer::ResetCapacity(idx_t capacity) {
  this->capacity = capacity;
  validity.Reset(capacity);
}

idx_t VectorArrayBuffer::GetDataSize(const LogicalType& type,
                                     idx_t count) const {
  idx_t size = VectorBuffer::GetAllocationSize();
  size += validity.GetAllocationSize();
  size += child->GetDataSize(count * array_size);
  return size;
}

idx_t VectorArrayBuffer::GetAllocationSize() const {
  idx_t size = VectorBuffer::GetAllocationSize();
  size += validity.GetAllocationSize();
  size += child->GetAllocationSize();
  return size;
}

void VectorArrayBuffer::VerifyInternal(const LogicalType& type,
                                       const SelectionVector& sel,
                                       idx_t count) const {
  D_ASSERT(type.InternalType() == PhysicalType::ARRAY);
  D_ASSERT(child->GetVectorType() == VectorType::FLAT_VECTOR);
  if (!sel.IsSet() && count == Size()) {
    child->Verify();
    return;
  }
  // flat vector case - only verify children for valid (non-NULL) entries
  idx_t selected_child_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto oidx = sel.get_index(i);
    if (validity.RowIsValid(oidx)) {
      selected_child_count += array_size;
    }
  }
  SelectionVector child_sel(selected_child_count);
  idx_t child_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto oidx = sel.get_index(i);
    if (validity.RowIsValid(oidx)) {
      for (idx_t r = 0; r < array_size; r++) {
        child_sel.set_index(child_count++, oidx * array_size + r);
      }
    }
  }
  child->Verify(child_sel, child_count);
  // FIXME: verify NULL-ness in child
}

std::shared_ptr<VectorBuffer> VectorArrayBuffer::Flatten(
  const LogicalType& type) const {
  if (vector_type == VectorType::FLAT_VECTOR) {
    // already flat - recursively flatten the child vector
    child->Flatten();
    return nullptr;
  }
  return FlattenSlice(type, *FlatVector::IncrementalSelectionVector(), Size());
}

std::shared_ptr<VectorBuffer> VectorArrayBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  std::unique_ptr<Vector> child_result;
  if (const auto& elements = child->Buffer(); HasOnlyValues(elements)) {
    child_result = std::make_unique<Vector>(
      child->GetType(), downCast<StandardVectorBuffer>(elements).FlattenArrays(
                          sel, count, array_size));
  } else {
    child_result = std::make_unique<Vector>(Vector::Ref(*child));
    child_result->Flatten(sel.IsSet()
                            ? SelectElements(sel, 0, count, array_size)
                            : SelectionVector(),
                          count * array_size);
  }

  // construct the result
  auto result = std::make_shared<VectorArrayBuffer>(
    std::move(child_result), array_size, capacity_t(count));

  // copy over the validity
  auto& result_validity = result->GetValidityMask();
  result_validity.CopySel(validity, sel, 0, 0, count);

  result->SetVectorSize(count);
  return result;
}

std::shared_ptr<VectorBuffer> VectorArrayBuffer::SliceInternal(
  const LogicalType& type, idx_t offset, idx_t end) {
  auto count = count_t(end - offset);
  auto new_child =
    std::make_unique<Vector>(*child, offset * array_size, end * array_size);

  auto result = std::make_shared<VectorArrayBuffer>(
    std::move(new_child), array_size, capacity_t(count));
  result->GetValidityMask().Slice(validity, offset, count);
  result->SetVectorSize(count);
  return result;
}

std::shared_ptr<VectorBuffer> VectorArrayBuffer::ConstantSliceInternal(
  const LogicalType& type, count_t count) {
  auto child_vector = std::make_unique<Vector>(Vector::Ref(*child));
  auto result = std::make_shared<VectorArrayBuffer>(
    std::move(child_vector), array_size, capacity_t(1ULL));
  result->GetValidityMask().Set(0, validity.RowIsValid(0));
  result->SetVectorType(VectorType::CONSTANT_VECTOR);
  result->SetVectorSize(count);
  return result;
}

void VectorArrayBuffer::ReserveInternal(idx_t new_size) {
  // resize the validity
  validity.Resize(new_size);
  // resize the child
  child->Reserve(new_size * array_size);
  capacity = new_size;
}

void VectorArrayBuffer::ToUnifiedFormat(UnifiedVectorFormat& format) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    format.sel = ConstantVector::ZeroSelectionVector(Size(), format.owned_sel);
  } else {
    format.sel = FlatVector::IncrementalSelectionVector();
  }
  format.data = nullptr;
  format.validity = validity;
}

void VectorArrayBuffer::CopyInternal(const Vector& source,
                                     const SelectionVector& source_sel,
                                     idx_t source_count, idx_t source_offset,
                                     idx_t target_offset, idx_t copy_count) {
  D_ASSERT(ArrayType::GetSize(source.GetType()) == array_size);

  auto& source_child = ArrayVector::GetChild(source);
  if (auto& elements = child->BufferMutable();
      HasOnlyValues(source_child.Buffer()) && HasOnlyValues(elements)) {
    downCast<StandardVectorBuffer>(elements).CopyArrays(
      FlatVector::GetData(source_child), source_sel, source_offset,
      target_offset, copy_count, array_size);
    return;
  }
  const auto target_element = target_offset * array_size;
  const auto element_count = copy_count * array_size;
  if (!source_sel.IsSet()) {
    const auto source_element = source_offset * array_size;
    child->Copy(source_child, source_sel, source_element + element_count,
                source_element, target_element, element_count);
    return;
  }
  child->Copy(source_child,
              SelectElements(source_sel, source_offset, copy_count, array_size),
              element_count, 0, target_element, element_count);
}

void VectorArrayBuffer::SetValue(const LogicalType& type, idx_t index,
                                 const Value& val) {
  if (!val.IsNull() && val.type() != type) {
    SetValue(type, index, val.DefaultCastAs(type));
    return;
  }
  validity.Set(index, !val.IsNull());
  if (val.IsNull()) {
    for (idx_t i = 0; i < array_size; i++) {
      child->SetValue(index * array_size + i, Value());
    }
  } else {
    auto& val_children = ArrayValue::GetChildren(val);
    for (idx_t i = 0; i < array_size; i++) {
      child->SetValue(index * array_size + i, val_children[i]);
    }
  }
}

Value VectorArrayBuffer::GetValue(const LogicalType& type, idx_t index) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    index = 0;
  }
  if (!validity.RowIsValid(index)) {
    return Value(type);
  }
  auto stride = ArrayType::GetSize(type);
  auto offset = index * stride;
  std::vector<Value> children;
  for (idx_t i = offset; i < offset + stride; i++) {
    children.push_back(child->GetValue(i));
  }
  return Value::ARRAY(ArrayType::GetChildType(type), std::move(children));
}

template<typename T>
T& ArrayVector::GetEntryInternal(T& vector) {
  D_ASSERT(vector.GetType().id() == LogicalTypeId::ARRAY);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    auto& child = DictionaryVector::Child(vector);
    return GetEntryInternal<T>(child);
  }
  D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR ||
           vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
  D_ASSERT(vector.GetBufferRef());
  D_ASSERT(vector.Buffer().GetBufferType() == VectorBufferType::ARRAY_BUFFER);
  return downCast<VectorArrayBuffer>(*vector.GetBufferRef()).GetChild();
}

const Vector& ArrayVector::GetChild(const Vector& vector) {
  return GetEntryInternal<const Vector>(vector);
}

Vector& ArrayVector::GetChildMutable(Vector& vector) {
  return GetEntryInternal<Vector>(vector);
}

idx_t ArrayVector::GetTotalSize(const Vector& vector) {
  D_ASSERT(vector.GetType().id() == LogicalTypeId::ARRAY);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    auto& child = DictionaryVector::Child(vector);
    return ArrayVector::GetTotalSize(child);
  }
  return downCast<VectorArrayBuffer>(vector.Buffer()).GetChildSize();
}

}  // namespace duckdb
