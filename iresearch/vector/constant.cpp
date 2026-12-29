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

#include "iresearch/vector/constant.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <utility>

#include "iresearch/vector/array.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

std::shared_ptr<VectorBuffer> CreateConstantBuffer(const Value& value,
                                                   count_t count) {
  auto& type = value.type();
  auto internal_type = type.InternalType();
  std::shared_ptr<VectorBuffer> result;
  capacity_t capacity(1ULL);
  if (internal_type == PhysicalType::STRUCT) {
    result = std::make_shared<VectorStructBuffer>(value.type(), capacity);
  } else if (internal_type == PhysicalType::LIST) {
    const idx_t length =
      value.IsNull() ? 0 : ListValue::GetChildren(value).size();
    result = std::make_shared<VectorListBuffer>(
      capacity, value.type(), capacity_t(std::max<idx_t>(length, 1)));
  } else if (internal_type == PhysicalType::ARRAY) {
    result = std::make_shared<VectorArrayBuffer>(value.type(), capacity);
  } else if (internal_type == PhysicalType::VARCHAR) {
    result = std::make_shared<VectorStringBuffer>(capacity);
  } else {
    result = std::make_shared<StandardVectorBuffer>(
      capacity, GetTypeIdSize(internal_type));
  }
  result->SetValue(type, 0, value);
  result->SetVectorType(VectorType::CONSTANT_VECTOR);
  result->SetVectorSize(count);
  return result;
}

void ConstantVector::Reference(Vector& vector, const Value& value,
                               count_t count) {
  D_ASSERT(vector.GetType() == value.type());
  vector.SetBuffer(CreateConstantBuffer(value, count));
}

void ConstantVector::ReferenceElements(Vector& vector, const Vector& elements,
                                       count_t count) {
  const idx_t length = elements.size();
  auto child = std::make_unique<Vector>(elements, 0, length);
  std::shared_ptr<VectorBuffer> buffer;
  if (vector.GetType().InternalType() == PhysicalType::ARRAY) {
    buffer = std::make_shared<VectorArrayBuffer>(std::move(child), length,
                                                 capacity_t(1ULL));
  } else {
    auto list = std::make_shared<VectorListBuffer>(
      Allocator::DefaultAllocator(), capacity_t(1ULL), std::move(child));
    list->SetChildSize(length);
    *reinterpret_cast<list_entry_t*>(list->GetData()) = {0, length};
    buffer = std::move(list);
  }
  buffer->SetVectorType(VectorType::CONSTANT_VECTOR);
  buffer->SetVectorSize(count);
  vector.SetBuffer(std::move(buffer));
}

static bool IsReusable(VectorBufferType type) {
  switch (type) {
    case VectorBufferType::STANDARD_BUFFER:
    case VectorBufferType::STRUCT_BUFFER:
    case VectorBufferType::ARRAY_BUFFER:
    case VectorBufferType::LIST_BUFFER:
    case VectorBufferType::STRING_BUFFER:
      return true;
    default:
      return false;
  }
}

static bool CanSetNullInPlace(const Vector& vector) {
  const auto& buffer = vector.GetBufferRef();
  if (!buffer || buffer.use_count() > 1) {
    return false;
  }
  const auto type = buffer->GetBufferType();
  if (type == VectorBufferType::STRUCT_BUFFER) {
    return absl::c_all_of(StructVector::GetEntries(vector), CanSetNullInPlace);
  }
  if (type == VectorBufferType::ARRAY_BUFFER) {
    const auto child = ArrayVector::GetChild(vector).GetVectorType();
    return child == VectorType::FLAT_VECTOR ||
           child == VectorType::CONSTANT_VECTOR;
  }
  return IsReusable(type);
}

void ConstantVector::SetNull(Vector& vector, count_t count) {
  const auto& buffer = vector.GetBufferRef();
  if (!buffer || !IsReusable(buffer->GetBufferType())) {
    // we cannot re-use the buffer - refer a null-value which has code necessary
    // to create a new buffer
    Reference(vector, Value(vector.GetType()), count);
    return;
  }
  if (!CanSetNullInPlace(vector)) {
    vector.Initialize(VectorDataInitialization::UNINITIALIZED,
                      std::max<idx_t>(buffer->Capacity(), 1));
  }
  vector.SetVectorType(VectorType::CONSTANT_VECTOR);
  FlatVector::SetSize(vector, count);
  SetNull(vector, true);
}
void ConstantVector::SetNull(Vector& vector, bool is_null) {
  D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
  auto& validity = vector.BufferMutable().GetValidityMask();
  validity.Set(0, !is_null);
  if (is_null) {
    auto& type = vector.GetType();
    auto internal_type = type.InternalType();
    if (internal_type == PhysicalType::STRUCT) {
      // set all child entries to null as well
      auto& entries = StructVector::GetEntries(vector);
      for (auto& entry : entries) {
        entry.SetVectorType(VectorType::CONSTANT_VECTOR);
        ConstantVector::SetNull(entry, is_null);
      }
    } else if (internal_type == PhysicalType::ARRAY) {
      auto& child = ArrayVector::GetChildMutable(vector);
      D_ASSERT(child.GetVectorType() == VectorType::CONSTANT_VECTOR ||
               child.GetVectorType() == VectorType::FLAT_VECTOR);
      auto array_size = ArrayType::GetSize(type);
      if (child.GetVectorType() == VectorType::CONSTANT_VECTOR) {
        D_ASSERT(array_size == 1);
        ConstantVector::SetNull(child, is_null);
      } else {
        for (idx_t i = 0; i < array_size; i++) {
          FlatVector::SetNull(child, i, is_null);
        }
      }
    }
  }
}

const SelectionVector* ConstantVector::ZeroSelectionVector(
  idx_t count, SelectionVector& owned_sel) {
  if (count <= STANDARD_VECTOR_SIZE) {
    return ConstantVector::ZeroSelectionVector();
  }
  owned_sel.Initialize(count);
  for (idx_t i = 0; i < count; i++) {
    owned_sel.set_index(i, 0);
  }
  return &owned_sel;
}

void ConstantVector::Reference(Vector& vector, count_t count,
                               const Vector& source, idx_t position,
                               idx_t source_count) {
  auto& source_type = source.GetType();
  switch (source_type.InternalType()) {
    case PhysicalType::LIST: {
      // retrieve the list entry from the source vector
      auto entries = source.Values<list_entry_t>();
      auto entry = entries[position];

      if (!entry.IsValid()) {
        // list is null: create null value
        SetNull(vector, count);
        break;
      }

      auto list_entry = entry.GetValue();

      // add the list entry as the first element of "vector"
      // FIXME: we only need to allocate space for 1 tuple here
      auto target_data = FlatVector::GetDataMutable<list_entry_t>(vector);
      target_data[0] = list_entry;

      // create a reference to the child list of the source vector
      auto& child = ListVector::GetChildMutable(vector);
      child.Reference(ListVector::GetChild(source));

      ListVector::SetListSize(vector, ListVector::GetListSize(source));
      vector.SetVectorType(VectorType::CONSTANT_VECTOR);
      FlatVector::SetSize(vector, count);
      break;
    }
    case PhysicalType::ARRAY: {
      UnifiedVectorFormat vdata;
      source.ToUnifiedFormat(vdata);
      auto source_idx = vdata.sel->get_index(position);
      if (!vdata.validity.RowIsValid(source_idx)) {
        // list is null: create null value
        SetNull(vector, count);
        break;
      }

      // Reference the child vector
      auto& target_child = ArrayVector::GetChildMutable(vector);
      auto& source_child = ArrayVector::GetChild(source);
      target_child.Reference(source_child);

      // Only take the element at the given position
      auto array_size = ArrayType::GetSize(source_type);
      SelectionVector sel(array_size);
      for (idx_t i = 0; i < array_size; i++) {
        sel.set_index(i, array_size * source_idx + i);
      }
      target_child.Slice(sel, array_size);
      target_child
        .Flatten();  // since its constant we only have to flatten this much

      vector.SetVectorType(VectorType::CONSTANT_VECTOR);
      auto& validity = vector.BufferMutable().GetValidityMask();
      validity.Set(0, true);
      FlatVector::SetSize(vector, count);
      break;
    }
    case PhysicalType::STRUCT: {
      UnifiedVectorFormat vdata;
      source.ToUnifiedFormat(vdata);

      auto struct_index = vdata.sel->get_index(position);
      if (!vdata.validity.RowIsValid(struct_index)) {
        // null struct: create null value
        SetNull(vector, count);
        break;
      }

      // struct: pass constant reference into child entries
      auto& source_entries = StructVector::GetEntries(source);
      auto& target_entries = StructVector::GetEntries(vector);
      for (idx_t i = 0; i < source_entries.size(); i++) {
        ConstantVector::Reference(target_entries[i], count, source_entries[i],
                                  position, source_count);
      }
      vector.SetVectorType(VectorType::CONSTANT_VECTOR);
      auto& validity = vector.BufferMutable().GetValidityMask();
      validity.Set(0, true);
      FlatVector::SetSize(vector, count);
      break;
    }
    default: {
      UnifiedVectorFormat vdata;
      source.ToUnifiedFormat(vdata);
      auto index = vdata.sel->get_index(position);
      if (!vdata.validity.RowIsValid(index)) {
        SetNull(vector, count);
        break;
      }
      auto& owner = source.GetVectorType() == VectorType::DICTIONARY_VECTOR
                      ? DictionaryVector::Child(source).GetBufferRef()
                      : source.GetBufferRef();
      auto type_size = GetTypeIdSize(source_type.InternalType());
      auto row = owner->GetData() + index * type_size;
      std::shared_ptr<VectorBuffer> result;
      if (source_type.InternalType() == PhysicalType::VARCHAR) {
        result = std::make_shared<VectorStringBuffer>(row, count);
      } else {
        result = std::make_shared<StandardVectorBuffer>(row, count, type_size);
      }
      result->SetVectorType(VectorType::CONSTANT_VECTOR);
      result->AddAuxiliaryData(std::make_unique<VectorBufferHolder>(owner));
      vector.SetBuffer(std::move(result));
      break;
    }
  }
}

}  // namespace duckdb
