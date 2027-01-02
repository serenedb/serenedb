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

#include "iresearch/vector/buffer.hpp"

#include <absl/strings/str_join.h>

#include <algorithm>
#include <bit>
#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/sequence.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

std::shared_ptr<ObjectCacheEntry> VectorBufferHolder::GetCacheEntry() const {
  return buffer->GetCacheEntry();
}

std::shared_ptr<VectorBuffer> VectorBuffer::Create(const LogicalType& type,
                                                   capacity_t capacity) {
  const auto internal_type = type.InternalType();
  switch (internal_type) {
    case PhysicalType::STRUCT:
      return std::make_shared<VectorStructBuffer>(type, capacity);
    case PhysicalType::LIST:
      return std::make_shared<VectorListBuffer>(capacity, type);
    case PhysicalType::ARRAY:
      return std::make_shared<VectorArrayBuffer>(type, capacity);
    case PhysicalType::VARCHAR:
      return std::make_shared<VectorStringBuffer>(capacity);
    default: {
      const auto type_size = GetTypeIdSize(internal_type);
      if (type_size == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Trying to create buffer for zero-length type"));
      }
      return std::make_shared<StandardVectorBuffer>(capacity, type_size);
    }
  }
}

void VectorBuffer::SetVectorSize(idx_t new_size) {
  if (Size() == new_size) {
    // nop: size is the same as previous size
    return;
  }
  switch (vector_type) {
    case VectorType::CONSTANT_VECTOR:
      break;
    case VectorType::FLAT_VECTOR:
      if (new_size > Capacity()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Vector::SetSize out of range - trying to set size to ",
                  new_size, " for vector with capacity ", Capacity()));
      }
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "VectorBuffer::SetVectorSize can only be used for flat or constant "
          "vectors, other vector types have their size set on creation"));
  }
  v_size = new_size;
}

idx_t VectorBuffer::GetDataSize(const LogicalType& type, idx_t count) const {
  idx_t size = 0;
  // uncompressed size of individual data entries
  size += GetTypeIdSize(type.InternalType()) * count;
  // size of validity mask
  size += GetValidityMask().GetAllocationSize();
  // size stored in aux buffers
  if (auxiliary_data) {
    for (auto& aux_data : auxiliary_data->data) {
      size += aux_data->GetAllocationSize();
    }
  }
  return size;
}

idx_t VectorBuffer::GetAllocationSize() const {
  idx_t size = 0;
  if (auxiliary_data) {
    for (auto& aux_data : auxiliary_data->data) {
      size += aux_data->GetAllocationSize();
    }
  }
  return size;
}

void VectorBuffer::Verify(const LogicalType& type) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    SelectionVector owned_sel;
    VerifyInternal(type, *ConstantVector::ZeroSelectionVector(1ULL, owned_sel),
                   1ULL);
    return;
  }
  VerifyInternal(type, *FlatVector::IncrementalSelectionVector(), Size());
}

void VectorBuffer::Verify(const LogicalType& type, const SelectionVector& sel,
                          idx_t count) const {
  if (count == 0) {
    return;
  }
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    SelectionVector owned_sel;
    VerifyInternal(type, *ConstantVector::ZeroSelectionVector(1ULL, owned_sel),
                   1ULL);
    return;
  }
  VerifyInternal(type, sel, count);
}

void VectorBuffer::VerifyInternal(const LogicalType& type,
                                  const SelectionVector& sel,
                                  idx_t count) const {
  if (sel.IsSet()) {
    for (idx_t i = 0; i < Size(); i++) {
      if (sel.get_index(i) >= Size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Selection vector entry ", sel.get_index(i),
                                " out of range for vector of size ", Size()));
      }
    }
  } else {
    if (count > Size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Count ", count, " out of range for vector of size ", Size()));
    }
  }
}

void VectorBuffer::SetVectorType(VectorType vector_type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("VectorBuffer does not support SetVectorType"));
}

std::string VectorBuffer::ToString(const LogicalType& type, idx_t count) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    return GetValue(type, 0).ToString();
  }
  return absl::StrJoin(std::views::iota(idx_t{0}, count), ", ",
                       [&](std::string* out, idx_t i) {
                         out->append(GetValue(type, i).ToString());
                       });
}

std::string VectorBuffer::ToString(const LogicalType& type) const {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    return GetValue(type, 0).ToString();
  }
  return "";
}

void VectorBuffer::ToUnifiedFormat(UnifiedVectorFormat& format) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG(
      "ToUnifiedFormat not supported for this buffer type - flatten first"));
}

std::shared_ptr<VectorBuffer> VectorBuffer::Deserialize(
  Deserializer& deserializer, VectorType vector_type, const LogicalType& type,
  idx_t count) {
  switch (vector_type) {
    case VectorType::DICTIONARY_VECTOR:
      return DictionaryBuffer::Deserialize(deserializer, type, count);
    case VectorType::SEQUENCE_VECTOR:
      return SequenceBuffer::Deserialize(deserializer, type, count);
    case VectorType::SHREDDED_VECTOR:
      return ShreddedVectorBuffer::Deserialize(deserializer, type, count);
    default:
      deserializer.ThrowInvalid(absl::StrCat("Unsupported vector type ",
                                             magic_enum::enum_name(vector_type),
                                             " for deserialization"));
  }
}

std::shared_ptr<VectorBuffer> VectorBuffer::Flatten(
  const LogicalType& type) const {
  auto result = FlattenSliceInternal(
    type, *FlatVector::IncrementalSelectionVector(), Size());
  if (result && (result->Size() != Size())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("FlattenSliceInternal did not set size correctly"));
  }
  return result;
}

std::shared_ptr<VectorBuffer> VectorBuffer::FlattenSlice(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  std::shared_ptr<VectorBuffer> result;
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    // if the vector is a constant vector the input selection vector does not
    // matter we always need to select the first value
    SelectionVector owned_sel;
    auto& constant_sel = *ConstantVector::ZeroSelectionVector(count, owned_sel);
    result = FlattenSliceInternal(type, constant_sel, count);
  } else {
    result = FlattenSliceInternal(type, sel, count);
  }
  if (result && (result->Size() != count)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("FlattenSliceInternal did not set size correctly"));
  }
  return result;
}

std::shared_ptr<VectorBuffer> VectorBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unimplemented type for flatten"));
}

std::shared_ptr<VectorBuffer> VectorBuffer::Slice(const LogicalType& type,
                                                  idx_t offset, idx_t end) {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    // constant vectors do not need to get sliced - but we do need to update the
    // count
    return ConstantSlice(type, count_t(end - offset));
  }
  auto result = SliceInternal(type, offset, end);
  if (result) {
    if (result->Size() != end - offset) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Slice with offset,end did not set size correctly"));
    }
  }
  return result;
}

std::shared_ptr<VectorBuffer> VectorBuffer::Slice(const LogicalType& type,
                                                  const SelectionVector& sel,
                                                  idx_t count) {
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    // constant vectors do not need to get sliced - but we do need to update the
    // count
    return ConstantSlice(type, count_t(count));
  }
  auto result = SliceInternal(type, sel, count);
  if (result) {
    if (result->Size() != count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Slice with count did not set size correctly"));
    }
  }
  return result;
}

std::shared_ptr<VectorBuffer> VectorBuffer::ConstantSlice(
  const LogicalType& type, count_t count) {
  if (count == Size()) {
    // if the size is already set correctly we don't need to do do anything
    return nullptr;
  }
  return ConstantSliceInternal(type, count);
}

std::shared_ptr<VectorBuffer> VectorBuffer::ConstantSliceInternal(
  const LogicalType& type, count_t count) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Constant slice not implemented for this vector buffer"));
}

std::shared_ptr<VectorBuffer> VectorBuffer::SliceInternal(
  const LogicalType& type, idx_t offset, idx_t end) {
  // we can slice the data directly only for standard vectors
  // for non-flat vectors slice using a selection vector instead
  idx_t count = end - offset;
  SelectionVector sel(count);
  for (idx_t i = 0; i < count; i++) {
    sel.set_index(i, offset + i);
  }
  return Slice(type, sel, count);
}

std::shared_ptr<VectorBuffer> VectorBuffer::SliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) {
  // default slice: flatten with a selection vector
  return FlattenSlice(type, sel, count);
}

idx_t VectorBuffer::GetReserveSize(idx_t required_capacity) {
  if (required_capacity > DConstants::MAX_VECTOR_SIZE) {
    // overflow: throw an exception
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Cannot resize vector to ", required_capacity,
                            " rows: maximum allowed vector size is ",
                            StringUtil::BytesToHumanReadableString(
                              DConstants::MAX_VECTOR_SIZE)));
  }
  return std::bit_ceil(required_capacity);
}

void VectorBuffer::Reserve(idx_t required_capacity,
                           VectorAppendMode append_mode) {
  auto capacity = Capacity();
  if (required_capacity <= capacity) {
    // enough space
    return;
  }
  if (append_mode == VectorAppendMode::ERROR_ON_NO_SPACE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Can't append to vector without resizing - but "
                            "resizing was explicitly disabled"));
  }
  auto new_capacity = GetReserveSize(required_capacity);
  ReserveInternal(new_capacity);
}

void VectorBuffer::AppendValue(const LogicalType& type, const Value& val,
                               VectorAppendMode append_mode) {
  auto new_size = Size() + 1;
  Reserve(new_size, append_mode);
  SetValue(type, v_size, val);
  SetVectorSize(new_size);
}

void VectorBuffer::Append(const Vector& source, const SelectionVector& sel,
                          idx_t append_size, VectorAppendMode append_mode) {
  auto current_size = Size();
  auto new_size = current_size + append_size;
  Reserve(new_size, append_mode);
  Copy(source, sel, 0, current_size, append_size);
  SetVectorSize(new_size);
}

void VectorBuffer::SetValue(const LogicalType& type, idx_t index,
                            const Value& val) {
  if (!val.IsNull() && val.type() != type) {
    SetValueInternal(type, index, val.DefaultCastAs(type));
  } else {
    SetValueInternal(type, index, val);
  }
}

void VectorBuffer::SetValueInternal(const LogicalType& type, idx_t index,
                                    const Value& val) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("SetValue not supported for this buffer type"));
}

void VectorBuffer::Copy(const Vector& source_p,
                        const SelectionVector& source_sel, idx_t source_offset,
                        idx_t target_offset, idx_t copy_count) {
  if (copy_count == 0) {
    return;
  }
  // traverse vector types until we have a flat / constant vector as source
  SelectionVector owned_sel;
  std::reference_wrapper<const SelectionVector> sel_ref(source_sel);
  std::reference_wrapper<const Vector> source_ref(source_p);
  bool finished = false;
  while (!finished) {
    auto& source = source_ref.get();
    auto& sel = sel_ref.get();
    switch (source.GetVectorType()) {
      case VectorType::DICTIONARY_VECTOR: {
        // dictionary vector: merge selection vectors
        auto& child = DictionaryVector::Child(source);
        auto& dict_sel = DictionaryVector::SelVector(source);
        // merge the selection vectors and verify the child
        if (sel.IsSet()) {
          owned_sel.Initialize(dict_sel.Slice(sel, copy_count, source_offset));
          sel_ref = owned_sel;
          source_offset = 0;
        } else {
          sel_ref = dict_sel;
        }
        source_ref = child;
        break;
      }
      case VectorType::CONSTANT_VECTOR:
        sel_ref = *ConstantVector::ZeroSelectionVector(copy_count, owned_sel);
        source_offset = 0;
        finished = true;
        break;
      case VectorType::FLAT_VECTOR:
        finished = true;
        break;
      default: {
        // for exotic types we flatten followed by copying - only the copied
        // rows are flattened, as e.g. list functions copy the children of every
        // list at a different offset
        SelectionVector range_sel(copy_count);
        for (idx_t i = 0; i < copy_count; i++) {
          range_sel.set_index(i, sel.get_index(source_offset + i));
        }
        Vector flattened_vector(Vector::Ref(source));
        flattened_vector.Flatten(range_sel, copy_count);
        Copy(flattened_vector, *FlatVector::IncrementalSelectionVector(), 0,
             target_offset, copy_count);
        return;
      }
    }
  }

  // copy over the nullmask
  auto& source = source_ref.get();
  auto& sel = sel_ref.get();
  auto source_type = source_ref.get().GetVectorType();
  D_ASSERT(source_type == VectorType::CONSTANT_VECTOR ||
           source_type == VectorType::FLAT_VECTOR);
  auto& validity = GetValidityMask();
  const auto target_end = target_offset + copy_count;
  if (target_end > validity.Capacity()) {
    validity.Resize(std::max(target_end, Capacity()));
  }
  if (source_type == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(source)) {
      validity.SetInvalidRange(target_offset, target_end);
    } else {
      validity.SliceInPlace(ValidityMask(copy_count), target_offset, 0,
                            copy_count);
    }
  } else {
    auto& smask = FlatVector::Validity(source);
    validity.CopySel(smask, sel, source_offset, target_offset, copy_count);
  }

  // now call CopyInternal to perform the copy of the data
  CopyInternal(source, sel, source_offset, target_offset, copy_count);
}

void VectorBuffer::CopyInternal(const Vector& source,
                                const SelectionVector& source_sel,
                                idx_t source_offset, idx_t target_offset,
                                idx_t copy_count) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Copying data into this buffer type is not supported"));
}

Value VectorBuffer::GetValue(const LogicalType& type, idx_t index) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unimplemented GetValue for this buffer type"));
}

void VectorBuffer::ReserveInternal(idx_t new_size) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG(
      "VectorBuffer::ReserveInternal not supported for this vector type"));
}

}  // namespace duckdb
