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

#include "iresearch/vector/vector.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>
#include <span>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/debug/verification_mode.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection_cache.hpp"
#include "iresearch/vector/sequence.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

enum class VectorConstructorAction {
  REFERENCE_VECTOR,
};

Vector::Vector(LogicalType type_p, std::shared_ptr<VectorBuffer> buffer_p)
  : type(std::move(type_p)), buffer(std::move(buffer_p)) {}

Vector::Vector(LogicalType type_p, idx_t capacity,
               VectorDataInitialization initialize)
  : type(std::move(type_p)) {
  Initialize(initialize, capacity);
}

Vector::Vector(LogicalType type_p, data_ptr_t dataptr, idx_t count)
  : type(std::move(type_p)) {
  if (!dataptr) {
    return;
  }
  if (!type.IsValid()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot create a vector of type INVALID!"));
  }
  if (type.IsNested()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Cannot create a nested vector from a single data pointer"));
  }
  if (type.InternalType() == PhysicalType::VARCHAR) {
    buffer = std::make_shared<VectorStringBuffer>(dataptr, count_t(count));
  } else {
    auto type_size = GetTypeIdSize(type.InternalType());
    buffer = std::make_shared<StandardVectorBuffer>(dataptr, count_t(count),
                                                    type_size);
  }
}

Vector::Vector(const VectorCache& cache) : type(cache.GetType()) {
  ResetFromCache(cache);
}

Vector::Vector(const Vector& other, VectorConstructorAction)
  : type(other.type) {
  Reference(other);
}

Vector::Vector(const Vector& other, const SelectionVector& sel, idx_t count)
  : type(other.type) {
  Slice(other, sel, count);
}

Vector::Vector(const Vector& other, idx_t offset, idx_t end)
  : type(other.type) {
  Slice(other, offset, end);
}

Vector::Vector(const Value& value, count_t count) : type(value.type()) {
  Reference(value, count);
}

Vector::Vector(Vector&& other) noexcept = default;

Vector Vector::Ref(const Vector& other) {
  return Vector(other, VectorConstructorAction::REFERENCE_VECTOR);
}

void Vector::Reference(const Value& value, count_t count) {
  ConstantVector::Reference(*this, value, count);
}

void Vector::Reference(const Vector& other) {
  if (other.GetType().id() != GetType().id()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Reference used on vector of different type (source ",
              GetType().ToString(), " referenced ", other.GetType().ToString(),
              ")"));
  }
  D_ASSERT(other.GetType() == GetType());
  ConstReference(other);
}

void CheckTypeIsReinterpretable(const LogicalType& a, const LogicalType& b) {
  if (RuntimeOptions::global_verification_mode !=
      DebugVerificationMode::VERIFY_VECTORS) {
    return;
  }
  bool left_is_nested = a.IsNested();
  bool right_is_nested = b.IsNested();
  if (left_is_nested != right_is_nested) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Reinterpret (", a.ToString(), " -> ", b.ToString(),
              ") - nested mismatch in reinterpret - either both need to be "
              "nested or neither should be nested"));
  }
  auto left_internal = a.InternalType();
  auto right_internal = b.InternalType();
  if (!left_is_nested) {
    // non-nested types - type size should be identical
    if (GetTypeIdSize(left_internal) != GetTypeIdSize(right_internal)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Vector::Reinterpret (", a.ToString(), " -> ", b.ToString(),
                ") - attempting to reinterpret between types with different "
                "type sizes"));
    }
    return;
  }
  if (left_internal != right_internal) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Reinterpret (", a.ToString(), " -> ", b.ToString(),
              ") - attempting to reinterpret between different nested types"));
  }
  // recurse into children
  switch (left_internal) {
    case PhysicalType::STRUCT: {
      auto& left_child_types = StructType::GetChildTypes(a);
      auto& right_child_types = StructType::GetChildTypes(b);
      if (left_child_types.size() != right_child_types.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Vector::Reinterpret (", a.ToString(), " -> ", b.ToString(),
                  ") - attempting to reinterpret between struct types of "
                  "different sizes"));
      }
      for (idx_t child_idx = 0; child_idx < left_child_types.size();
           ++child_idx) {
        CheckTypeIsReinterpretable(left_child_types[child_idx].second,
                                   right_child_types[child_idx].second);
      }
      break;
    }
    case PhysicalType::LIST: {
      auto& left_child_type = ListType::GetChildType(a);
      auto& right_child_type = ListType::GetChildType(b);
      CheckTypeIsReinterpretable(left_child_type, right_child_type);
      break;
    }
    case PhysicalType::ARRAY: {
      auto& left_child_type = ArrayType::GetChildType(a);
      auto& right_child_type = ArrayType::GetChildType(b);
      CheckTypeIsReinterpretable(left_child_type, right_child_type);
      break;
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported nested type in CheckTypeIsReinterpretable"));
  }
}

void Vector::Reinterpret(const Vector& other) {
  auto& this_type = GetType();
  auto& other_type = other.GetType();
  if (RuntimeOptions::global_verification_mode ==
      DebugVerificationMode::VERIFY_VECTORS) {
    CheckTypeIsReinterpretable(this_type, other_type);
  }
  ConstReference(other);
  if (GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      other_type != this_type) {
    Vector new_vector(this_type, nullptr);
    new_vector.Reinterpret(DictionaryVector::Child(other));
    auto& old_dict = downCast<DictionaryBuffer>(*buffer);
    auto new_entry = std::make_shared<DictionaryEntry>(std::move(new_vector));
    // reinterpret re-mints the entry; the id and global flag are one contract
    // and must survive together
    new_entry->id = old_dict.GetEntry().id;
    new_entry->global_dictionary = old_dict.GetEntry().global_dictionary;
    buffer = std::make_shared<DictionaryBuffer>(
      old_dict.GetSelVector(), old_dict.Capacity(), std::move(new_entry));
  }
}

void Vector::ConstReference(const Vector& other) const {
  if (buffer != other.buffer) {
    buffer = other.buffer;
  }
}

void Vector::ResetFromCache(const VectorCache& cache) {
  cache.ResetFromCache(*this);
}

void Vector::Slice(const Vector& other, idx_t offset, idx_t end) {
  buffer = other.buffer->Slice(GetType(), offset, end);
  if (!buffer) {
    buffer = other.buffer;
  }
}

void Vector::Slice(const Vector& other, const SelectionVector& sel,
                   idx_t count) {
  Reference(other);
  Slice(sel, count);
}

void Vector::Slice(const SelectionVector& sel, idx_t count) {
  if (!sel.IsSet() && count == size()) {
    // no-op: no selection vector, and the requested count matches the current
    // size
    return;
  }
  if (!buffer) {
    return;
  }
  auto new_buffer = buffer->Slice(GetType(), sel, count);
  if (new_buffer) {
    buffer = std::move(new_buffer);
  }
  FlatVector::SetSize(*this, count_t(count));
}

void Vector::Slice(const SelectionVector& sel, idx_t count, SelCache& cache) {
  if (!sel.IsSet() && count == size()) {
    return;
  }
  if (!buffer) {
    return;
  }
  auto new_buffer = buffer->SliceWithCache(cache, GetType(), sel, count);
  if (new_buffer) {
    buffer = std::move(new_buffer);
  }
  FlatVector::SetSize(*this, count_t(count));
}

void Vector::Dictionary(idx_t dictionary_size, const SelectionVector& sel,
                        idx_t count) {
  if (dictionary_size != size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Dictionary called with mismatching dictionary size"));
  }
  Slice(sel, count);
}

void Vector::Dictionary(const Vector& dict, idx_t dictionary_size,
                        const SelectionVector& sel, idx_t count) {
  if (dict.size() != dictionary_size) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Dictionary called with mismatching dictionary size"));
  }
  Reference(dict);
  Dictionary(dictionary_size, sel, count);
}

void Vector::Dictionary(std::shared_ptr<DictionaryEntry> reusable_dict,
                        const SelectionVector& sel, idx_t sel_count) {
  if (type.InternalType() == PhysicalType::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Struct vectors cannot be dictionaries"));
  }
  D_ASSERT(type == reusable_dict->data.GetType());
  buffer = std::make_shared<DictionaryBuffer>(sel, sel_count,
                                              std::move(reusable_dict));
}

void Vector::Initialize(VectorDataInitialization data_initialize,
                        idx_t capacity_p) {
  auto internal_type = type.InternalType();
  auto capacity = capacity_t(capacity_p);
  if (internal_type == PhysicalType::STRUCT) {
    buffer = std::make_shared<VectorStructBuffer>(type, capacity);
  } else if (internal_type == PhysicalType::LIST) {
    buffer = std::make_shared<VectorListBuffer>(capacity, type);
    if (data_initialize == VectorDataInitialization::ZERO_INITIALIZE) {
      auto data = buffer->GetData();
      memset(data, 0, capacity * sizeof(list_entry_t));
    }
  } else if (internal_type == PhysicalType::ARRAY) {
    buffer = std::make_shared<VectorArrayBuffer>(type, capacity);
  } else {
    auto type_size = GetTypeIdSize(internal_type);
    if (type_size == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Trying to create buffer for zero-length type"));
    }
    buffer = VectorBuffer::CreateStandardVector(type, capacity);
    if (data_initialize == VectorDataInitialization::ZERO_INITIALIZE) {
      auto data = buffer->GetData();
      memset(data, 0, capacity * type_size);
    }
  }
}

void Vector::AddAuxiliaryData(std::unique_ptr<AuxiliaryDataHolder> data) {
  buffer->AddAuxiliaryData(std::move(data));
}

void Vector::AddHeapReference(const Vector& other) {
  if (other.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    AddHeapReference(DictionaryVector::Child(other));
    return;
  }
  auto& auxiliary_data = other.buffer->GetAuxiliaryData();
  if (!auxiliary_data) {
    return;
  }
  AddAuxiliaryData(std::make_unique<AuxiliaryDataSetHolder>(auxiliary_data));
}

void Vector::Reserve(idx_t to_reserve_p) {
  auto reserve_size = VectorBuffer::GetReserveSize(to_reserve_p);
  if (!buffer) {
    Initialize(VectorDataInitialization::UNINITIALIZED, reserve_size);
    return;
  }
  auto capacity = buffer->Capacity();
  if (reserve_size <= capacity) {
    return;
  }
  buffer->Reserve(reserve_size, VectorAppendMode::ALLOW_RESIZE);
}

void Vector::Append(const Value& value, VectorAppendMode append_mode) {
  buffer->AppendValue(GetType(), value, append_mode);
}

void Vector::Append(const Vector& source, idx_t count,
                    VectorAppendMode append_mode) {
  buffer->Append(source, *FlatVector::IncrementalSelectionVector(), count,
                 append_mode);
}

void Vector::Append(const Vector& source, const SelectionVector& sel,
                    idx_t count, VectorAppendMode append_mode) {
  buffer->Append(source, sel, count, append_mode);
}

void Vector::Copy(const Vector& source, const SelectionVector& source_sel,
                  idx_t source_offset, idx_t target_offset, idx_t copy_count) {
  D_ASSERT(source.GetType() == GetType());
  buffer->Copy(source, source_sel, source_offset, target_offset, copy_count);
}

void Vector::SetValue(idx_t index, const Value& val) {
  StackDepth::Check();
  buffer->SetValue(GetType(), index, val);
}

Value Vector::GetValueInternal(const Vector& v_p, idx_t index_p) {
  StackDepth::Check();
  return v_p.buffer->GetValue(v_p.GetType(), index_p);
}

Value Vector::GetValue(const Vector& v_p, idx_t index_p) {
  auto value = GetValueInternal(v_p, index_p);
  if (v_p.GetType().IsNamed() || v_p.GetType().HasExtensionInfo()) {
    value = value.WithType(v_p.GetType());
  }
  D_ASSERT(v_p.GetType() == value.type());
  return value;
}

Value Vector::GetValue(idx_t index) const { return GetValue(*this, index); }

// LCOV_EXCL_START
std::string_view VectorTypeToString(VectorType type) {
  return absl::StripSuffix(magic_enum::enum_name(type), "_VECTOR");
}

idx_t Vector::GetDataSize() const { return GetDataSize(size()); }

idx_t Vector::GetDataSize(idx_t count) const {
  if (!buffer) {
    return 0;
  }
  return Buffer().GetDataSize(type, count);
}

idx_t Vector::GetAllocationSize() const {
  if (!buffer) {
    return 0;
  }
  return Buffer().GetAllocationSize();
}

std::string Vector::ToString() const {
  auto count = size();
  return absl::StrCat(VectorTypeToString(GetVectorType()), " ",
                      GetType().ToString(), ": ", count, " = [ ",
                      Buffer().ToString(GetType(), count), "]");
}

// LCOV_EXCL_STOP

void Vector::Flatten() const {
  StackDepth::Check();
  auto new_buffer = Buffer().Flatten(GetType());
  if (new_buffer) {
    buffer = std::move(new_buffer);
  }
}

void Vector::Flatten(const SelectionVector& sel, idx_t count) const {
  StackDepth::Check();
  auto new_buffer = Buffer().FlattenSlice(GetType(), sel, count);
  if (new_buffer) {
    buffer = std::move(new_buffer);
  }
}

void Vector::ToUnifiedFormat(UnifiedVectorFormat& format) const {
  format.physical_type = GetType().InternalType();
  auto vtype = GetVectorType();
  if (vtype != VectorType::FLAT_VECTOR &&
      vtype != VectorType::CONSTANT_VECTOR &&
      vtype != VectorType::DICTIONARY_VECTOR) {
    // FSST/SEQUENCE/SHREDDED: flatten first so the buffer can provide unified
    // format
    Flatten();
  }
  Buffer().ToUnifiedFormat(format);
}

void Vector::RecursiveToUnifiedFormat(const Vector& input,
                                      RecursiveUnifiedVectorFormat& data) {
  input.ToUnifiedFormat(data.unified);
  data.logical_type = input.GetType();

  if (input.GetType().InternalType() == PhysicalType::LIST) {
    data.children.resize(1);
    RecursiveToUnifiedFormat(ListVector::GetChild(input), data.children[0]);
  } else if (input.GetType().InternalType() == PhysicalType::ARRAY) {
    data.children.resize(1);
    RecursiveToUnifiedFormat(ArrayVector::GetChild(input), data.children[0]);
  } else if (input.GetType().InternalType() == PhysicalType::STRUCT) {
    auto& children = StructVector::GetEntries(input);
    data.children.resize(children.size());
    for (idx_t i = 0; i < children.size(); i++) {
      RecursiveToUnifiedFormat(children[i], data.children[i]);
    }
  } else {
    data.children.clear();
  }
}

void Vector::Sequence(int64_t start, int64_t increment, idx_t count) {
  this->buffer =
    std::make_shared<SequenceBuffer>(start, increment, count_t(count));
}

void Vector::Shred(Vector& shredded_data, idx_t capacity) {
  if (GetType().id() != LogicalTypeId::VARIANT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Shred can only be used on variant vectors"));
  }
  auto& shredded_type = shredded_data.GetType();
  if (shredded_type.id() != LogicalTypeId::STRUCT ||
      StructType::GetChildCount(shredded_type) != 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Vector::Shred parameter must be a struct with two children"));
  }
  this->buffer =
    std::make_shared<ShreddedVectorBuffer>(shredded_data, count_t(capacity));
}

namespace {

struct SerializedPart {
  const Vector* vector = nullptr;
  UnifiedVectorFormat format;
  idx_t count = 0;
};

bool IsSerializedFlat(const LogicalType& type) {
  const auto physical = type.InternalType();
  return type.id() != LogicalTypeId::GEOMETRY &&
         (TypeIsConstantSize(physical) || physical == PhysicalType::VARCHAR);
}

template<typename PUT, typename ALLOC, typename FILL>
void FillPart(PUT& put, ALLOC& alloc, idx_t size, FILL fill) {
  if (size == 0) {
    return;
  }
  if (const auto target = alloc(size)) {
    fill(target);
    return;
  }
  const auto temp = std::make_unique_for_overwrite<data_t[]>(size);
  fill(temp.get());
  put(temp.get(), size);
}

void WriteValidity(Serializer& serializer,
                   std::span<const SerializedPart> parts, idx_t count) {
  const auto size = ValidityMask::ValidityMaskSize(count);
  serializer.WritePropertyInParts(
    101, "validity", size, [&](auto put, auto alloc) {
      FillPart(put, alloc, size, [&](data_ptr_t target) {
        auto word = ~validity_t(0);
        idx_t bit = 0;
        for (const auto& part : parts) {
          for (idx_t i = 0; i < part.count; i++) {
            if (!part.format.validity.RowIsValid(
                  part.format.sel->get_index(i))) {
              word &= ~(validity_t(1) << bit);
            }
            if (++bit != ValidityMask::BITS_PER_VALUE) {
              continue;
            }
            Store<validity_t>(word, target);
            target += sizeof(validity_t);
            word = ~validity_t(0);
            bit = 0;
          }
        }
        if (bit != 0) {
          Store<validity_t>(word, target);
        }
      });
    });
}

void WriteFixedSize(Serializer& serializer, PhysicalType physical,
                    std::span<const SerializedPart> parts, idx_t count) {
  const auto width = GetTypeIdSize(physical);
  serializer.WritePropertyInParts(
    102, "data", width * count, [&](auto put, auto alloc) {
      for (const auto& part : parts) {
        const auto bytes = width * part.count;
        if (part.vector->GetVectorType() == VectorType::FLAT_VECTOR &&
            !part.format.validity.CanHaveNull()) {
          put(FlatVector::GetData(*part.vector), bytes);
          continue;
        }
        FillPart(put, alloc, bytes, [&](data_ptr_t target) {
          VectorOperations::WriteToStorage(*part.vector, target);
        });
      }
    });
}

void WriteStrings(Serializer& serializer, std::span<const SerializedPart> parts,
                  idx_t count) {
  const auto for_each = [&](auto&& visit) {
    for (const auto& part : parts) {
      const auto strings = UnifiedVectorFormat::GetData<string_t>(part.format);
      for (idx_t i = 0; i < part.count; i++) {
        const auto idx = part.format.sel->get_index(i);
        visit(part.format.validity.RowIsValid(idx) ? &strings[idx] : nullptr);
      }
    }
  };
  idx_t byte_data_length = 0;
  for_each([&](const string_t* str) {
    if (str) {
      byte_data_length += str->GetSize();
    }
  });
  serializer.WriteProperty(107, "byte_data_length",
                           optional_idx(byte_data_length));
  const auto length_data_length = sizeof(uint32_t) * count;
  serializer.WritePropertyInParts(
    108, "length_data", length_data_length, [&](auto put, auto alloc) {
      FillPart(put, alloc, length_data_length, [&](data_ptr_t target) {
        for_each([&](const string_t* str) {
          Store<uint32_t>(str ? UnsafeNumericCast<uint32_t>(str->GetSize()) : 0,
                          target);
          target += sizeof(uint32_t);
        });
      });
    });
  serializer.WritePropertyInParts(
    109, "byte_data", byte_data_length, [&](auto put, auto alloc) {
      FillPart(put, alloc, byte_data_length, [&](data_ptr_t target) {
        for_each([&](const string_t* str) {
          if (str) {
            memcpy(target, str->GetData(), str->GetSize());
            target += str->GetSize();
          }
        });
      });
    });
}

void WriteFlat(Serializer& serializer, const LogicalType& type,
               std::span<const SerializedPart> parts, idx_t count) {
  bool has_validity_mask = false;
  for (const auto& part : parts) {
    has_validity_mask = has_validity_mask ||
                        (part.count > 0 && part.format.validity.CanHaveNull());
  }
  serializer.WriteProperty(100, "has_validity_mask", has_validity_mask);
  if (has_validity_mask) {
    WriteValidity(serializer, parts, count);
  }
  const auto physical = type.InternalType();
  if (TypeIsConstantSize(physical)) {
    WriteFixedSize(serializer, physical, parts, count);
  } else {
    WriteStrings(serializer, parts, count);
  }
}

}  // namespace

void Vector::SerializeParts(Serializer& serializer, const LogicalType& type,
                            std::span<const Vector* const> parts) {
  idx_t count = 0;
  for (const auto* part : parts) {
    count += part->size();
  }
  if (!IsSerializedFlat(type)) {
    Vector joined(type, count);
    for (const auto* part : parts) {
      joined.Append(*part, part->size());
    }
    joined.Serialize(serializer);
    return;
  }
  std::vector<SerializedPart> serialized(parts.size());
  for (idx_t i = 0; i < parts.size(); i++) {
    serialized[i].vector = parts[i];
    serialized[i].count = parts[i]->size();
    parts[i]->ToUnifiedFormat(serialized[i].format);
  }
  WriteFlat(serializer, type, serialized, count);
}

// FIXME: This should ideally be const
void Vector::Serialize(Serializer& serializer, bool compressed_serialization) {
  auto& logical_type = GetType();

  auto count = size();
  UnifiedVectorFormat vdata;

  if (compressed_serialization &&
      GetVectorType() == VectorType::CONSTANT_VECTOR && count >= 1) {
    serializer.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
    // Resize to 1 so that size() == count == 1 during the recursive call, then
    // restore
    FlatVector::SetSize(*this, 1);
    Vector::Serialize(serializer, false);  // just serialize one value
    FlatVector::SetSize(*this, count);
    return;
  }
  if (buffer && buffer->TrySerialize(serializer, logical_type,
                                     compressed_serialization)) {
    return;
  }
  ToUnifiedFormat(vdata);
  if (IsSerializedFlat(logical_type)) {
    const SerializedPart part{
      .vector = this, .format = std::move(vdata), .count = count};
    WriteFlat(serializer, logical_type, {&part, 1}, count);
    return;
  }

  if (logical_type.id() == LogicalTypeId::GEOMETRY) {
    serializer.WriteProperty<GeometryStorageType>(99, "geometry_format",
                                                  GeometryStorageType::WKB);
  }

  const bool has_validity_mask = (count > 0) && vdata.validity.CanHaveNull();
  serializer.WriteProperty(100, "has_validity_mask", has_validity_mask);
  if (has_validity_mask) {
    ValidityMask flat_mask(count);
    flat_mask.Initialize();
    for (idx_t i = 0; i < count; ++i) {
      auto row_idx = vdata.sel->get_index(i);
      flat_mask.Set(i, vdata.validity.RowIsValid(row_idx));
    }
    serializer.WriteProperty(101, "validity",
                             const_data_ptr_cast(flat_mask.GetData()),
                             flat_mask.ValidityMaskSize(count));
  }
  if (logical_type.id() == LogicalTypeId::GEOMETRY) {
    auto geoms = UnifiedVectorFormat::GetData<string_t>(vdata);

    // Serialize as WKB format
    serializer.WriteList(
      102, "data", count, [&](Serializer::List& list, idx_t i) {
        auto idx = vdata.sel->get_index(i);
        auto wkb =
          !vdata.validity.RowIsValid(idx) ? NullValue<string_t>() : geoms[idx];
        list.WriteElement(wkb);
      });
  } else {
    switch (logical_type.InternalType()) {
      case PhysicalType::STRUCT: {
        auto& entries = StructVector::GetEntries(*this);

        // Serialize entries as a list
        serializer.WriteList(103, "children", entries.size(),
                             [&](Serializer::List& list, idx_t i) {
                               list.WriteObject([&](Serializer& object) {
                                 entries[i].Serialize(object,
                                                      compressed_serialization);
                               });
                             });
        break;
      }
      case PhysicalType::LIST: {
        auto& child = ListVector::GetChildMutable(*this);
        auto list_size = ListVector::GetListSize(*this);

        // serialize the list entries in a flat array
        auto entries = std::make_unique_for_overwrite<list_entry_t[]>(count);
        auto source_array = UnifiedVectorFormat::GetData<list_entry_t>(vdata);
        for (idx_t i = 0; i < count; i++) {
          auto idx = vdata.sel->get_index(i);
          auto source = source_array[idx];
          if (vdata.validity.RowIsValid(idx)) {
            entries[i].offset = source.offset;
            entries[i].length = source.length;
          } else {
            entries[i].offset = 0;
            entries[i].length = 0;
          }
        }
        serializer.WriteProperty(104, "list_size", list_size);
        serializer.WriteList(
          105, "entries", count, [&](Serializer::List& list, idx_t i) {
            list.WriteObject([&](Serializer& object) {
              object.WriteProperty(100, "offset", entries[i].offset);
              object.WriteProperty(101, "length", entries[i].length);
            });
          });
        serializer.WriteObject(106, "child", [&](Serializer& object) {
          child.Serialize(object, compressed_serialization);
        });
        break;
      }
      case PhysicalType::ARRAY: {
        Vector serialized_vector(Vector::Ref(*this));
        serialized_vector.Flatten();

        auto& child = ArrayVector::GetChildMutable(serialized_vector);
        auto array_size = ArrayType::GetSize(serialized_vector.GetType());
        serializer.WriteProperty<uint64_t>(103, "array_size", array_size);
        serializer.WriteObject(104, "child", [&](Serializer& object) {
          child.Serialize(object, compressed_serialization);
        });
        break;
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unimplemented variable width type for Vector::Serialize!"));
    }
  }
}

class StringDeserializeHolder : public AuxiliaryDataHolder {
 public:
  explicit StringDeserializeHolder(idx_t size) {
    data = std::unique_ptr<data_t[]>(new data_t[size]);
  }
  std::unique_ptr<data_t[]> data;
};

void Vector::Deserialize(Deserializer& deserializer, idx_t count) {
  auto& logical_type = GetType();

  const auto vtype =  // older versions that only supported flat vectors did not
                      // serialize vector_type,
    deserializer.ReadPropertyWithExplicitDefault<VectorType>(
      90, "vector_type", VectorType::FLAT_VECTOR);

  // first handle deserialization of compressed vector types
  if (vtype == VectorType::CONSTANT_VECTOR) {
    Vector::Deserialize(deserializer, 1);  // read a vector of size 1
    Vector::SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  } else if (vtype != VectorType::FLAT_VECTOR) {
    buffer =
      VectorBuffer::Deserialize(deserializer, vtype, logical_type, count);
    return;
  }

  if (logical_type.id() == LogicalTypeId::GEOMETRY &&
      deserializer.ReadProperty<GeometryStorageType>(99, "geometry_format") !=
        GeometryStorageType::WKB) {
    deserializer.ThrowInvalid(
      "Unsupported geometry format in vector serialization");
  }

  auto& validity = FlatVector::ValidityMutable(*this);
  auto validity_count = std::max<idx_t>(count, STANDARD_VECTOR_SIZE);
  validity.Reset(validity_count);
  const auto has_validity_mask =
    deserializer.ReadProperty<bool>(100, "has_validity_mask");
  if (has_validity_mask) {
    validity.Initialize(validity_count);
    deserializer.ReadProperty(101, "validity",
                              data_ptr_cast(validity.GetData()),
                              validity.ValidityMaskSize(count));
  }

  if (TypeIsConstantSize(logical_type.InternalType())) {
    // constant size type: read fixed amount of data
    auto column_size = GetTypeIdSize(logical_type.InternalType()) * count;
    FlatVector::SetSize(*this, count);
    deserializer.ReadProperty(102, "data", FlatVector::GetDataMutable(*this),
                              column_size);
  } else if (logical_type.id() == LogicalTypeId::GEOMETRY) {
    auto blobs = FlatVector::GetDataMutable<string_t>(*this);
    deserializer.ReadList(102, "data", [&](Deserializer::List& list, idx_t i) {
      auto geom = list.ReadElement<std::string>();
      if (validity.RowIsValid(i)) {
        blobs[i] = StringVector::AddStringOrBlob(*this, geom);
      }
    });
  } else {
    switch (logical_type.InternalType()) {
      case PhysicalType::VARCHAR: {
        auto strings = FlatVector::GetDataMutable<string_t>(*this);
        auto byte_data_length =
          deserializer.ReadProperty<optional_idx>(107, "byte_data_length")
            .GetIndex();
        auto length_data_length = count * sizeof(uint32_t);
        auto length_data =
          std::make_unique_for_overwrite<data_t[]>(length_data_length);
        deserializer.ReadProperty(108, "length_data", length_data.get(),
                                  length_data_length);

        auto byte_data_buffer =
          std::make_unique<StringDeserializeHolder>(byte_data_length);
        // directly read into a string buffer we can glue to the vector
        deserializer.ReadProperty(
          109, "byte_data", byte_data_buffer->data.get(), byte_data_length);
        auto lengths_read_ptr = reinterpret_cast<uint32_t*>(length_data.get());
        auto byte_read_ptr =
          reinterpret_cast<const char*>(byte_data_buffer->data.get());
        StringVector::AddAuxiliaryData(*this, std::move(byte_data_buffer));

        for (idx_t i = 0; i < count; ++i) {
          if (!validity.RowIsValid(i)) {
            continue;
          }
          strings[i] = string_t(byte_read_ptr, lengths_read_ptr[i]);
          byte_read_ptr += lengths_read_ptr[i];
        }
        break;
      }
      case PhysicalType::STRUCT: {
        auto& entries = StructVector::GetEntries(*this);
        // Deserialize entries as a list
        deserializer.ReadList(
          103, "children", [&](Deserializer::List& list, idx_t i) {
            list.ReadObject(
              [&](Deserializer& obj) { entries[i].Deserialize(obj, count); });
          });
        break;
      }
      case PhysicalType::LIST: {
        // Read the list size
        auto list_size = deserializer.ReadProperty<uint64_t>(104, "list_size");
        ListVector::Reserve(*this, list_size);
        ListVector::SetListSize(*this, list_size);

        // Read the entries
        auto list_entries = FlatVector::GetDataMutable<list_entry_t>(*this);
        deserializer.ReadList(105, "entries",
                              [&](Deserializer::List& list, idx_t i) {
                                list.ReadObject([&](Deserializer& obj) {
                                  list_entries[i].offset =
                                    obj.ReadProperty<uint64_t>(100, "offset");
                                  list_entries[i].length =
                                    obj.ReadProperty<uint64_t>(101, "length");
                                });
                              });

        // Read the child vector
        deserializer.ReadObject(106, "child", [&](Deserializer& obj) {
          auto& child = ListVector::GetChildMutable(*this);
          child.Deserialize(obj, list_size);
        });
        break;
      }
      case PhysicalType::ARRAY: {
        auto array_size =
          deserializer.ReadProperty<uint64_t>(103, "array_size");
        deserializer.ReadObject(104, "child", [&](Deserializer& obj) {
          auto& child = ArrayVector::GetChildMutable(*this);
          child.Deserialize(obj, array_size * count);
        });
        break;
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Unimplemented variable width type for Vector::Deserialize!"));
    }
  }
}

void Vector::SetVectorType(VectorType new_vector_type) {
  if (new_vector_type != VectorType::FLAT_VECTOR &&
      new_vector_type != VectorType::CONSTANT_VECTOR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("SetVectorType can only be used with FLAT / CONSTANT vectors"));
  }
  if (buffer) {
    // FIXME: should we allow vectors without a buffer?
    BufferMutable().SetVectorType(new_vector_type);
  }
}

void Vector::FlattenAndSetConstant() {
  if (GetVectorType() != VectorType::FLAT_VECTOR &&
      GetVectorType() != VectorType::CONSTANT_VECTOR) {
    Flatten();
  }
  // Struct buffers propagate vector type changes to their children. A flat or
  // constant struct vector can still contain non-flat descendants, e.g. after
  // slicing a list of structs, so normalize only those descendants first.
  if (GetType().InternalType() == PhysicalType::STRUCT) {
    downCast<VectorStructBuffer>(BufferMutable())
      .PrepareChildrenForSetConstant();
  }
  SetVectorType(VectorType::CONSTANT_VECTOR);
}

void Vector::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  if (RuntimeOptions::global_verification_mode !=
      DebugVerificationMode::VERIFY_VECTORS) {
    return;
  }
  if (!buffer) {
    return;
  }
  buffer->Verify(GetType());
#endif
}

void Vector::Verify(const SelectionVector& sel, idx_t count) const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  if (RuntimeOptions::global_verification_mode !=
      DebugVerificationMode::VERIFY_VECTORS) {
    return;
  }
  if (!buffer) {
    return;
  }
  buffer->Verify(GetType(), sel, count);
#endif
}

void Vector::DebugTransformToDictionary(Vector& vector) {
  const auto count = vector.size();
  if (count == 0) {
    return;
  }
  if (vector.GetVectorType() != VectorType::FLAT_VECTOR) {
    // only supported for flat vectors currently
    return;
  }
  // convert vector to dictionary vector
  // first create an inverted vector of twice the size with NULL values every
  // other value i.e. [1, 2, 3] is converted into [NULL, 3, NULL, 2, NULL, 1]
  idx_t verify_count = count * 2;
  SelectionVector inverted_sel(verify_count);
  idx_t offset = 0;
  for (idx_t i = 0; i < count; i++) {
    idx_t current_index = count - i - 1;
    inverted_sel.set_index(offset++, current_index);
    inverted_sel.set_index(offset++, current_index);
  }
  auto reusable_dict =
    DictionaryVector::CreateReusableDictionary(vector.type, verify_count);
  auto& inverted_vector = reusable_dict->data;
  inverted_vector.Slice(vector, inverted_sel, verify_count);
  inverted_vector.Flatten();
  // now insert the NULL values at every other position
  for (idx_t i = 0; i < count; i++) {
    FlatVector::SetNull(inverted_vector, i * 2, true);
  }
  // construct the selection vector pointing towards the original values
  // we start at the back, (verify_count - 1) and move backwards
  SelectionVector original_sel(count);
  offset = 0;
  for (idx_t i = 0; i < count; i++) {
    original_sel.set_index(offset++, verify_count - 1 - i * 2);
  }
  // now slice the inverted vector with the inverted selection vector
  if (vector.GetType().InternalType() == PhysicalType::STRUCT) {
    // Reusable dictionary API does not work for STRUCT
    vector.Dictionary(inverted_vector, verify_count, original_sel, count);
  } else {
    vector.Dictionary(reusable_dict, original_sel, count);
  }
  vector.Verify();
}

void Vector::DebugShuffleNestedVector(Vector& vector) {
  const auto count = vector.size();
  switch (vector.GetType().id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::STRUCT: {
      auto& entries = StructVector::GetEntries(vector);
      // recurse into child elements
      for (auto& entry : entries) {
        Vector::DebugShuffleNestedVector(entry);
      }
      break;
    }
    case LogicalTypeId::LIST: {
      if (vector.GetVectorType() != VectorType::FLAT_VECTOR) {
        break;
      }
      auto list_entries = FlatVector::GetDataMutable<list_entry_t>(vector);
      idx_t child_count = 0;
      for (idx_t r = 0; r < count; r++) {
        if (FlatVector::IsNull(vector, r)) {
          continue;
        }
        child_count += list_entries[r].length;
      }
      if (child_count == 0) {
        break;
      }
      auto& child_vector = ListVector::GetChildMutable(vector);
      // reverse the order of all lists
      SelectionVector child_sel(child_count);
      idx_t position = child_count;
      for (idx_t r = 0; r < count; r++) {
        if (FlatVector::IsNull(vector, r)) {
          continue;
        }
        // move this list to the back
        position -= list_entries[r].length;
        for (idx_t k = 0; k < list_entries[r].length; k++) {
          child_sel.set_index(position + k, list_entries[r].offset + k);
        }
        // adjust the offset to this new position
        list_entries[r].offset = position;
      }
      child_vector.Slice(child_sel, child_count);
      child_vector.Flatten();
      ListVector::SetListSize(vector, child_count);

      // recurse into child elements
      Vector::DebugShuffleNestedVector(child_vector);
      break;
    }
    default:
      break;
  }
}

}  // namespace duckdb
