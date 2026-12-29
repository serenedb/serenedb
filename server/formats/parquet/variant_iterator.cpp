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

#include "server/formats/parquet/variant_iterator.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <string_view>
#include <type_traits>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

//! Throw if reading 'size' bytes starting at 'ptr' would read past the end of
//! the value buffer
void CheckBinaryRead(const_data_ptr_t ptr, idx_t size, const_data_ptr_t end) {
  if (ptr + size > end) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Data corruption detected, read of length_in_bytes (", size,
              ") would exceed buffer capacity"));
  }
}

//! Read a little-endian unsigned integer of 1 to 4 bytes that is known to lie
//! inside the value buffer
idx_t LoadVarLE(uint32_t size, const_data_ptr_t ptr) {
  switch (size) {
    case 1:
      return *ptr;
    case 2:
      return Load<uint16_t>(ptr);
    case 3:
      return Load<uint16_t>(ptr) | static_cast<idx_t>(ptr[2]) << 16;
    default:
      D_ASSERT(size == 4);
      return Load<uint32_t>(ptr);
  }
}

//! Read a fixed-width little-endian value, bounds-checked against 'end'
template<typename T>
T LoadChecked(const_data_ptr_t ptr, const_data_ptr_t end) {
  CheckBinaryRead(ptr, sizeof(T), end);
  return Load<T>(ptr);
}

//! Lazy reader over a Spark variant-encoded OBJECT (the value starts at its
//! header byte). All structural reads are bounds-checked against 'end' (one
//! past the end of the 'value' blob).
struct BinaryObjectReader {
  BinaryObjectReader(const VariantMetadata& metadata,
                     const_data_ptr_t value_start, const_data_ptr_t end)
    : metadata(metadata), end(end) {
    auto value_metadata = VariantValueMetadata::FromHeaderByte(value_start[0]);
    D_ASSERT(value_metadata.basic_type == VariantBasicType::OBJECT);
    field_id_size = value_metadata.field_id_size;
    field_offset_size = value_metadata.field_offset_size;
    auto data = value_start + 1;
    if (value_metadata.is_large) {
      count = LoadChecked<uint32_t>(data, end);
      data += sizeof(uint32_t);
    } else {
      count = LoadChecked<uint8_t>(data, end);
      data += sizeof(uint8_t);
    }
    CheckBinaryRead(
      data, count * field_id_size + (count + 1) * field_offset_size, end);
    field_ids = data;
    field_offsets = data + (count * field_id_size);
    values =
      field_offsets + (NumericCast<idx_t>(count + 1) * field_offset_size);
  }

  string_t Key(idx_t i) const {
    D_ASSERT(i < count);
    const auto field_id =
      LoadVarLE(field_id_size, field_ids + (i * field_id_size));
    if (field_id >= metadata.strings.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Corrupted VARIANT 'value' buffer"));
    }
    auto& key = metadata.strings[field_id];
    return string_t(key.c_str(), NumericCast<uint32_t>(key.size()));
  }
  const_data_ptr_t Child(idx_t i) const {
    D_ASSERT(i < count);
    auto child = values + LoadVarLE(field_offset_size,
                                    field_offsets + (i * field_offset_size));
    //! The child's header byte must be readable
    CheckBinaryRead(child, 1, end);
    return child;
  }

  const VariantMetadata& metadata;
  const_data_ptr_t end;
  const_data_ptr_t field_ids;
  const_data_ptr_t field_offsets;
  const_data_ptr_t values;
  uint32_t field_id_size;
  uint32_t field_offset_size;
  idx_t count;
};

//! Lazy reader over a Spark variant-encoded ARRAY (the value starts at its
//! header byte). All structural reads are bounds-checked against 'end' (one
//! past the end of the 'value' blob).
struct BinaryArrayReader {
  BinaryArrayReader(const_data_ptr_t value_start, const_data_ptr_t end)
    : end(end) {
    auto value_metadata = VariantValueMetadata::FromHeaderByte(value_start[0]);
    D_ASSERT(value_metadata.basic_type == VariantBasicType::ARRAY);
    field_offset_size = value_metadata.field_offset_size;
    auto data = value_start + 1;
    if (value_metadata.is_large) {
      count = LoadChecked<uint32_t>(data, end);
      data += sizeof(uint32_t);
    } else {
      count = LoadChecked<uint8_t>(data, end);
      data += sizeof(uint8_t);
    }
    CheckBinaryRead(data, (count + 1) * field_offset_size, end);
    field_offsets = data;
    values =
      field_offsets + (NumericCast<idx_t>(count + 1) * field_offset_size);
  }

  const_data_ptr_t end;
  const_data_ptr_t field_offsets;
  const_data_ptr_t values;
  uint32_t field_offset_size;
  idx_t count;
};

//! The VariantLogicalType of a (valid) shredded leaf at logical position
//! 'index'. Mirrors the writer's type mapping; note BINARY is kept as a BLOB so
//! the type is preserved (the base64 conversion happens only when serializing
//! the VARIANT to JSON).
VariantLogicalType ShreddedLeafTypeId(const ShreddedGroupView& view,
                                      idx_t index) {
  switch (view.typed_type.id()) {
    case LogicalTypeId::BOOLEAN: {
      auto leaf_index = view.leaf_format.sel->get_index(index);
      return UnifiedVectorFormat::GetData<bool>(view.leaf_format)[leaf_index]
               ? VariantLogicalType::BOOL_TRUE
               : VariantLogicalType::BOOL_FALSE;
    }
    case LogicalTypeId::TINYINT:
      return VariantLogicalType::INT8;
    case LogicalTypeId::SMALLINT:
      return VariantLogicalType::INT16;
    case LogicalTypeId::INTEGER:
      return VariantLogicalType::INT32;
    case LogicalTypeId::BIGINT:
      return VariantLogicalType::INT64;
    case LogicalTypeId::FLOAT:
      return VariantLogicalType::FLOAT;
    case LogicalTypeId::DOUBLE:
      return VariantLogicalType::DOUBLE;
    case LogicalTypeId::DECIMAL:
      return VariantLogicalType::DECIMAL;
    case LogicalTypeId::DATE:
      return VariantLogicalType::DATE;
    case LogicalTypeId::TIME:
      return VariantLogicalType::TIME_MICROS;
    case LogicalTypeId::TIMESTAMP_TZ:
      return VariantLogicalType::TIMESTAMP_MICROS_TZ;
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return VariantLogicalType::TIMESTAMP_NANOS_TZ;
    case LogicalTypeId::TIMESTAMP:
      return VariantLogicalType::TIMESTAMP_MICROS;
    case LogicalTypeId::TIMESTAMP_NS:
      return VariantLogicalType::TIMESTAMP_NANOS;
    case LogicalTypeId::BLOB:
      return VariantLogicalType::BLOB;
    case LogicalTypeId::VARCHAR:
      return VariantLogicalType::VARCHAR;
    case LogicalTypeId::UUID:
      return VariantLogicalType::UUID;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Variant shredding on type: '", view.typed_type.ToString(),
                "' is not implemented"));
  }
}

//! The VariantLogicalType of a Spark variant-encoded value (the value starts at
//! its header byte)
VariantLogicalType BinaryTypeId(const_data_ptr_t data) {
  auto value_metadata = VariantValueMetadata::FromHeaderByte(data[0]);
  switch (value_metadata.basic_type) {
    case VariantBasicType::SHORT_STRING:
      return VariantLogicalType::VARCHAR;
    case VariantBasicType::OBJECT:
      return VariantLogicalType::OBJECT;
    case VariantBasicType::ARRAY:
      return VariantLogicalType::ARRAY;
    case VariantBasicType::PRIMITIVE:
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected VariantBasicType"));
  }
  switch (value_metadata.primitive_type) {
    case VariantPrimitiveType::NULL_TYPE:
      return VariantLogicalType::VARIANT_NULL;
    case VariantPrimitiveType::BOOLEAN_TRUE:
      return VariantLogicalType::BOOL_TRUE;
    case VariantPrimitiveType::BOOLEAN_FALSE:
      return VariantLogicalType::BOOL_FALSE;
    case VariantPrimitiveType::INT8:
      return VariantLogicalType::INT8;
    case VariantPrimitiveType::INT16:
      return VariantLogicalType::INT16;
    case VariantPrimitiveType::INT32:
      return VariantLogicalType::INT32;
    case VariantPrimitiveType::INT64:
      return VariantLogicalType::INT64;
    case VariantPrimitiveType::DOUBLE:
      return VariantLogicalType::DOUBLE;
    case VariantPrimitiveType::FLOAT:
      return VariantLogicalType::FLOAT;
    case VariantPrimitiveType::DECIMAL4:
    case VariantPrimitiveType::DECIMAL8:
    case VariantPrimitiveType::DECIMAL16:
      return VariantLogicalType::DECIMAL;
    case VariantPrimitiveType::DATE:
      return VariantLogicalType::DATE;
    case VariantPrimitiveType::TIMESTAMP_MICROS:
      return VariantLogicalType::TIMESTAMP_MICROS_TZ;
    case VariantPrimitiveType::TIMESTAMP_NTZ_MICROS:
      return VariantLogicalType::TIMESTAMP_MICROS;
    case VariantPrimitiveType::BINARY:
      //! Keep the raw bytes as a BLOB so the type is preserved (base64
      //! conversion happens at JSON time)
      return VariantLogicalType::BLOB;
    case VariantPrimitiveType::STRING:
      return VariantLogicalType::VARCHAR;
    case VariantPrimitiveType::TIME_NTZ_MICROS:
      return VariantLogicalType::TIME_MICROS;
    case VariantPrimitiveType::TIMESTAMP_NANOS:
      return VariantLogicalType::TIMESTAMP_NANOS_TZ;
    case VariantPrimitiveType::TIMESTAMP_NTZ_NANOS:
      return VariantLogicalType::TIMESTAMP_NANOS;
    case VariantPrimitiveType::UUID:
      return VariantLogicalType::UUID;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Variant PrimitiveType (",
                              static_cast<int>(value_metadata.primitive_type),
                              ") is not supported"));
  }
}

//! The implied precision of a decimal value: floor(log10(val)) + 1
template<typename T>
uint32_t ComputeDecimalWidth(T value) {
  if (value == 0) {
    return 1;
  }
  // |min| might not fit in signed T; use unsigned wrap.
  using unsigned_t = std::make_unsigned_t<T>;
  unsigned_t abs_val = 0;
  if (value < 0) {
    abs_val = static_cast<unsigned_t>(0) - static_cast<unsigned_t>(value);
  } else {
    abs_val = static_cast<unsigned_t>(value);
  }
  return static_cast<uint32_t>(floor(log10(static_cast<double>(abs_val))) + 1);
}

//! Whether T is a physical storage type a DECIMAL value can be re-encoded into
template<typename T>
struct IsDecimalStorage : std::false_type {};
template<>
struct IsDecimalStorage<int16_t> : std::true_type {};
template<>
struct IsDecimalStorage<int32_t> : std::true_type {};
template<>
struct IsDecimalStorage<int64_t> : std::true_type {};
template<>
struct IsDecimalStorage<hugeint_t> : std::true_type {};

template<typename T, typename SRC>
T CastDecimalValue(SRC value) {
  if constexpr (std::is_same<T, hugeint_t>::value) {
    return hugeint_t(value);
  } else if constexpr (std::is_same<SRC, hugeint_t>::value) {
    //! Only reachable for DECIMAL16, which always re-encodes to hugeint (the
    //! branch above)
    return Hugeint::Cast<T>(value);
  } else {
    return NumericCast<T>(value);
  }
}

//! Read the (Parquet UUID-ordered) value as T. UUID is always read as
//! hugeint_t.
template<typename T>
T ReadBinaryUUID(const_data_ptr_t payload) {
  if constexpr (std::is_same<T, hugeint_t>::value) {
    return BaseUUID::FromBlob(payload);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Variant UUID must be read as hugeint_t"));
  }
}

//! Read the decimal value (re-encoded as T = the physical type implied by the
//! width). 'payload' points at the scale byte. T must be one of
//! int16/int32/int64/hugeint (see VariantDecimalPhysicalType).
template<typename T>
T ReadBinaryDecimalValue(VariantPrimitiveType primitive_type,
                         const_data_ptr_t payload) {
  if constexpr (IsDecimalStorage<T>::value) {
    auto value_data = payload + sizeof(uint8_t);  // skip the scale byte
    switch (primitive_type) {
      case VariantPrimitiveType::DECIMAL4:
        return CastDecimalValue<T>(Load<int32_t>(value_data));
      case VariantPrimitiveType::DECIMAL8:
        return CastDecimalValue<T>(Load<int64_t>(value_data));
      default: {
        D_ASSERT(primitive_type == VariantPrimitiveType::DECIMAL16);
        hugeint_t value;
        value.lower = Load<uint64_t>(value_data);
        value.upper = Load<int64_t>(value_data + sizeof(uint64_t));
        return CastDecimalValue<T>(value);
      }
    }
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Variant DECIMAL must be read as int16/int32/int64/hugeint"));
  }
}

}  // namespace

//===--------------------------------------------------------------------===//
// ShreddedGroupView
//===--------------------------------------------------------------------===//
void ShreddedGroupView::Build(Vector& group) {
  D_ASSERT(group.GetType().id() == LogicalTypeId::STRUCT);
  auto& entries = StructVector::GetEntries(group);
  auto& child_types = StructType::GetChildTypes(group.GetType());
  D_ASSERT(entries.size() == child_types.size());

  //! From the spec: the Parquet columns storing variant metadata and values
  //! must be accessed by name
  optional_ptr<Vector> value_vec;
  optional_ptr<Vector> typed_vec;
  for (idx_t i = 0; i < entries.size(); i++) {
    auto& name = child_types[i].first;
    if (name == "value") {
      value_vec = entries[i];
    } else if (name == "typed_value") {
      typed_vec = entries[i];
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Variant group can only contain 'value'/'typed_value', not: ",
                SQLQuotedIdentifier::ToString(name)));
    }
  }
  if (!value_vec) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Required column 'value' not found in Variant group"));
  }

  value = std::make_unique<VectorIterator<string_t>>(*value_vec);

  if (!typed_vec) {
    has_typed_value = false;
    return;
  }
  has_typed_value = true;
  typed_type = typed_vec->GetType();
  typed_value_vec = typed_vec;

  switch (typed_type.id()) {
    case LogicalTypeId::STRUCT: {
      kind = ParquetGroupKind::OBJECT;
      typed_validity = std::make_unique<VectorValidityIterator>(*typed_vec);
      auto& fields_meta = StructType::GetChildTypes(typed_type);
      auto& field_entries = StructVector::GetEntries(*typed_vec);
      for (idx_t i = 0; i < field_entries.size(); i++) {
        field_names.push_back(fields_meta[i].first.GetIdentifierName());
        auto field_view = std::make_unique<ShreddedGroupView>();
        field_view->Build(field_entries[i]);
        fields.push_back(std::move(field_view));
      }
      break;
    }
    case LogicalTypeId::LIST: {
      kind = ParquetGroupKind::ARRAY;
      list = std::make_unique<VectorIterator<list_entry_t>>(*typed_vec);
      element = std::make_unique<ShreddedGroupView>();
      element->Build(ListVector::GetChildMutable(*typed_vec));
      break;
    }
    default:
      kind = ParquetGroupKind::LEAF;
      typed_vec->ToUnifiedFormat(leaf_format);
      break;
  }
}

//===--------------------------------------------------------------------===//
// ParquetVariantIterator
//===--------------------------------------------------------------------===//
ParquetVariantIterator::ParquetVariantIterator(Vector& metadata_vec,
                                               Vector& group)
  : metadata(metadata_vec) {
  root_view.Build(group);
}

ParquetVariantIterator::ParquetVariantIterator(Vector& metadata_vec)
  : metadata(metadata_vec) {}

void ParquetVariantIterator::BeginRow(idx_t row) {
  current_row = row;
  metadata_is_current = false;
}

const VariantMetadata& ParquetVariantIterator::GetMetadata() const {
  if (!metadata_is_current) {
    const auto entry = metadata[current_row];
    if (!entry.IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Data corruption detected, VARIANT metadata is NULL"));
    }
    const auto& blob = entry.GetValueUnsafe();
    if (!current_metadata ||
        !blob.AsView().starts_with(current_metadata->metadata.AsView().substr(
          0, current_metadata->total_size))) {
      current_metadata.emplace(blob);
    }
    metadata_is_current = true;
  }
  return *current_metadata;
}

ParquetVariantNode ParquetVariantIterator::ResolveGroup(
  const ShreddedGroupView& view, idx_t index) const {
  if (view.has_typed_value) {
    bool typed_valid = false;
    switch (view.kind) {
      case ParquetGroupKind::LEAF:
        typed_valid = view.leaf_format.validity.RowIsValid(
          view.leaf_format.sel->get_index(index));
        break;
      case ParquetGroupKind::ARRAY:
        typed_valid = (*view.list)[index].IsValid();
        break;
      case ParquetGroupKind::OBJECT:
        typed_valid = view.typed_validity->IsValid(index);
        break;
    }
    if (typed_valid) {
      if (view.kind == ParquetGroupKind::OBJECT) {
        //! (Partially) shredded object - the binary 'value', if present, holds
        //! the leftover fields
        auto value_entry = (*view.value)[index];
        if (value_entry.IsValid()) {
          auto& overlay_blob = value_entry.GetValueUnsafe();
          auto overlay_data = const_data_ptr_cast(overlay_blob.GetData());
          CheckBinaryRead(overlay_data, 1,
                          overlay_data + overlay_blob.GetSize());
          if (VariantValueMetadata::FromHeaderByte(overlay_data[0])
                .basic_type != VariantBasicType::OBJECT) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                            ERR_MSG("Partially shredded objects have to encode "
                                    "Object Variants in the 'value'"));
          }
        }
      }
      return ParquetVariantNode::MakeShredded(view, index);
    }
  }

  //! No (valid) shredded value - fall back to the binary 'value'
  auto value_entry = (*view.value)[index];
  if (value_entry.IsValid()) {
    auto& value_blob = value_entry.GetValueUnsafe();
    auto data = const_data_ptr_cast(value_blob.GetData());
    auto end = data + value_blob.GetSize();
    CheckBinaryRead(data, 1, end);
    if (view.has_typed_value && view.kind == ParquetGroupKind::OBJECT &&
        VariantValueMetadata::FromHeaderByte(data[0]).basic_type ==
          VariantBasicType::OBJECT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("When 'typed_value' for a shredded Object is "
                              "NULL, 'value' can not contain an Object value"));
    }
    return ParquetVariantNode::MakeBinary(*this, data, end);
  }
  return ParquetVariantNode::MakeMissing();
}

ParquetVariantNode ParquetVariantIterator::Root(idx_t row) const {
  auto root = ResolveGroup(root_view, row);
  //! A root value is never "missing" - treat any such case as a SQL NULL
  return root.IsMissing() ? ParquetVariantNode::MakeNull() : root;
}

ParquetVariantNode ParquetVariantIterator::BinaryRoot() const {
  //! The metadata and the value share the same blob: the value bytes start
  //! right after the metadata
  const auto metadata_size = GetMetadata().total_size;
  const auto blob = metadata[current_row].GetValueUnsafe().AsView();
  auto blob_start = const_data_ptr_cast(blob.data());
  auto blob_end = blob_start + blob.size();
  auto value_start = blob_start + metadata_size;
  //! The value's header byte must be readable
  CheckBinaryRead(value_start, 1, blob_end);
  return ParquetVariantNode::MakeBinary(*this, value_start, blob_end);
}

//===--------------------------------------------------------------------===//
// ParquetVariantNode
//===--------------------------------------------------------------------===//
VariantLogicalType ParquetVariantNode::GetTypeId() const {
  switch (kind) {
    case Kind::NULL_VALUE:
      return VariantLogicalType::VARIANT_NULL;
    case Kind::SHREDDED:
      switch (view->kind) {
        case ParquetGroupKind::OBJECT:
          return VariantLogicalType::OBJECT;
        case ParquetGroupKind::ARRAY:
          return VariantLogicalType::ARRAY;
        default:
          return ShreddedLeafTypeId(*view, index);
      }
    case Kind::BINARY:
      return BinaryTypeId(binary);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("ParquetVariantNode::GetTypeId on a MISSING value"));
  }
}

template<typename T>
T ParquetVariantNode::GetData() const {
  D_ASSERT(kind == Kind::BINARY);
  auto value_metadata = VariantValueMetadata::FromHeaderByte(binary[0]);
  auto payload = binary + 1;
  switch (value_metadata.primitive_type) {
    case VariantPrimitiveType::UUID:
      CheckBinaryRead(payload, sizeof(hugeint_t), binary_end);
      return ReadBinaryUUID<T>(payload);
    case VariantPrimitiveType::DECIMAL4:
      CheckBinaryRead(payload, sizeof(uint8_t) + sizeof(int32_t), binary_end);
      return ReadBinaryDecimalValue<T>(value_metadata.primitive_type, payload);
    case VariantPrimitiveType::DECIMAL8:
      CheckBinaryRead(payload, sizeof(uint8_t) + sizeof(int64_t), binary_end);
      return ReadBinaryDecimalValue<T>(value_metadata.primitive_type, payload);
    case VariantPrimitiveType::DECIMAL16:
      CheckBinaryRead(payload, sizeof(uint8_t) + sizeof(hugeint_t), binary_end);
      return ReadBinaryDecimalValue<T>(value_metadata.primitive_type, payload);
    case VariantPrimitiveType::TIME_NTZ_MICROS: {
      auto micros = LoadChecked<int64_t>(payload, binary_end);
      if (micros < 0 || micros > Interval::MICROS_PER_DAY) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Corrupted VARIANT 'value' buffer, TIME value (", micros,
                  ") is out of range"));
      }
      return LoadChecked<T>(payload, binary_end);
    }
    default:
      //! Fixed-width primitives are stored in the canonical little-endian
      //! layout
      return LoadChecked<T>(payload, binary_end);
  }
}

string_t ParquetVariantNode::GetString() const {
  D_ASSERT(kind == Kind::BINARY);
  auto value_metadata = VariantValueMetadata::FromHeaderByte(binary[0]);
  auto payload = binary + 1;
  if (value_metadata.basic_type == VariantBasicType::SHORT_STRING) {
    auto string_data = const_char_ptr_cast(payload);
    CheckBinaryRead(payload, value_metadata.string_size, binary_end);
    if (!irs::utf8_utils::IsValid(string_data, value_metadata.string_size)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
        ERR_MSG("Can't decode Variant short-string, string isn't valid UTF8"));
    }
    return string_t(string_data, value_metadata.string_size);
  }
  auto size = LoadChecked<uint32_t>(payload, binary_end);
  auto string_data = const_char_ptr_cast(payload + sizeof(uint32_t));
  CheckBinaryRead(payload + sizeof(uint32_t), size, binary_end);
  if (value_metadata.primitive_type == VariantPrimitiveType::BINARY) {
    //! Keep the raw bytes - the value is emitted as a BLOB (base64 conversion
    //! happens at JSON time)
    return string_t(string_data, size);
  }
  if (!irs::utf8_utils::IsValid(string_data, size)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
      ERR_MSG("Can't decode Variant string, it isn't valid UTF8"));
  }
  return string_t(string_data, size);
}

VariantDecimalProperties ParquetVariantNode::GetDecimalProperties() const {
  D_ASSERT(kind == Kind::BINARY);
  auto value_metadata = VariantValueMetadata::FromHeaderByte(binary[0]);
  auto payload = binary + 1;
  uint8_t scale = LoadChecked<uint8_t>(payload, binary_end);
  if (scale > Decimal::MAX_WIDTH_DECIMAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Corrupted VARIANT 'value' buffer, decimal scale ",
                            static_cast<int>(scale), " exceeds the maximum of ",
                            static_cast<int>(Decimal::MAX_WIDTH_DECIMAL)));
  }
  auto value_data = payload + sizeof(uint8_t);
  uint32_t width;
  switch (value_metadata.primitive_type) {
    case VariantPrimitiveType::DECIMAL4:
      width = ComputeDecimalWidth<int32_t>(
        LoadChecked<int32_t>(value_data, binary_end));
      break;
    case VariantPrimitiveType::DECIMAL8:
      width = ComputeDecimalWidth<int64_t>(
        LoadChecked<int64_t>(value_data, binary_end));
      break;
    default: {
      D_ASSERT(value_metadata.primitive_type ==
               VariantPrimitiveType::DECIMAL16);
      CheckBinaryRead(value_data, sizeof(hugeint_t), binary_end);
      hugeint_t value;
      value.lower = Load<uint64_t>(value_data);
      value.upper = Load<int64_t>(value_data + sizeof(uint64_t));
      auto& limit = Hugeint::POWERS_OF_TEN[Decimal::MAX_WIDTH_DECIMAL];
      if (value >= limit || value <= -limit) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Corrupted VARIANT 'value' buffer, DECIMAL16 "
                                "value exceeds the maximum width of ",
                                static_cast<int>(Decimal::MAX_WIDTH_DECIMAL)));
      }
      width = Decimal::MAX_WIDTH_DECIMAL;
      break;
    }
  }
  //! The scale can exceed the digits of the unscaled value (e.g. 0.005), the
  //! width must cover it
  return VariantDecimalProperties(std::max<uint32_t>(width, scale), scale);
}

ParquetObjectIterator ParquetVariantNode::GetObjectChildren(
  VariantIterationOrder order) const {
  (void)order;
  D_ASSERT(kind == Kind::BINARY);
  return ParquetObjectIterator(*state, state->GetMetadata(), binary,
                               binary_end);
}

ParquetArrayIterator ParquetVariantNode::GetArrayChildren() const {
  D_ASSERT(kind == Kind::BINARY);
  return ParquetArrayIterator(*state, state->GetMetadata(), binary, binary_end);
}

//===--------------------------------------------------------------------===//
// ParquetObjectIterator
//===--------------------------------------------------------------------===//
ParquetObjectIterator::ParquetObjectIterator(
  const ParquetVariantIterator& state, const VariantMetadata& metadata,
  const_data_ptr_t data, const_data_ptr_t end) {
  BinaryObjectReader reader(metadata, data, end);
  for (idx_t i = 0; i < reader.count; i++) {
    ordered_entries.push_back(ParquetObjectEntry{
      reader.Key(i),
      ParquetVariantNode::MakeBinary(state, reader.Child(i), end)});
  }
  absl::c_sort(ordered_entries,
               [](const ParquetObjectEntry& a, const ParquetObjectEntry& b) {
                 return a.key < b.key;
               });
}

//===--------------------------------------------------------------------===//
// ParquetArrayIterator
//===--------------------------------------------------------------------===//
ParquetArrayIterator::ParquetArrayIterator(const ParquetVariantIterator& state,
                                           const VariantMetadata& metadata,
                                           const_data_ptr_t data,
                                           const_data_ptr_t end)
  : state(state) {
  (void)metadata;
  BinaryArrayReader reader(data, end);
  length = reader.count;
  field_offsets = reader.field_offsets;
  values = reader.values;
  binary_end = end;
  field_offset_size = reader.field_offset_size;
}

ParquetVariantNode ParquetArrayIterator::operator[](idx_t i) const {
  auto child = values + LoadVarLE(field_offset_size,
                                  field_offsets + (i * field_offset_size));
  //! The child's header byte must be readable
  CheckBinaryRead(child, 1, binary_end);
  return ParquetVariantNode::MakeBinary(state.get(), child, binary_end);
}

void ParquetVariantIterator::EmitBinary(const_data_ptr_t data,
                                        const_data_ptr_t end,
                                        VariantBuilder& builder) const {
  EmitIterator(ParquetVariantNode::MakeBinary(*this, data, end), builder);
}

namespace {

//! BuildVariant source over binary Variant blobs (each row being the metadata
//! followed by the value)
struct ParquetBinaryVariantSource {
  ParquetBinaryVariantSource(ParquetVariantIterator& iterator, Vector& blob)
    : iterator(iterator) {
    blob.ToUnifiedFormat(blob_format);
  }

  bool Emit(idx_t row, VariantBuilder& builder) {
    if (!blob_format.validity.RowIsValid(blob_format.sel->get_index(row))) {
      return true;
    }
    iterator.BeginRow(row);
    EmitIterator(iterator.BinaryRoot(), builder);
    return false;
  }

  ParquetVariantIterator& iterator;
  UnifiedVectorFormat blob_format;
};

}  // namespace

void ParquetVariantConversion::ConvertBinary(Vector& metadata_and_value,
                                             Vector& result, idx_t count) {
  ParquetVariantIterator iterator(metadata_and_value);
  ParquetBinaryVariantSource source(iterator, metadata_and_value);
  BuildVariant(source, count, result);
}

}  // namespace duckdb
