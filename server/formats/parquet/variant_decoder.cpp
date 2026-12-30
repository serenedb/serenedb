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

#include "server/formats/parquet/variant_decoder.hpp"

#include <absl/base/internal/endian.h>

#include "iresearch/utils/helper.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

static constexpr uint8_t VERSION_MASK = 0xF;
static constexpr uint8_t SORTED_STRINGS_MASK = 0x1;
static constexpr uint8_t SORTED_STRINGS_SHIFT = 4;
static constexpr uint8_t OFFSET_SIZE_MINUS_ONE_MASK = 0x3;
static constexpr uint8_t OFFSET_SIZE_MINUS_ONE_SHIFT = 6;

static constexpr uint8_t BASIC_TYPE_MASK = 0x3;
static constexpr uint8_t VALUE_HEADER_SHIFT = 2;

//! Object and Array header
static constexpr uint8_t FIELD_OFFSET_SIZE_MINUS_ONE_MASK = 0x3;

//! Object header
static constexpr uint8_t FIELD_ID_SIZE_MINUS_ONE_MASK = 0x3;
static constexpr uint8_t FIELD_ID_SIZE_MINUS_ONE_SHIFT = 2;

static constexpr uint8_t OBJECT_IS_LARGE_MASK = 0x1;
static constexpr uint8_t OBJECT_IS_LARGE_SHIFT = 4;

//! Array header
static constexpr uint8_t ARRAY_IS_LARGE_MASK = 0x1;
static constexpr uint8_t ARRAY_IS_LARGE_SHIFT = 2;

namespace duckdb {
namespace {

idx_t LoadVarLE(uint32_t size, const_data_ptr_t ptr) {
  switch (size) {
    case 1:
      return *ptr;
    case 2:
      return absl::little_endian::Load16(ptr);
    case 3:
      return absl::little_endian::Load16(ptr) | static_cast<idx_t>(ptr[2])
                                                  << 16;
    default:
      D_ASSERT(size == 4);
      return absl::little_endian::Load32(ptr);
  }
}

}  // namespace

void CheckBinaryRead(const_data_ptr_t ptr, idx_t size, const_data_ptr_t end) {
  if (ptr + size > end) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Data corruption detected, read of length_in_bytes (", size,
              ") would exceed buffer capacity"));
  }
}

VariantMetadataHeader VariantMetadataHeader::FromHeaderByte(uint8_t byte) {
  VariantMetadataHeader header;
  header.version = byte & VERSION_MASK;
  header.sorted_strings = (byte >> SORTED_STRINGS_SHIFT) & SORTED_STRINGS_MASK;
  header.offset_size =
    ((byte >> OFFSET_SIZE_MINUS_ONE_SHIFT) & OFFSET_SIZE_MINUS_ONE_MASK) + 1;

  if (header.version != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Only version 1 of the Variant encoding scheme is "
                            "supported, found version: ",
                            static_cast<int>(header.version)));
  }

  return header;
}

VariantMetadata::VariantMetadata(const string_t& metadata) : blob(metadata) {
  const auto data = const_data_ptr_cast(blob.GetData());
  const idx_t size = blob.GetSize();
  if (size < 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Corrupted VARIANT 'metadata' buffer, empty or nullptr"));
  }
  const auto end = data + size;
  offset_size = VariantMetadataHeader::FromHeaderByte(data[0]).offset_size;
  CheckBinaryRead(data + 1, offset_size, end);
  key_count = LoadVarLE(offset_size, data + 1);
  const auto offsets = 1 + offset_size;
  CheckBinaryRead(data + offsets, (key_count + 1) * offset_size, end);
  keys = offsets + (key_count + 1) * offset_size;
  auto last = Offset(0);
  for (idx_t i = 1; i <= key_count; ++i) {
    const auto next = Offset(i);
    if (next < last) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Corrupted VARIANT 'metadata' buffer, the next dictionary "
                "offset is smaller than the last offset"));
    }
    if (keys + next > size) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Corrupted VARIANT 'metadata' buffer"));
    }
    last = next;
  }
}

idx_t VariantMetadata::Offset(idx_t id) const {
  return LoadVarLE(offset_size, const_data_ptr_cast(blob.GetData()) + 1 +
                                  (id + 1) * offset_size);
}

std::string_view VariantMetadata::Key(idx_t id) const {
  if (id >= key_count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Corrupted VARIANT 'value' buffer"));
  }
  const auto begin = Offset(id);
  return {blob.GetData() + keys + begin, Offset(id + 1) - begin};
}

VariantChildren::VariantChildren(const_data_ptr_t value, const_data_ptr_t end_p)
  : end(end_p) {
  const auto header = VariantValueMetadata::FromHeaderByte(value[0]);
  D_ASSERT(header.basic_type == VariantBasicType::OBJECT ||
           header.basic_type == VariantBasicType::ARRAY);
  if (header.basic_type == VariantBasicType::OBJECT) {
    key_id_size = header.field_id_size;
  }
  offset_size = header.field_offset_size;
  const uint32_t count_size = header.is_large ? 4 : 1;
  CheckBinaryRead(value + 1, count_size, end);
  count = LoadVarLE(count_size, value + 1);
  key_ids = value + 1 + count_size;
  CheckBinaryRead(key_ids, count * key_id_size + (count + 1) * offset_size,
                  end);
  offsets = key_ids + count * key_id_size;
  values = offsets + (count + 1) * offset_size;
}

idx_t VariantChildren::KeyId(idx_t i) const {
  D_ASSERT(i < count);
  return LoadVarLE(key_id_size, key_ids + i * key_id_size);
}

const_data_ptr_t VariantChildren::Child(idx_t i) const {
  D_ASSERT(i < count);
  const auto child = values + LoadVarLE(offset_size, offsets + i * offset_size);
  CheckBinaryRead(child, 1, end);
  return child;
}

VariantValueMetadata VariantValueMetadata::FromHeaderByte(uint8_t byte) {
  VariantValueMetadata result;
  result.basic_type = VariantBasicTypeFromByte(byte & BASIC_TYPE_MASK);
  uint8_t value_header = byte >> VALUE_HEADER_SHIFT;
  switch (result.basic_type) {
    case VariantBasicType::PRIMITIVE: {
      result.primitive_type = VariantPrimitiveTypeFromByte(value_header);
      break;
    }
    case VariantBasicType::SHORT_STRING: {
      result.string_size = value_header;
      break;
    }
    case VariantBasicType::OBJECT: {
      result.field_offset_size =
        (value_header & FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
      result.field_id_size = ((value_header >> FIELD_ID_SIZE_MINUS_ONE_SHIFT) &
                              FIELD_ID_SIZE_MINUS_ONE_MASK) +
                             1;
      result.is_large =
        (value_header >> OBJECT_IS_LARGE_SHIFT) & OBJECT_IS_LARGE_MASK;
      break;
    }
    case VariantBasicType::ARRAY: {
      result.field_offset_size =
        (value_header & FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
      result.is_large =
        (value_header >> ARRAY_IS_LARGE_SHIFT) & ARRAY_IS_LARGE_MASK;
      break;
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("VariantBasicType (", static_cast<int>(result.basic_type),
                ") not handled"));
  }
  return result;
}

}  // namespace duckdb
