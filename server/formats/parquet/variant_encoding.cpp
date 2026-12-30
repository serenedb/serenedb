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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <stdint.h>
#include <string.h>

#include <bit>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/variant_decoder.hpp"
#include "server/formats/parquet/variant_iterator.hpp"
#include "server/formats/parquet/variant_types.hpp"

namespace duckdb {

static idx_t CalculateByteLength(idx_t value) {
  return (std::bit_width(value | 1) + 7) / 8;
}

IRS_FORCE_INLINE static inline data_ptr_t StoreVarLE(uint32_t value, idx_t size,
                                                     data_ptr_t target) {
  switch (size) {
    case 1:
      *target = static_cast<uint8_t>(value);
      break;
    case 3:
      target[2] = static_cast<uint8_t>(value >> 16);
      [[fallthrough]];
    case 2:
      absl::little_endian::Store16(target, static_cast<uint16_t>(value));
      break;
    default:
      D_ASSERT(size == 4);
      absl::little_endian::Store32(target, value);
  }
  return target + size;
}

static uint8_t EncodeMetadataHeader(idx_t byte_length) {
  D_ASSERT(byte_length <= 4);

  uint8_t header_byte = 0;
  //! Set 'version' to 1
  header_byte |= static_cast<uint8_t>(1);
  //! NOTE: keep 'sorted_strings' at 0, we don't always sort the key strings
  //! Set 'offset_size_minus_one' to byte_length-1
  header_byte |= (static_cast<uint8_t>(byte_length) - 1) << 6;

#ifdef DEBUG
  auto decoded_header = VariantMetadataHeader::FromHeaderByte(header_byte);
  D_ASSERT(decoded_header.offset_size == byte_length);
#endif

  return header_byte;
}

static void CreateMetadata(UnifiedVariantVectorData& variant, Vector& metadata,
                           idx_t count) {
  //! NOTE: the parquet variant is limited to a max dictionary size of
  //! std::numeric_limits<uint32_t>::max() Whereas we can have
  //! std::numeric_limits<uint32_t>::max() *per* string in DuckDB
  auto metadata_data = FlatVector::GetDataMutable<string_t>(metadata);
  for (idx_t row = 0; row < count; row++) {
    uint64_t dictionary_count = 0;
    if (variant.RowIsValid(row)) {
      dictionary_count = variant.GetKeysCount(row);
    }
    idx_t dictionary_size = 0;
    for (idx_t i = 0; i < dictionary_count; i++) {
      auto& key = variant.GetKey(row, i);
      dictionary_size += key.GetSize();
    }
    if (dictionary_size >= std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        ERR_MSG("The total length of the dictionary exceeds a 4 byte value "
                "(uint32_t), failed to export VARIANT to Parquet"));
    }

    auto byte_length = CalculateByteLength(dictionary_size);
    auto total_length =
      1 + (byte_length * (dictionary_count + 2)) + dictionary_size;

    metadata_data[row] = StringVector::EmptyString(metadata, total_length);
    auto& metadata_blob = metadata_data[row];
    auto offsets = data_ptr_cast(metadata_blob.GetDataWriteable());
    *offsets++ = EncodeMetadataHeader(byte_length);
    offsets = StoreVarLE(dictionary_count, byte_length, offsets);

    auto strings = offsets + (dictionary_count + 1) * byte_length;
    uint32_t total_offset = 0;
    for (idx_t i = 0; i < dictionary_count; i++) {
      offsets = StoreVarLE(total_offset, byte_length, offsets);
      auto& key = variant.GetKey(row, i);
      memcpy(strings + total_offset, key.GetData(), key.GetSize());
      total_offset += key.GetSize();
    }
    offsets = StoreVarLE(total_offset, byte_length, offsets);
    D_ASSERT(offsets == strings);
    D_ASSERT(total_offset == dictionary_size);
    metadata_blob.SetSizeAndFinalize(total_length, total_length);

#ifdef DEBUG
    auto decoded_metadata = VariantMetadata(metadata_blob);
    D_ASSERT(decoded_metadata.KeyCount() == dictionary_count);
    for (idx_t i = 0; i < dictionary_count; i++) {
      D_ASSERT(decoded_metadata.Key(i) == variant.GetKey(row, i).AsView());
    }
#endif
  }
}

namespace {

struct ParquetVariantShredding : public VariantShredding {
  ParquetVariantShredding() {
    // for parquet untyped ("value") comes before typed ("typed_value")
    untyped_value_index = 0;
    typed_value_index = 1;
  }

  void WriteVariantValues(UnifiedVariantVectorData& variant, Vector& result,
                          optional_ptr<const SelectionVector> sel,
                          optional_ptr<const SelectionVector> value_index_sel,
                          optional_ptr<const SelectionVector> result_sel,
                          idx_t count) override;

 protected:
  void WriteMissingField(Vector& vector, idx_t index) override;
};

//! An object or an array has one entry with the number of children that it
//! stores and the size of all of them, then one entry for each of them with the
//! index of the child and the offset where it starts
struct NestedEntry {
  uint32_t count_or_child;
  uint32_t size_or_offset;
};

}  // namespace

[[noreturn]] static void ThrowNotInParquet(VariantLogicalType type_id) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CANNOT_COERCE),
    ERR_MSG("Can't convert VARIANT of type '", magic_enum::enum_name(type_id),
            "' to Parquet VARIANT"));
}

template<typename F>
static decltype(auto) ResolveDecimalStorage(const VariantDecimalData& decimal,
                                            F&& f) {
  if (decimal.width > Decimal::MAX_WIDTH_DECIMAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
                    ERR_MSG("Can't convert VARIANT DECIMAL(", decimal.width,
                            ", ", decimal.scale, ") to Parquet VARIANT"));
  }
  using enum VariantPrimitiveType;
  return irs::Resolve<DecimalTypes>(
    decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
      if constexpr (sizeof(T) <= sizeof(int32_t)) {
        return f
          .template operator()<ParquetVariantStorage<DECIMAL4, int32_t>, T>();
      } else if constexpr (std::is_same_v<T, int64_t>) {
        return f
          .template operator()<ParquetVariantStorage<DECIMAL8, int64_t>, T>();
      } else {
        return f.template
        operator()<ParquetVariantStorage<DECIMAL16, hugeint_t>, T>();
      }
    });
}

static idx_t AnalyzeValueData(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t values_index,
  irs::TrackedVector<NestedEntry>& entries,
  optional_ptr<VariantShreddingState> shredding_state) {
  StackDepth::Check();
  idx_t total_size = 0;
  //! Every value has at least a value header
  total_size++;

  VariantLogicalType type_id = VariantLogicalType::VARIANT_NULL;
  if (variant.RowIsValid(row)) {
    type_id = variant.GetTypeId(row, values_index);
  }
  switch (type_id) {
    case VariantLogicalType::OBJECT:
    case VariantLogicalType::ARRAY: {
      const bool is_object = type_id == VariantLogicalType::OBJECT;
      const auto nested_data =
        VariantUtils::DecodeNestedData(variant, row, values_index);

      const idx_t begin = entries.size() + 1;
      entries.resize(begin + nested_data.child_count);
      uint32_t count = 0;
      uint32_t highest_keys_index = 0;
      bool ordered_by_name = true;
      string_t last_name("", 0);
      for (uint32_t i = 0; i < nested_data.child_count; i++) {
        const auto child = nested_data.children_idx + i;
        if (is_object) {
          const auto keys_index = variant.GetKeysIndex(row, child);
          const auto& name = variant.GetKey(row, keys_index);
          if (shredding_state &&
              shredding_state->shredded_fields.contains(name.AsView())) {
            //! This field is shredded on, omit it from the value
            continue;
          }
          highest_keys_index = std::max(highest_keys_index, keys_index);
          ordered_by_name = ordered_by_name && !(name < last_name);
          last_name = name;
        }
        entries[begin + count++].count_or_child = child;
      }
      if (nested_data.child_count && !count) {
        //! All fields of the object are shredded, omit the object entirely
        return 0;
      }
      entries.resize(begin + count);
      if (!ordered_by_name) {
        //! The format wants the fields in the order of their names
        const auto name = [&](const NestedEntry& entry) -> const string_t& {
          return variant.GetKey(
            row, variant.GetKeysIndex(row, entry.count_or_child));
        };
        absl::c_stable_sort(std::span(entries).subspan(begin),
                            [&](const NestedEntry& a, const NestedEntry& b) {
                              return name(a) < name(b);
                            });
      }

      idx_t total_offset = 0;
      for (idx_t i = begin; i < begin + count; i++) {
        const auto child = entries[i].count_or_child;
        entries[i].size_or_offset = total_offset;
        total_offset += AnalyzeValueData(
          variant, row, variant.GetValuesIndex(row, child), entries, nullptr);
      }
      entries[begin - 1] = {count, static_cast<uint32_t>(total_offset)};

      total_size += count > std::numeric_limits<uint8_t>::max()
                      ? sizeof(uint32_t)
                      : sizeof(uint8_t);
      if (is_object) {
        total_size += count * CalculateByteLength(highest_keys_index);
      }
      total_size += (idx_t{count} + 1) * CalculateByteLength(total_offset);
      total_size += total_offset;
      break;
    }
    case VariantLogicalType::BLOB:
    case VariantLogicalType::VARCHAR: {
      auto string_value =
        VariantUtils::DecodeStringData(variant, row, values_index);
      total_size += string_value.GetSize();
      if (type_id == VariantLogicalType::BLOB || string_value.GetSize() >= 64) {
        //! Save as regular string value
        total_size += sizeof(uint32_t);
      }
      break;
    }
    case VariantLogicalType::VARIANT_NULL:
    case VariantLogicalType::BOOL_TRUE:
    case VariantLogicalType::BOOL_FALSE:
      break;
    case VariantLogicalType::DECIMAL:
      total_size += sizeof(uint8_t);
      total_size += ResolveDecimalStorage(
        VariantUtils::DecodeDecimalData(variant, row, values_index),
        []<typename STORAGE, typename> {
          return sizeof(typename STORAGE::Type);
        });
      break;
    default:
      total_size += irs::ResolveOr<ParquetVariantTypes>(
        type_id,
        []<typename STORAGE> { return sizeof(typename STORAGE::Type); },
        [&] -> size_t { ThrowNotInParquet(type_id); });
  }

  return total_size;
}

template<VariantPrimitiveType TYPE_ID>
void WritePrimitiveTypeHeader(data_ptr_t& value_data) {
  uint8_t value_header = 0;
  value_header |= static_cast<uint8_t>(VariantBasicType::PRIMITIVE);
  value_header |= static_cast<uint8_t>(TYPE_ID) << 2;

  *value_data = value_header;
  value_data++;
}

static void WritePrimitiveValueData(const UnifiedVariantVectorData& variant,
                                    idx_t row, uint32_t values_index,
                                    VariantLogicalType type_id,
                                    data_ptr_t& value_data) {
  D_ASSERT(type_id != VariantLogicalType::OBJECT &&
           type_id != VariantLogicalType::ARRAY);
  switch (type_id) {
    case VariantLogicalType::BLOB:
    case VariantLogicalType::VARCHAR: {
      auto string_value =
        VariantUtils::DecodeStringData(variant, row, values_index);
      auto string_size = string_value.GetSize();
      if (type_id == VariantLogicalType::BLOB || string_size >= 64) {
        if (type_id == VariantLogicalType::BLOB) {
          WritePrimitiveTypeHeader<VariantPrimitiveType::BINARY>(value_data);
        } else {
          WritePrimitiveTypeHeader<VariantPrimitiveType::STRING>(value_data);
        }
        Store<uint32_t>(string_size, value_data);
        value_data += sizeof(uint32_t);
      } else {
        uint8_t value_header = 0;
        value_header |= static_cast<uint8_t>(VariantBasicType::SHORT_STRING);
        value_header |= static_cast<uint8_t>(string_size) << 2;

        *value_data = value_header;
        value_data++;
      }
      memcpy(value_data, reinterpret_cast<const char*>(string_value.GetData()),
             string_size);
      value_data += string_size;
      break;
    }
    case VariantLogicalType::VARIANT_NULL:
      WritePrimitiveTypeHeader<VariantPrimitiveType::NULL_TYPE>(value_data);
      break;
    case VariantLogicalType::BOOL_TRUE:
      WritePrimitiveTypeHeader<VariantPrimitiveType::BOOLEAN_TRUE>(value_data);
      break;
    case VariantLogicalType::BOOL_FALSE:
      WritePrimitiveTypeHeader<VariantPrimitiveType::BOOLEAN_FALSE>(value_data);
      break;
    case VariantLogicalType::DECIMAL: {
      const auto decimal =
        VariantUtils::DecodeDecimalData(variant, row, values_index);
      ResolveDecimalStorage(
        decimal, [&]<typename STORAGE, typename T> IRS_FORCE_INLINE {
          WritePrimitiveTypeHeader<STORAGE::kPrimitive>(value_data);
          *value_data++ = NumericCast<uint8_t>(decimal.scale);
          Store(typename STORAGE::Type(Load<T>(decimal.value_ptr)), value_data);
          value_data += sizeof(typename STORAGE::Type);
        });
      break;
    }
    default:
      irs::ResolveOr<ParquetVariantTypes>(
        type_id,
        [&]<typename STORAGE, VariantLogicalType ID> IRS_FORCE_INLINE {
          using Stored = STORAGE::Type;
          WritePrimitiveTypeHeader<STORAGE::kPrimitive>(value_data);
          const auto value =
            VariantUtils::GetValueData(variant, row, values_index);
          if constexpr (ID == VariantLogicalType::UUID) {
            BaseUUID::ToBlob(Load<hugeint_t>(value), value_data);
          } else if constexpr (NativeParquetVariantTypes::Contains(ID)) {
            memcpy(value_data, value, sizeof(Stored));
          } else {
            using Source = FixedVariantTypes::TypeOf<ID>;
            Store(Cast::Operation<Source, Stored>(Load<Source>(value)),
                  value_data);
          }
          value_data += sizeof(Stored);
        },
        [&] { ThrowNotInParquet(type_id); });
  }
}

static void WriteValueData(const UnifiedVariantVectorData& variant, idx_t row,
                           uint32_t values_index, data_ptr_t& value_data,
                           std::span<const NestedEntry>& entries) {
  StackDepth::Check();
  VariantLogicalType type_id = VariantLogicalType::VARIANT_NULL;
  if (variant.RowIsValid(row)) {
    type_id = variant.GetTypeId(row, values_index);
  }
  const bool is_object = type_id == VariantLogicalType::OBJECT;
  if (!is_object && type_id != VariantLogicalType::ARRAY) {
    WritePrimitiveValueData(variant, row, values_index, type_id, value_data);
    return;
  }

  const auto [count, total_offset] = entries.front();
  const auto children = entries.subspan(1, count);
  entries = entries.subspan(1 + count);

  uint32_t highest_keys_index = 0;
  if (is_object) {
    for (auto& child : children) {
      highest_keys_index = std::max(
        highest_keys_index, variant.GetKeysIndex(row, child.count_or_child));
    }
  }
  const auto field_id_size = CalculateByteLength(highest_keys_index);
  const auto field_offset_size = CalculateByteLength(total_offset);
  const bool is_large = count > std::numeric_limits<uint8_t>::max();

  auto value_header = static_cast<uint8_t>(is_object ? VariantBasicType::OBJECT
                                                     : VariantBasicType::ARRAY);
  value_header |= (static_cast<uint8_t>(field_offset_size) - 1) << 2;
  if (is_object) {
    value_header |= (static_cast<uint8_t>(field_id_size) - 1) << 4;
  }
  value_header |= static_cast<uint8_t>(is_large) << (is_object ? 6 : 4);

#ifdef DEBUG
  const auto decoded_header =
    VariantValueMetadata::FromHeaderByte(value_header);
  D_ASSERT(decoded_header.is_large == is_large);
  D_ASSERT(decoded_header.field_offset_size == field_offset_size);
  D_ASSERT(!is_object || decoded_header.field_id_size == field_id_size);
#endif

  auto target = value_data;
  *target++ = value_header;
  target =
    StoreVarLE(count, is_large ? sizeof(uint32_t) : sizeof(uint8_t), target);
  if (is_object) {
    for (auto& child : children) {
      target = StoreVarLE(variant.GetKeysIndex(row, child.count_or_child),
                          field_id_size, target);
    }
  }
  for (auto& child : children) {
    target = StoreVarLE(child.size_or_offset, field_offset_size, target);
  }
  value_data = StoreVarLE(total_offset, field_offset_size, target);

  [[maybe_unused]] const auto values = value_data;
  for (auto& child : children) {
    D_ASSERT(value_data == values + child.size_or_offset);
    WriteValueData(variant, row,
                   variant.GetValuesIndex(row, child.count_or_child),
                   value_data, entries);
  }
  D_ASSERT(value_data == values + total_offset);
}

static void CreateValues(UnifiedVariantVectorData& variant, Vector& value,
                         optional_ptr<const SelectionVector> sel,
                         optional_ptr<const SelectionVector> value_index_sel,
                         optional_ptr<const SelectionVector> result_sel,
                         optional_ptr<VariantShreddingState> shredding_state,
                         idx_t count) {
  auto& validity = FlatVector::ValidityMutable(value);
  auto value_data = FlatVector::GetDataMutable<string_t>(value);

  irs::TrackedVector<NestedEntry> entries;
  for (idx_t i = 0; i < count; i++) {
    idx_t value_index = 0;
    if (value_index_sel) {
      value_index = value_index_sel->get_index(i);
    }

    idx_t row = i;
    if (sel) {
      row = sel->get_index(i);
    }

    idx_t result_index = i;
    if (result_sel) {
      result_index = result_sel->get_index(i);
    }

    [[maybe_unused]] bool is_shredded = false;
    if (variant.RowIsValid(row) && shredding_state &&
        shredding_state->ValueIsShredded(variant, row, value_index)) {
      shredding_state->SetShredded(row, value_index, result_index);
      is_shredded = true;
      if (shredding_state->type.id() != LogicalTypeId::STRUCT) {
        //! Value is shredded, directly write a NULL to the 'value' if the type
        //! is not an OBJECT When the type is OBJECT, all excess fields would
        //! still need to be written to the 'value'
        validity.SetInvalid(result_index);
        continue;
      }
    }

    entries.clear();
    //! Determine the size of this 'value' blob
    idx_t blob_length =
      AnalyzeValueData(variant, row, value_index, entries, shredding_state);
    if (!blob_length) {
      //! This is only allowed to happen for a shredded OBJECT, where there are
      //! no excess fields to write for the OBJECT
      D_ASSERT(is_shredded);
      validity.SetInvalid(result_index);
      continue;
    }
    value_data[result_index] = StringVector::EmptyString(value, blob_length);
    auto& value_blob = value_data[result_index];
    auto value_blob_data =
      reinterpret_cast<data_ptr_t>(value_blob.GetDataWriteable());

    std::span<const NestedEntry> written = entries;
    WriteValueData(variant, row, value_index, value_blob_data, written);
    D_ASSERT(data_ptr_cast(value_blob.GetDataWriteable() + blob_length) ==
             value_blob_data);
    value_blob.SetSizeAndFinalize(blob_length, blob_length);
  }
}

void ParquetVariantShredding::WriteMissingField(Vector& vector, idx_t index) {
  //! The field is missing, set it to null
  FlatVector::SetNull(vector, index, true);
}

void ParquetVariantShredding::WriteVariantValues(
  UnifiedVariantVectorData& variant, Vector& result,
  optional_ptr<const SelectionVector> sel,
  optional_ptr<const SelectionVector> value_index_sel,
  optional_ptr<const SelectionVector> result_sel, idx_t count) {
  optional_ptr<Vector> value;
  optional_ptr<Vector> typed_value;

  auto& result_type = result.GetType();
  D_ASSERT(result_type.id() == LogicalTypeId::STRUCT);
  auto& child_types = StructType::GetChildTypes(result_type);
  auto& child_vectors = StructVector::GetEntries(result);
  D_ASSERT(child_types.size() == child_vectors.size());
  for (idx_t i = 0; i < child_types.size(); i++) {
    auto& name = child_types[i].first;
    if (name == "value") {
      value = &child_vectors[i];
    } else if (name == "typed_value") {
      typed_value = &child_vectors[i];
    }
  }

  if (typed_value) {
    VariantShreddingState shredding_state(typed_value->GetType(), count,
                                          kShreddedParquetVariantTypes);
    CreateValues(variant, *value, sel, value_index_sel, result_sel,
                 &shredding_state, count);

    SelectionVector null_values;
    if (shredding_state.count) {
      WriteTypedValues(variant, *typed_value, shredding_state.shredded_sel,
                       shredding_state.values_index_sel,
                       shredding_state.result_sel, shredding_state.count);
      //! 'shredding_state.result_sel' will always be a subset of 'result_sel',
      //! set the rows not in the subset to NULL
      idx_t sel_idx = 0;
      for (idx_t i = 0; i < count; i++) {
        auto original_index = result_sel ? result_sel->get_index(i) : i;
        if (sel_idx < shredding_state.count &&
            shredding_state.result_sel[sel_idx] == original_index) {
          sel_idx++;
          continue;
        }
        FlatVector::SetNull(*typed_value, original_index, true);
      }
    } else {
      //! Set all rows of the typed_value to NULL, nothing is shredded on
      for (idx_t i = 0; i < count; i++) {
        FlatVector::SetNull(*typed_value,
                            result_sel ? result_sel->get_index(i) : i, true);
      }
    }
  } else {
    CreateValues(variant, *value, sel, value_index_sel, result_sel, nullptr,
                 count);
  }
}

void ParquetVariantConversion::ToParquetVariant(const Vector& variant_vec,
                                                idx_t count, Vector& result) {
  // DuckDB Variant:
  // - keys = VARCHAR[]
  // - children = STRUCT(keys_index UINTEGER, values_index UINTEGER)[]
  // - values = STRUCT(type_id UTINYINT, byte_offset UINTEGER)[]
  // - data = BLOB

  // Parquet VARIANT:
  // - metadata = BLOB
  // - value = BLOB (+ typed_value when 'result' declares a shredded layout)

  RecursiveUnifiedVectorFormat recursive_format;
  Vector::RecursiveToUnifiedFormat(variant_vec, recursive_format);
  UnifiedVariantVectorData variant(recursive_format);

  auto& result_vectors = StructVector::GetEntries(result);
  auto& metadata = result_vectors[0];
  CreateMetadata(variant, metadata, count);

  ParquetVariantShredding shredding;
  shredding.WriteVariantValues(variant, result, nullptr, nullptr, nullptr,
                               count);
}

}  // namespace duckdb
