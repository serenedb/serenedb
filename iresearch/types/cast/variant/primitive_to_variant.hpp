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

#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb::variant {

struct PlainPayload {};

struct EnumPayload {
  const string_t* values;
};

struct DecimalPayload {
  uint8_t width;
  uint8_t scale;
};

template<typename T, typename PAYLOAD>
static idx_t VariantValueSize(const T& value, const PAYLOAD& payload) {
  if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
    return VariantValueSize(payload.values[value], PlainPayload{});
  } else if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
    return EncodingUtil::LEB128Size(payload.width) +
           EncodingUtil::LEB128Size(payload.scale) + sizeof(T);
  } else if constexpr (std::is_same_v<T, bool>) {
    return 0;
  } else if constexpr (std::is_same_v<T, string_t>) {
    return EncodingUtil::LEB128Size(value.GetSize()) + value.GetSize();
  } else {
    return sizeof(T);
  }
}

template<typename T, typename PAYLOAD>
static void WriteVariantValue(data_ptr_t out, const T& value,
                              const PAYLOAD& payload) {
  if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
    WriteVariantValue(out, payload.values[value], PlainPayload{});
  } else if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
    out += EncodingUtil::EncodeUnsignedLEB128(out, payload.width);
    out += EncodingUtil::EncodeUnsignedLEB128(out, payload.scale);
    Store(value, out);
  } else if constexpr (std::is_same_v<T, string_t>) {
    out += EncodingUtil::EncodeUnsignedLEB128(out, value.GetSize());
    memcpy(out, value.GetData(), value.GetSize());
  } else if constexpr (!std::is_same_v<T, bool>) {
    Store(value, out);
  }
}

template<bool WRITE_DATA, bool IGNORE_NULLS, VariantLogicalType TYPE_ID,
         typename T, typename PAYLOAD = PlainPayload>
static bool ConvertPrimitiveTemplated(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root,
  const PAYLOAD& payload = {}) {
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);
  auto values_offset_data = OffsetData::GetValues(result.offsets);

  auto& source_format = source.source_format;
  auto& source_validity = source_format.validity;
  auto source_data = source_format.GetData<T>(source_format);

  auto& variant = result.variant;
  for (idx_t i = 0; i < count; i++) {
    auto index = source[i];

    auto result_index = selvec ? selvec->get_index(i) : i;
    auto& blob_offset = blob_offset_data[result_index];

    if (TYPE_ID != VariantLogicalType::VARIANT_NULL &&
        source_validity.RowIsValid(index)) {
      //! Write the value
      auto& val = source_data[index];
      auto type_id = TYPE_ID;
      if constexpr (std::is_same_v<T, bool>) {
        type_id =
          val ? VariantLogicalType::BOOL_TRUE : VariantLogicalType::BOOL_FALSE;
      }
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset, values_index_selvec, i,
                                       type_id);
      if constexpr (WRITE_DATA) {
        auto& blob_value = variant.blob_data[result_index];
        auto blob_value_data = data_ptr_cast(blob_value.GetDataWriteable());
        WriteVariantValue(blob_value_data + blob_offset, val, payload);
      }
      OffsetData::AddBlobOffset<WRITE_DATA>(blob_offset,
                                            VariantValueSize(val, payload));
    } else if constexpr (!IGNORE_NULLS) {
      HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                    blob_offset, values_index_selvec, i,
                                    is_root);
    }
  }
  return true;
}

template<bool WRITE_DATA, bool IGNORE_NULLS>
bool ConvertPrimitiveToVariant(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root) {
  auto& type = source.vec.GetType();
  const auto convert = [&]<typename T, VariantLogicalType TYPE_ID>(
                         const auto&... payload) IRS_FORCE_INLINE {
    return ConvertPrimitiveTemplated<WRITE_DATA, IGNORE_NULLS, TYPE_ID, T>(
      source, result, count, selvec, values_index_selvec, is_root, payload...);
  };
  const auto other = [&] {
    switch (type.id()) {
      case LogicalTypeId::SQLNULL:
        return convert
          .template operator()<int32_t, VariantLogicalType::VARIANT_NULL>();
      case LogicalTypeId::BOOLEAN:
        return convert
          .template operator()<bool, VariantLogicalType::BOOL_TRUE>();
      case LogicalTypeId::CHAR:
        return convert
          .template operator()<string_t, VariantLogicalType::VARCHAR>();
      case LogicalTypeId::DECIMAL: {
        DecimalPayload payload;
        type.GetDecimalProperties(payload.width, payload.scale);
        return irs::Resolve<DecimalTypes>(
          type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
            return convert.template operator()<T, VariantLogicalType::DECIMAL>(
              payload);
          });
      }
      case LogicalTypeId::ENUM: {
        auto& enum_values = EnumType::GetValuesInsertOrder(type);
        D_ASSERT(enum_values.GetVectorType() == VectorType::FLAT_VECTOR);
        const EnumPayload payload{FlatVector::GetData<string_t>(enum_values)};
        return irs::Resolve<EnumTypes>(
          type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
            return convert.template operator()<T, VariantLogicalType::VARCHAR>(
              payload);
          });
      }
      case LogicalTypeId::TYPE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Cannot convert TYPE to VARIANT"));
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Invalid LogicalType (", magic_enum::enum_name(type.id()),
                  ") for ConvertToVariant"));
    }
  };
  return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
    VariantTypes::FromSQL(type.id()),
    [&]<typename T, VariantLogicalType TYPE_ID> IRS_FORCE_INLINE {
      return convert.template operator()<T, TYPE_ID>();
    },
    other);
}

}  // namespace duckdb::variant
