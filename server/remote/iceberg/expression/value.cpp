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

#include "server/remote/iceberg/expression/value.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

static Value TransformPartitionValueFromBlob(const string_t& blob,
                                             const LogicalType& type) {
  auto result = IcebergValue::DeserializeValue(blob, type);
  if (result.HasError()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG(result.GetError()));
  }
  return result.GetValue();
}

template<typename T>
static Value TransformPartitionValueTemplated(const Value& value,
                                              const LogicalType& type) {
  T val = value.GetValue<T>();
  string_t blob((const char*)&val, sizeof(T));
  return TransformPartitionValueFromBlob(blob, type);
}

bool IcebergValue::IsNaN(const Value& value) {
  return !value.IsNull() && value.type().IsFloating() &&
         Value::IsNan(value.GetValue<double>());
}

Value IcebergValue::TransformPartitionValue(const Value& value,
                                            const LogicalType& type) {
  D_ASSERT(!value.type().IsNested());
  // COPY's partition map contains textual values. VARCHAR and BLOB share a
  // physical type, but only BLOB contains bytes that should be decoded as
  // Iceberg values.
  if (value.type().id() == LogicalTypeId::VARCHAR) {
    return value.DefaultCastAs(type);
  }
  // DECIMAL partition values are already decoded as proper DuckDB DECIMALs by
  // the Avro reader. The blob round-trip below misinterprets the little-endian
  // internal representation as big-endian Iceberg bytes, producing garbage.
  // Return directly (or cast if params differ).
  if (value.type().id() == LogicalTypeId::DECIMAL) {
    if (value.type() == type) {
      return value;
    }
    return value.DefaultCastAs(type);
  }
  if (value.type().id() == LogicalTypeId::UUID) {
    return value.type() == type ? value : value.DefaultCastAs(type);
  }
  return irs::ResolveOr<DecimalTypes::With<bool, int8_t, float, double>>(
    value.type().InternalType(),
    [&]<typename T> {
      return TransformPartitionValueTemplated<T>(value, type);
    },
    [&] {
      if (value.type().InternalType() == PhysicalType::VARCHAR) {
        return TransformPartitionValueFromBlob(value.GetValueUnsafe<string_t>(),
                                               type);
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("TransformPartitionValue: Value: '", value.ToString(), "' -> '",
                type.ToString(), "'"));
    });
}

static DeserializeResult DeserializeError(const string_t& blob,
                                          const LogicalType& type) {
  return DeserializeResult(absl::StrCat(
    "Failed to deserialize blob '", blob.AsView(), "' of size ", blob.GetSize(),
    ", attempting to produce value of type '", type.ToString(), "'"));
}

static DeserializeResult DeserializeDecimal(const string_t& blob,
                                            const LogicalType& type) {
  D_ASSERT(type.id() == LogicalTypeId::DECIMAL);

  uint8_t width;
  uint8_t scale;
  if (!type.GetDecimalProperties(width, scale)) {
    return DeserializeError(blob, type);
  }

  auto physical_type = type.InternalType();
  if (blob.GetSize() == 0 || blob.GetSize() > GetTypeIdSize(physical_type)) {
    return DeserializeError(blob, type);
  }
  return irs::Resolve<DecimalTypes>(physical_type, [&]<typename T> {
    T value;
    Decimal::TryDecodeBigEndian(const_data_ptr_cast(blob.GetData()),
                                blob.GetSize(), value);
    return Value::DECIMAL(value, width, scale);
  });
}

static DeserializeResult DeserializeUUID(const string_t& blob,
                                         const LogicalType& type) {
  D_ASSERT(type.id() == LogicalTypeId::UUID);

  if (blob.GetSize() != sizeof(uhugeint_t)) {
    return DeserializeError(blob, type);
  }

  return Value::UUID(UUID::FromBlob(const_data_ptr_cast(blob.GetData())));
}

template<typename T, typename... PROMOTED>
static DeserializeResult ReadBytes(const string_t& blob,
                                   const LogicalType& type) {
  if (blob.GetSize() == sizeof(T)) {
    return Value::CreateValue(Load<T>(const_data_ptr_cast(blob.GetData())));
  }
  if constexpr (sizeof...(PROMOTED) != 0) {
    return ReadBytes<PROMOTED...>(blob, type);
  } else {
    return DeserializeError(blob, type);
  }
}

//! FIXME: because of schema evolution, there are rules for inferring the
//! correct type that we need to apply: See
//! https://iceberg.apache.org/spec/#schema-evolution
DeserializeResult IcebergValue::DeserializeValue(
  const string_t& blob, const LogicalType& type,
  std::optional<SerializeBound> bound) {
  switch (type.id()) {
    case LogicalTypeId::INTEGER:
      return ReadBytes<int32_t>(blob, type);
    case LogicalTypeId::BIGINT:
      return ReadBytes<int64_t, int32_t>(blob, type);
    case LogicalTypeId::DATE:
      return ReadBytes<date_t>(blob, type);
    case LogicalTypeId::TIME:
      return ReadBytes<dtime_t>(blob, type);
    case LogicalTypeId::TIMESTAMP:
      return ReadBytes<timestamp_t, date_t>(blob, type);
    case LogicalTypeId::TIMESTAMP_TZ:
      return ReadBytes<timestamp_tz_t>(blob, type);
    case LogicalTypeId::TIMESTAMP_NS:
      return ReadBytes<timestamp_ns_t, date_t>(blob, type);
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return ReadBytes<timestamp_tz_ns_t>(blob, type);
    case LogicalTypeId::FLOAT:
      return ReadBytes<float>(blob, type);
    case LogicalTypeId::DOUBLE:
      return ReadBytes<double, float>(blob, type);
    case LogicalTypeId::BLOB: {
      return Value::BLOB((data_ptr_t)blob.GetData(), blob.GetSize());
    }
    case LogicalTypeId::VARCHAR: {
      auto data = blob.GetData();
      auto size = blob.GetSize();
      if (irs::utf8_utils::IsValid(data, size)) {
        return Value(std::string_view{data, size});
      }
      if (!bound) {
        return DeserializeError(blob, type);
      }
      // Previous versions of DuckDB-Iceberg truncated string metrics to N
      // bytes, which could split a multi-byte character and produce invalid
      // UTF-8. Repair the bound from its longest valid UTF-8 prefix.
      const idx_t len = irs::utf8_utils::ValidPrefixLength(data, size);
      if (len == 0) {
        return DeserializeError(blob, type);
      }
      if (*bound == SerializeBound::LOWER_BOUND) {
        return Value(std::string_view{data, len});
      }
      // The stored bytes continue past the prefix, so the prefix itself is too
      // small.
      std::string rounded;
      if (!TruncateAndIncrementString(std::string_view{data, size}, rounded,
                                      len)) {
        return DeserializeError(blob, type);
      }
      return Value(std::move(rounded));
    }
    case LogicalTypeId::DECIMAL: {
      return DeserializeDecimal(blob, type);
    }
    case LogicalTypeId::BOOLEAN: {
      if (blob.GetSize() != 1) {
        return DeserializeError(blob, type);
      }
      const bool val = blob.GetData()[0] != '\0';
      return Value::BOOLEAN(val);
    }
    case LogicalTypeId::UUID:
      return DeserializeUUID(blob, type);
    default:
      break;
  }
  return DeserializeError(blob, type);
}

std::string_view IcebergValue::TruncateString(std::string_view input,
                                              idx_t max_length) {
  // A prefix truncated on a code-point boundary is a valid lower bound (<=
  // input).
  return input.substr(0, irs::utf8_utils::CharacterStart(input, max_length));
}

bool IcebergValue::TruncateAndIncrementString(std::string_view input,
                                              std::string& result,
                                              idx_t max_length) {
  // If the whole value fits within the bound length it is itself a valid
  // (exact) upper bound; nothing to truncate or increment.
  if (input.size() <= max_length) {
    result = input;
    return true;
  }

  // Truncate to a code-point boundary, then round up to a valid upper bound by
  // incrementing the last code point. If every code point is the maximum, no
  // representable upper bound exists and the caller should omit it (it is
  // optional).
  result = TruncateString(input, max_length);
  return irs::utf8_utils::FindNextLegalUtf8(result);
}

template<typename T>
static SerializeResult WriteBytes(const LogicalType& type, const Value& input) {
  const auto value = input.GetValue<T>();
  if constexpr (requires { T::infinity(); }) {
    if (!Value::IsFinite(value)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Cannot write infinity/-infinity for type ", type.ToString()));
    }
  }
  return SerializeResult(
    type, Value::BLOB(const_data_ptr_cast(&value), sizeof(value)));
}

SerializeResult IcebergValue::SerializeValue(
  const Value& input_value, const LogicalType& column_type,
  SerializeBound bound_type, const IcebergMetricsConfig& metrics_config) {
  switch (column_type.id()) {
    case LogicalTypeId::INTEGER:
      return WriteBytes<int32_t>(column_type, input_value);
    case LogicalTypeId::BIGINT:
      return WriteBytes<int64_t>(column_type, input_value);
    case LogicalTypeId::FLOAT:
      return WriteBytes<float>(column_type, input_value);
    case LogicalTypeId::DOUBLE:
      return WriteBytes<double>(column_type, input_value);
    case LogicalTypeId::DATE:
      return WriteBytes<date_t>(column_type, input_value);
    case LogicalTypeId::TIMESTAMP:
      return WriteBytes<timestamp_t>(column_type, input_value);
    case LogicalTypeId::TIMESTAMP_TZ:
      return WriteBytes<timestamp_tz_t>(column_type, input_value);
    case LogicalTypeId::TIMESTAMP_NS:
      return WriteBytes<timestamp_ns_t>(column_type, input_value);
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return WriteBytes<timestamp_tz_ns_t>(column_type, input_value);
    case LogicalTypeId::VARCHAR: {
      auto input = input_value.GetValue<std::string>();
      std::string incremented;
      std::string_view val;
      if (bound_type == SerializeBound::UPPER_BOUND) {
        // an upper bound must be truncated and rounded up to stay >= every
        // value
        if (!TruncateAndIncrementString(input, incremented,
                                        metrics_config.truncate_length)) {
          // No representable upper bound could be produced; omit it (optional
          // per spec).
          return SerializeResult();
        }
        val = incremented;
      } else {
        // a truncated prefix is already a valid lower bound (<= every value)
        val = TruncateString(input, metrics_config.truncate_length);
      }
      auto serialized_val =
        Value::BLOB(reinterpret_cast<const_data_ptr_t>(val.data()), val.size());
      return SerializeResult(column_type, serialized_val);
    }
    case LogicalTypeId::DECIMAL: {
      const auto decimal = input_value.DefaultCastAs(column_type);
      return irs::Resolve<DecimalTypes>(
        column_type.InternalType(), [&]<typename T> {
          data_t bytes[sizeof(hugeint_t)];
          const auto size =
            Decimal::EncodeShortest(decimal.GetValueUnsafe<T>(), bytes);
          return SerializeResult(column_type, Value::BLOB(bytes, size));
        });
    }
    case LogicalTypeId::BLOB: {
      // do not double serialize blob values.
      if (input_value.type() != LogicalType::VARCHAR) {
        return SerializeResult(column_type, input_value);
      }
      const auto& hex = StringValue::Get(input_value);
      std::string bytes;
      if (!absl::HexStringToBytes(hex, &bytes)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("Cannot write a blob bound from '", hex,
                                "': it is not a hex string"));
      }
      return SerializeResult(
        column_type,
        Value::BLOB(const_data_ptr_cast(bytes.data()), bytes.size()));
    }
    case LogicalTypeId::BOOLEAN: {
      //! Iceberg serializes boolean bounds as a single byte: 0x00 = false, 0x01
      //! = true. The value arrives as a string ("0"/"1" from parquet
      //! RETURN_STATS column stats -- proper since duckdb#20222 -- or
      //! "true"/"false" from the partition-value VARCHAR cast in the
      //! manifest-list writer); the BOOLEAN cast accepts both forms.
      const uint8_t val =
        input_value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>() ? 1
                                                                         : 0;
      auto serialized_val =
        Value::BLOB(const_data_ptr_cast(&val), sizeof(uint8_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
      // GEOMETRY and VARIANT bounds are not produced via this string-Value
      // path; they require multi-double / variant-binary encodings built inline
      // at the stats-collection site (see IcebergInsertGlobalState::AddFiles).
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::VARIANT:
    default:
      break;
  }
  // return no serialized value, also no error.
  return SerializeResult();
}

}  // namespace duckdb
