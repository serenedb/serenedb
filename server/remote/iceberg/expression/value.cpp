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
#include "iresearch/types/geometry.hpp"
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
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
  switch (value.type().InternalType()) {
    case PhysicalType::BOOL:
      return TransformPartitionValueTemplated<bool>(value, type);
    case PhysicalType::INT8:
      return TransformPartitionValueTemplated<int8_t>(value, type);
    case PhysicalType::INT16:
      return TransformPartitionValueTemplated<int16_t>(value, type);
    case PhysicalType::INT32:
      return TransformPartitionValueTemplated<int32_t>(value, type);
    case PhysicalType::INT64:
      return TransformPartitionValueTemplated<int64_t>(value, type);
    case PhysicalType::INT128:
      return TransformPartitionValueTemplated<hugeint_t>(value, type);
    case PhysicalType::FLOAT:
      return TransformPartitionValueTemplated<float>(value, type);
    case PhysicalType::DOUBLE:
      return TransformPartitionValueTemplated<double>(value, type);
    case PhysicalType::VARCHAR: {
      return TransformPartitionValueFromBlob(value.GetValueUnsafe<string_t>(),
                                             type);
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("TransformPartitionValue: Value: '", value.ToString(), "' -> '",
                type.ToString(), "'"));
  }
}

static DeserializeResult DeserializeError(const string_t& blob,
                                          const LogicalType& type) {
  return DeserializeResult(absl::StrCat(
    "Failed to deserialize blob '", blob.AsView(), "' of size ", blob.GetSize(),
    ", attempting to produce value of type '", type.ToString(), "'"));
}

template<typename VALUE_TYPE>
static Value DeserializeDecimalTemplated(const string_t& blob, uint8_t width,
                                         uint8_t scale) {
  VALUE_TYPE ret = 0;
  //! The blob has to be smaller or equal to the size of the type
  D_ASSERT(blob.GetSize() <= sizeof(VALUE_TYPE));

  // Convert from big-endian to host byte order
  const uint8_t* src = reinterpret_cast<const uint8_t*>(blob.GetData());
  for (idx_t i = 0; i < blob.GetSize(); i++) {
    ret = (ret << 8) | src[i];
  }

  // Handle sign extension for negative numbers (if high bit is set)
  if (blob.GetSize() > 0 && (src[0] & 0x80)) {
    // Fill remaining bytes with 1s for negative numbers
    idx_t shift_amount = (sizeof(VALUE_TYPE) - blob.GetSize()) * 8;
    if (shift_amount > 0) {
      // Create a mask with 1s in the upper bits that need to be filled
      VALUE_TYPE mask = ((VALUE_TYPE)1 << shift_amount) - 1;
      mask = mask << (blob.GetSize() * 8);
      ret |= mask;
    }
  }

  return Value::DECIMAL(ret, width, scale);
}

static Value DeserializeHugeintDecimal(const string_t& blob, uint8_t width,
                                       uint8_t scale) {
  //! The blob has to be smaller or equal to the size of the type
  D_ASSERT(blob.GetSize() <= sizeof(hugeint_t));

  const uint8_t* src = reinterpret_cast<const uint8_t*>(blob.GetData());
  bool is_negative = blob.GetSize() > 0 && (src[0] & 0x80);

  // use unsigned integers for shifting
  uint64_t upper_val = is_negative ? ~uint64_t(0) : 0;
  uint64_t lower_val = is_negative ? ~uint64_t(0) : 0;

  for (idx_t i = 0; i < blob.GetSize(); i++) {
    upper_val = (upper_val << 8) | (lower_val >> 56);
    lower_val = (lower_val << 8) | src[i];
  }

  hugeint_t ret(static_cast<int64_t>(upper_val), lower_val);
  return Value::DECIMAL(ret, width, scale);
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
  switch (physical_type) {
    case PhysicalType::INT16: {
      return DeserializeDecimalTemplated<int16_t>(blob, width, scale);
    }
    case PhysicalType::INT32: {
      return DeserializeDecimalTemplated<int32_t>(blob, width, scale);
    }
    case PhysicalType::INT64: {
      return DeserializeDecimalTemplated<int64_t>(blob, width, scale);
    }
    case PhysicalType::INT128: {
      return DeserializeHugeintDecimal(blob, width, scale);
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("DeserializeDecimal not implemented for physical type '",
                magic_enum::enum_name(physical_type), "'"));
  }
}

static DeserializeResult DeserializeUUID(const string_t& blob,
                                         const LogicalType& type) {
  D_ASSERT(type.id() == LogicalTypeId::UUID);

  if (blob.GetSize() != sizeof(uhugeint_t)) {
    return DeserializeError(blob, type);
  }

  return Value::UUID(UUID::FromBlob(const_data_ptr_cast(blob.GetData())));
}

//! FIXME: because of schema evolution, there are rules for inferring the
//! correct type that we need to apply: See
//! https://iceberg.apache.org/spec/#schema-evolution
DeserializeResult IcebergValue::DeserializeValue(
  const string_t& blob, const LogicalType& type,
  std::optional<SerializeBound> bound) {
  switch (type.id()) {
    case LogicalTypeId::INTEGER: {
      if (blob.GetSize() != sizeof(int32_t)) {
        return DeserializeError(blob, type);
      }
      int32_t val;
      std::memcpy(&val, blob.GetData(), sizeof(int32_t));
      return Value::INTEGER(val);
    }
    case LogicalTypeId::BIGINT: {
      if (blob.GetSize() == sizeof(int32_t)) {
        //! Schema evolution happened: Infer the type as INTEGER
        return DeserializeValue(blob, LogicalType::INTEGER);
      } else if (blob.GetSize() == sizeof(int64_t)) {
        int64_t val;
        std::memcpy(&val, blob.GetData(), sizeof(int64_t));
        return Value::BIGINT(val);
      } else {
        return DeserializeError(blob, type);
      }
    }
    case LogicalTypeId::DATE: {
      if (blob.GetSize() != sizeof(int32_t)) {  // Dates are typically stored as
                                                // int32 (days since epoch)
        return DeserializeError(blob, type);
      }
      int32_t days_since_epoch;
      std::memcpy(&days_since_epoch, blob.GetData(), sizeof(int32_t));
      // Convert to DuckDB date
      date_t date = Date::EpochDaysToDate(days_since_epoch);
      return Value::DATE(date);
    }
    case LogicalTypeId::TIMESTAMP: {
      if (blob.GetSize() == sizeof(int32_t)) {
        //! Schema evolution happened: Infer the type as DATE
        return DeserializeValue(blob, LogicalType::DATE);
      } else if (blob.GetSize() ==
                 sizeof(int64_t)) {  // Timestamps are typically stored as int64
                                     // (microseconds since epoch)
        int64_t micros_since_epoch;
        std::memcpy(&micros_since_epoch, blob.GetData(), sizeof(int64_t));
        // Convert to DuckDB timestamp using microseconds
        timestamp_t timestamp =
          Timestamp::FromEpochMicroSeconds(micros_since_epoch);
        return Value::TIMESTAMP(timestamp);
      } else {
        return DeserializeError(blob, type);
      }
    }
    case LogicalTypeId::TIMESTAMP_TZ: {
      if (blob.GetSize() !=
          sizeof(
            int64_t)) {  // Assuming stored as int64 (microseconds since epoch)
        return DeserializeError(blob, type);
      }
      int64_t micros_since_epoch;
      std::memcpy(&micros_since_epoch, blob.GetData(), sizeof(int64_t));
      // Convert to DuckDB timestamp using microseconds
      timestamp_t timestamp =
        Timestamp::FromEpochMicroSeconds(micros_since_epoch);
      // Create a TIMESTAMPTZ Value
      return Value::TIMESTAMPTZ(timestamp_tz_t(timestamp));
    }
    case LogicalTypeId::DOUBLE: {
      if (blob.GetSize() == sizeof(float)) {
        //! Schema evolution happened: Infer the type as FLOAT
        return DeserializeValue(blob, LogicalType::FLOAT);
      } else if (blob.GetSize() == sizeof(double)) {
        double val;
        std::memcpy(&val, blob.GetData(), sizeof(double));
        return Value::DOUBLE(val);
      } else {
        return DeserializeError(blob, type);
      }
    }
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
    case LogicalTypeId::FLOAT: {
      if (blob.GetSize() != sizeof(float)) {
        return DeserializeError(blob, type);
      }
      float val;
      std::memcpy(&val, blob.GetData(), sizeof(float));
      return Value::FLOAT(val);
    }
    case LogicalTypeId::TIME: {
      if (blob.GetSize() != sizeof(int64_t)) {
        return DeserializeError(blob, type);
      }
      //! bound stores microseconds since midnight
      dtime_t val;
      std::memcpy(&val.value, blob.GetData(), sizeof(int64_t));
      return Value::TIME(val);
    }
    case LogicalTypeId::TIMESTAMP_NS:
      if (blob.GetSize() == sizeof(int32_t)) {
        //! Schema evolution happened: Infer the type as DATE
        return DeserializeValue(blob, LogicalType::DATE);
      } else if (blob.GetSize() ==
                 sizeof(int64_t)) {  // Timestamps are typically stored as int64
                                     // (microseconds since epoch)
        int64_t nanos_since_epoch;
        std::memcpy(&nanos_since_epoch, blob.GetData(), sizeof(int64_t));
        // Convert to DuckDB timestamp using nanoseconds
        timestamp_ns_t timestamp(nanos_since_epoch);
        return Value::TIMESTAMPNS(timestamp);
      } else {
        return DeserializeError(blob, type);
      }
    case LogicalTypeId::TIMESTAMP_TZ_NS: {
      if (blob.GetSize() != sizeof(int64_t)) {
        return DeserializeError(blob, type);
      }
      int64_t nanos_since_epoch;
      std::memcpy(&nanos_since_epoch, blob.GetData(), sizeof(int64_t));
      return Value::TIMESTAMPTZNS(timestamp_tz_ns_t(nanos_since_epoch));
    }
    case LogicalTypeId::UUID:
      return DeserializeUUID(blob, type);
    default:
      break;
  }
  return DeserializeError(blob, type);
}

// Largest length <= max_length that doesn't split a multi-byte UTF-8 character
// (INVALID_INDEX = no truncation), so a truncated bound stays valid UTF-8.
static idx_t TruncateToCodePointBoundary(std::string_view input,
                                         idx_t max_length) {
  if (max_length >= input.size()) {
    return input.size();
  }
  idx_t len = max_length;
  while (len < input.size() &&
         (static_cast<unsigned char>(input[len]) & 0xC0) == 0x80) {
    len--;
  }
  return len;
}

std::string_view IcebergValue::TruncateString(std::string_view input,
                                              idx_t max_length) {
  // A prefix truncated on a code-point boundary is a valid lower bound (<=
  // input).
  return input.substr(0, TruncateToCodePointBoundary(input, max_length));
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
  // incrementing the last code point below.
  idx_t len = TruncateToCodePointBoundary(input, max_length);

  // Round the truncated prefix up to a valid upper bound by incrementing the
  // last code point to the next scalar value (skipping the UTF-16 surrogate
  // range). This works on whole code points rather than raw bytes, so it is
  // correct for multi-byte UTF-8 (e.g. full-width or Turkish titles). If the
  // last code point is already the maximum, drop it and carry the increment to
  // the previous one. If every code point is the maximum, no representable
  // upper bound exists and the caller should omit it (it is optional).
  while (len > 0) {
    // find the start of the last code point in input[0, len)
    idx_t last_start = len - 1;
    while (last_start > 0 &&
           (static_cast<unsigned char>(input[last_start]) & 0xC0) == 0x80) {
      last_start--;
    }
    int cp_size;
    int32_t codepoint =
      irs::utf8_utils::Utf8ToCodepoint(input.data() + last_start, cp_size,
                                       input.size() - last_start) +
      1;
    if (codepoint >= 0xD800 && codepoint <= 0xDFFF) {
      // skip the surrogate range to the next valid scalar value
      codepoint = 0xE000;
    }
    char encoded[4];
    int encoded_size;
    if (irs::utf8_utils::CodepointToUtf8(codepoint, encoded_size, encoded)) {
      result = absl::StrCat(
        input.substr(0, last_start),
        std::string_view{encoded, static_cast<size_t>(encoded_size)});
      return true;
    }
    // the last code point was U+10FFFF and cannot be incremented; drop it and
    // carry the increment to the preceding code point.
    len = last_start;
  }
  return false;
}

SerializeResult IcebergValue::SerializeValue(
  Value input_value, const LogicalType& column_type, SerializeBound bound_type,
  const IcebergMetricsConfig& metrics_config) {
  switch (column_type.id()) {
    case LogicalTypeId::INTEGER: {
      int32_t val = input_value.GetValue<int32_t>();
      auto serialized_const_data_ptr = const_data_ptr_cast<int32_t>(&val);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int32_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::BIGINT: {
      int64_t val = input_value.GetValue<int64_t>();
      auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&val);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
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
    case LogicalTypeId::FLOAT: {
      float val = input_value.GetValue<float>();
      auto serialized_const_data_ptr = const_data_ptr_cast<float>(&val);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(float));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::DOUBLE: {
      double val = input_value.GetValue<double>();
      auto serialized_const_data_ptr = const_data_ptr_cast<double>(&val);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(double));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::DATE: {
      date_t val = input_value.GetValue<date_t>();
      if (val == date_t::infinity() || val == date_t::ninfinity()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Cannot write infinity/-infinity for date type"));
      }
      int32_t epoch_days = Date::EpochDays(val);
      auto serialized_const_data_ptr =
        const_data_ptr_cast<int32_t>(&epoch_days);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int32_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::TIMESTAMP: {
      timestamp_t val = input_value.GetValue<timestamp_t>();
      if (val == timestamp_t::infinity() || val == timestamp_t::ninfinity()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Cannot write infinity/-infinity for timestamp type"));
      }
      int64_t micros_since_epoch = val.value;
      auto serialized_const_data_ptr =
        const_data_ptr_cast<int64_t>(&micros_since_epoch);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::TIMESTAMP_TZ: {
      timestamp_tz_t val = input_value.GetValue<timestamp_tz_t>();
      if (val == timestamp_tz_t::infinity() ||
          val == timestamp_tz_t::ninfinity()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Cannot write infinity/-infinity for date type"));
      }
      // Get the timestamp component (microseconds since epoch in UTC)
      int64_t micros_since_epoch = val.value;
      auto serialized_const_data_ptr =
        const_data_ptr_cast<int64_t>(&micros_since_epoch);
      // create blob value of int32
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
      auto ret = SerializeResult(column_type, serialized_val);
      return ret;
    }
    case LogicalTypeId::TIMESTAMP_NS: {
      timestamp_ns_t val = input_value.GetValue<timestamp_ns_t>();
      if (!Value::IsFinite(val)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Cannot write infinity/-infinity for timestamp_ns type"));
      }
      int64_t nanos_since_epoch = val.value;
      auto serialized_const_data_ptr =
        const_data_ptr_cast<int64_t>(&nanos_since_epoch);
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
      return SerializeResult(column_type, serialized_val);
    }
    case LogicalTypeId::TIMESTAMP_TZ_NS: {
      timestamp_tz_ns_t val = input_value.GetValue<timestamp_tz_ns_t>();
      if (!Value::IsFinite(val)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Cannot write infinity/-infinity for timestamptz_ns type"));
      }
      int64_t nanos_since_epoch = val.value;
      auto serialized_const_data_ptr =
        const_data_ptr_cast<int64_t>(&nanos_since_epoch);
      auto serialized_val =
        Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
      return SerializeResult(column_type, serialized_val);
    }
    case LogicalTypeId::DECIMAL: {
      auto decimal_as_string = input_value.GetValue<std::string>();
      auto dec_pos = decimal_as_string.find(".");
      // remove the decimal point if found (when scale is 0 there is no decimal
      // point)
      if (dec_pos != std::string::npos) {
        decimal_as_string.erase(dec_pos, 1);
      }
      auto unscaled =
        Value(decimal_as_string).DefaultCastAs(LogicalType::HUGEINT);
      auto unscaled_hugeint = unscaled.GetValue<hugeint_t>();
      std::vector<uint8_t> big_endian_bytes;
      bool needs_positive_padding = false;
      bool needs_negative_padding = false;
      constexpr int huge_int_bytes = sizeof(hugeint_t);
      bool first_val = false;
      bool is_negative = unscaled_hugeint < 0;
      for (int i = 0; i < huge_int_bytes; i++) {
        uint8_t get_8 = static_cast<uint8_t>(static_cast<uhugeint_t>(
          unscaled_hugeint >> ((huge_int_bytes - i - 1) * 8)));
        if (is_negative && (get_8 == 0xFF) && !first_val) {
          // number is negative, these are sign-extending bytes that are not
          // important
          continue;
        }
        if (!is_negative && (get_8 == 0x00) && !first_val) {
          // number is positive and these sign-extending bytes that are not
          // important
          continue;
        }
        if (!first_val) {
          // check if we need padding
          if (is_negative && ((get_8 & 0x80) != 0x80)) {
            // negative padding is needed. the number is negative
            // but the most significant byte is not 1
            needs_negative_padding = true;
          } else if (!is_negative && ((get_8 & 0x80) == 0x80)) {
            // yes padding needed, number is positive but most significant byte
            // is 1, sign extend with one byte of 0x00
            needs_positive_padding = true;
          }
          first_val = true;
        }
        big_endian_bytes.push_back(get_8);
      }
      if (!first_val) {
        // value is 0 or -1
        big_endian_bytes.push_back(is_negative ? (uint8_t)0xFF : (uint8_t)0x00);
      } else {
        // insert padding at the beginning so big endian encoding is unambiguous
        if (needs_negative_padding) {
          big_endian_bytes.insert(big_endian_bytes.begin(), 0xFF);
        }
        if (needs_positive_padding) {
          big_endian_bytes.insert(big_endian_bytes.begin(), 0x00);
        }
      }

      // use big_endian_bytes directly as it is already in big endian order
      auto ret_val =
        Value::BLOB(const_data_ptr_cast<uint8_t>(big_endian_bytes.data()),
                    big_endian_bytes.size());
      auto ret = SerializeResult(column_type, ret_val);
      return ret;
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
