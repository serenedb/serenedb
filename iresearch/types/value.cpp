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

#include "iresearch/types/value.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/string_view.h>

#include <cmath>
#include <cstring>
#include <ranges>
#include <utility>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value_map.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/types/variant/comparison.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/error_manager.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/variant.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Extra Value Info
//===--------------------------------------------------------------------===//
enum class ExtraValueInfoType : uint8_t {
  INVALID_TYPE_INFO = 0,
  STRING_VALUE_INFO = 1,
  NESTED_VALUE_INFO = 2,
};

struct ExtraValueInfo {
  explicit ExtraValueInfo(ExtraValueInfoType type) : type(type) {}
  virtual ~ExtraValueInfo() = default;

  ExtraValueInfoType type;

 public:
  bool Equals(ExtraValueInfo* other_p) const {
    if (!other_p) {
      return false;
    }
    if (type != other_p->type) {
      return false;
    }
    return EqualsInternal(other_p);
  }

  template<typename T>
  T& Get() {
    if (type != T::TYPE) {
      throw InternalException("ExtraValueInfo type mismatch");
    }
    return (T&)*this;
  }

 protected:
  virtual bool EqualsInternal(ExtraValueInfo* other_p) const { return true; }
};

//===--------------------------------------------------------------------===//
// String Value Info
//===--------------------------------------------------------------------===//
struct StringValueInfo : public ExtraValueInfo {
  static constexpr const ExtraValueInfoType TYPE =
    ExtraValueInfoType::STRING_VALUE_INFO;

 public:
  explicit StringValueInfo(std::string str_p)
    : ExtraValueInfo(ExtraValueInfoType::STRING_VALUE_INFO),
      str(std::move(str_p)) {}

  const std::string& GetString() { return str; }

 protected:
  bool EqualsInternal(ExtraValueInfo* other_p) const override {
    return other_p->Get<StringValueInfo>().str == str;
  }

  std::string str;
};

//===--------------------------------------------------------------------===//
// Nested Value Info
//===--------------------------------------------------------------------===//
struct NestedValueInfo : public ExtraValueInfo {
  static constexpr const ExtraValueInfoType TYPE =
    ExtraValueInfoType::NESTED_VALUE_INFO;

 public:
  NestedValueInfo() : ExtraValueInfo(ExtraValueInfoType::NESTED_VALUE_INFO) {}
  explicit NestedValueInfo(std::vector<Value> values_p)
    : ExtraValueInfo(ExtraValueInfoType::NESTED_VALUE_INFO),
      values(std::move(values_p)) {}

  const std::vector<Value>& GetValues() { return values; }

 protected:
  bool EqualsInternal(ExtraValueInfo* other_p) const override {
    return other_p->Get<NestedValueInfo>().values == values;
  }

  std::vector<Value> values;
};
//===--------------------------------------------------------------------===//
// Value
//===--------------------------------------------------------------------===//
Value::Value(LogicalType type) : type_(std::move(type)), is_null(true) {}

Value::Value(int32_t val) : type_(LogicalType::INTEGER), is_null(false) {
  value_.integer = val;
}

Value::Value(bool val) : type_(LogicalType::BOOLEAN), is_null(false) {
  value_.boolean = val;
}

Value::Value(int64_t val) : type_(LogicalType::BIGINT), is_null(false) {
  value_.bigint = val;
}

Value::Value(float val) : type_(LogicalType::FLOAT), is_null(false) {
  value_.float_ = val;
}

Value::Value(double val) : type_(LogicalType::DOUBLE), is_null(false) {
  value_.double_ = val;
}

Value::Value(const Identifier& val) : Value(val.GetIdentifierName()) {}

Value::Value(const char* val) : Value(absl::NullSafeStringView(val)) {}

Value::Value(std::nullptr_t val) : Value(LogicalType::VARCHAR) {}

Value::Value(string_t val) : Value(val.AsView()) {}

Value::Value(std::string val) : type_(LogicalType::VARCHAR), is_null(false) {
  if (!Value::StringIsValid(val.c_str(), val.size())) {
    throw ErrorManager::InvalidUnicodeError(val, "value construction");
  }
  value_info_ = std::make_shared<StringValueInfo>(std::move(val));
}

Value::Value(std::string_view val)
  : type_(LogicalType::VARCHAR), is_null(false) {
  if (!Value::StringIsValid(val.data(), val.size())) {
    throw ErrorManager::InvalidUnicodeError(val, "value construction");
  }
  value_info_ = std::make_shared<StringValueInfo>(std::string(val));
}

Value::~Value() = default;

Value::Value(const Value& other) = default;

Value::Value(Value&& other) noexcept = default;

Value& Value::operator=(const Value& other) = default;

Value& Value::operator=(Value&& other) noexcept = default;

Value Value::MinimumValue(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return Value::BOOLEAN(false);
    case LogicalTypeId::TINYINT:
      return Value::TINYINT(std::numeric_limits<int8_t>::min());
    case LogicalTypeId::SMALLINT:
      return Value::SMALLINT(std::numeric_limits<int16_t>::min());
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::SQLNULL:
      return Value::INTEGER(std::numeric_limits<int32_t>::min());
    case LogicalTypeId::BIGINT:
      return Value::BIGINT(std::numeric_limits<int64_t>::min());
    case LogicalTypeId::HUGEINT:
      return Value::HUGEINT(NumericLimits<hugeint_t>::Minimum());
    case LogicalTypeId::UHUGEINT:
      return Value::UHUGEINT(NumericLimits<uhugeint_t>::Minimum());
    case LogicalTypeId::UUID:
      return Value::UUID(NumericLimits<hugeint_t>::Minimum());
    case LogicalTypeId::UTINYINT:
      return Value::UTINYINT(std::numeric_limits<uint8_t>::min());
    case LogicalTypeId::USMALLINT:
      return Value::USMALLINT(std::numeric_limits<uint16_t>::min());
    case LogicalTypeId::UINTEGER:
      return Value::UINTEGER(std::numeric_limits<uint32_t>::min());
    case LogicalTypeId::UBIGINT:
      return Value::UBIGINT(std::numeric_limits<uint64_t>::min());
    case LogicalTypeId::DATE:
      return Value::DATE(Date::FromDate(
        Date::DATE_MIN_YEAR, Date::DATE_MIN_MONTH, Date::DATE_MIN_DAY));
    case LogicalTypeId::TIME:
      return Value::TIME(dtime_t(0));
    case LogicalTypeId::TIME_NS:
      return Value::TIME_NS(dtime_ns_t(0));
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(timestamp_t(timestamp_t::ninfinity().value + 1));
    case LogicalTypeId::TIMESTAMP_SEC: {
      // Get the minimum timestamp and convert it to timestamp_sec_t.
      const auto min_ts =
        MinimumValue(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      const timestamp_sec_t ts(min_ts.value / Interval::MICROS_PER_SEC);
      return Value::TIMESTAMPSEC(ts);
    }
    case LogicalTypeId::TIMESTAMP_MS: {
      // Get the minimum timestamp and convert it to timestamp_ms_t.
      const auto min_ts =
        MinimumValue(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      const timestamp_ms_t ts(min_ts.value / Interval::MICROS_PER_MSEC);
      return Value::TIMESTAMPMS(ts);
    }
    case LogicalTypeId::TIMESTAMP_NS:
      return Value::TIMESTAMPNS(
        timestamp_ns_t(timestamp_ns_t::ninfinity().value + 1));
    case LogicalTypeId::TIME_TZ:
      // "00:00:00+1559" from the PG docs, but actually 00:00:00+15:59:59
      return Value::TIMETZ(dtime_tz_t(dtime_t(0), dtime_tz_t::MAX_OFFSET));
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(
        timestamp_tz_t(timestamp_tz_t::ninfinity().value + 1));
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(
        timestamp_tz_ns_t(timestamp_tz_ns_t::ninfinity().value + 1));
    case LogicalTypeId::INTERVAL:
      return Value::INTERVAL(NumericLimits<interval_t>::Minimum());
    case LogicalTypeId::FLOAT:
      return Value::FLOAT(NumericLimits<float>::Minimum());
    case LogicalTypeId::DOUBLE:
      return Value::DOUBLE(NumericLimits<double>::Minimum());
    case LogicalTypeId::DECIMAL: {
      auto width = DecimalType::GetWidth(type);
      auto scale = DecimalType::GetScale(type);
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return Value::DECIMAL(
            int16_t(-NumericHelper::POWERS_OF_TEN[width] + 1), width, scale);
        case PhysicalType::INT32:
          return Value::DECIMAL(
            int32_t(-NumericHelper::POWERS_OF_TEN[width] + 1), width, scale);
        case PhysicalType::INT64:
          return Value::DECIMAL(
            int64_t(-NumericHelper::POWERS_OF_TEN[width] + 1), width, scale);
        case PhysicalType::INT128:
          return Value::DECIMAL(-Hugeint::POWERS_OF_TEN[width] + 1, width,
                                scale);
        default:
          throw InternalException("Unknown decimal type");
      }
    }
    case LogicalTypeId::ENUM:
      return Value::ENUM(0, type);
    case LogicalTypeId::BIGNUM:
      return Value::BIGNUM(Bignum::VarcharToBignum(
        "-179769313486231570814527423731704356798070567525844996598917476803157"
        "260780028538760589558632766878171540"
        "4589535143824642343213268894641827684675467035375169860499105765512820"
        "762454900903893289440758685084551339"
        "4230458323690322294816580855933212334827479782620414472316873817718091"
        "9299881250404026184124858368"));
    default:
      throw InvalidTypeException(type, "MinimumValue requires numeric type");
  }
}

Value Value::MaximumValue(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return Value::BOOLEAN(true);
    case LogicalTypeId::TINYINT:
      return Value::TINYINT(std::numeric_limits<int8_t>::max());
    case LogicalTypeId::SMALLINT:
      return Value::SMALLINT(std::numeric_limits<int16_t>::max());
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::SQLNULL:
      return Value::INTEGER(std::numeric_limits<int32_t>::max());
    case LogicalTypeId::BIGINT:
      return Value::BIGINT(std::numeric_limits<int64_t>::max());
    case LogicalTypeId::HUGEINT:
      return Value::HUGEINT(NumericLimits<hugeint_t>::Maximum());
    case LogicalTypeId::UHUGEINT:
      return Value::UHUGEINT(NumericLimits<uhugeint_t>::Maximum());
    case LogicalTypeId::UUID:
      return Value::UUID(NumericLimits<hugeint_t>::Maximum());
    case LogicalTypeId::UTINYINT:
      return Value::UTINYINT(std::numeric_limits<uint8_t>::max());
    case LogicalTypeId::USMALLINT:
      return Value::USMALLINT(std::numeric_limits<uint16_t>::max());
    case LogicalTypeId::UINTEGER:
      return Value::UINTEGER(std::numeric_limits<uint32_t>::max());
    case LogicalTypeId::UBIGINT:
      return Value::UBIGINT(std::numeric_limits<uint64_t>::max());
    case LogicalTypeId::DATE:
      return Value::DATE(Date::FromDate(
        Date::DATE_MAX_YEAR, Date::DATE_MAX_MONTH, Date::DATE_MAX_DAY));
    case LogicalTypeId::TIME:
      // 24:00:00 according to PG
      return Value::TIME(dtime_t(Interval::MICROS_PER_DAY));
    case LogicalTypeId::TIME_NS:
      // 24:00:00 according to PG
      return Value::TIME_NS(dtime_ns_t(Interval::NANOS_PER_DAY));
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(
        timestamp_t(std::numeric_limits<int64_t>::max() - 1));
    case LogicalTypeId::TIMESTAMP_SEC: {
      // Get the maximum timestamp and convert it to timestamp_s_t.
      const auto max_ts =
        MaximumValue(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      const timestamp_sec_t ts(max_ts.value / Interval::MICROS_PER_SEC);
      return Value::TIMESTAMPSEC(ts);
    }
    case LogicalTypeId::TIMESTAMP_MS: {
      // Get the maximum timestamp and convert it to timestamp_ms_t.
      const auto max_ts =
        MaximumValue(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
      const timestamp_ms_t ts(max_ts.value / Interval::MICROS_PER_MSEC);
      return Value::TIMESTAMPMS(ts);
    }
    case LogicalTypeId::TIMESTAMP_NS: {
      const auto ts = timestamp_ns_t(std::numeric_limits<int64_t>::max() - 1);
      return Value::TIMESTAMPNS(ts);
    }
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(
        timestamp_tz_t(std::numeric_limits<int64_t>::max() - 1));
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(
        timestamp_tz_ns_t(std::numeric_limits<int64_t>::max() - 1));
    case LogicalTypeId::TIME_TZ:
      // "24:00:00-1559" from the PG docs but actually "24:00:00-15:59:59".
      return Value::TIMETZ(
        dtime_tz_t(dtime_t(Interval::MICROS_PER_DAY), dtime_tz_t::MIN_OFFSET));
    case LogicalTypeId::INTERVAL:
      return Value::INTERVAL(NumericLimits<interval_t>::Maximum());
    case LogicalTypeId::FLOAT:
      return Value::FLOAT(NumericLimits<float>::Maximum());
    case LogicalTypeId::DOUBLE:
      return Value::DOUBLE(NumericLimits<double>::Maximum());
    case LogicalTypeId::DECIMAL: {
      auto width = DecimalType::GetWidth(type);
      auto scale = DecimalType::GetScale(type);
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return Value::DECIMAL(
            int16_t(NumericHelper::POWERS_OF_TEN[width] - 1), width, scale);
        case PhysicalType::INT32:
          return Value::DECIMAL(
            int32_t(NumericHelper::POWERS_OF_TEN[width] - 1), width, scale);
        case PhysicalType::INT64:
          return Value::DECIMAL(
            int64_t(NumericHelper::POWERS_OF_TEN[width] - 1), width, scale);
        case PhysicalType::INT128:
          return Value::DECIMAL(Hugeint::POWERS_OF_TEN[width] - 1, width,
                                scale);
        default:
          throw InternalException("Unknown decimal type");
      }
    }
    case LogicalTypeId::ENUM: {
      auto enum_size = EnumType::GetSize(type);
      return Value::ENUM(enum_size - (enum_size ? 1 : 0), type);
    }
    case LogicalTypeId::BIGNUM:
      return Value::BIGNUM(Bignum::VarcharToBignum(
        "1797693134862315708145274237317043567980705675258449965989174768031572"
        "607800285387605895586327668781715404"
        "5895351438246423432132688946418276846754670353751698604991057655128207"
        "624549009038932894407586850845513394"
        "2304583236903222948165808559332123348274797826204144723168738177180919"
        "299881250404026184124858368"));
    default:
      throw InvalidTypeException(type, "MaximumValue requires numeric type");
  }
}

Value Value::Infinity(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::DATE:
      return Value::DATE(date_t::infinity());
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(timestamp_t::infinity());
    case LogicalTypeId::TIMESTAMP_SEC:
      return Value::TIMESTAMPSEC(timestamp_sec_t::infinity());
    case LogicalTypeId::TIMESTAMP_MS:
      return Value::TIMESTAMPMS(timestamp_ms_t::infinity());
    case LogicalTypeId::TIMESTAMP_NS:
      return Value::TIMESTAMPNS(timestamp_ns_t::infinity());
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(timestamp_tz_t::infinity());
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(timestamp_tz_ns_t::infinity());
    case LogicalTypeId::FLOAT:
      return Value::FLOAT(std::numeric_limits<float>::infinity());
    case LogicalTypeId::DOUBLE:
      return Value::DOUBLE(std::numeric_limits<double>::infinity());
    default:
      throw InvalidTypeException(type, "Infinity requires numeric type");
  }
}

Value Value::NegativeInfinity(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::DATE:
      return Value::DATE(date_t::ninfinity());
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(timestamp_t::ninfinity());
    case LogicalTypeId::TIMESTAMP_SEC:
      return Value::TIMESTAMPSEC(timestamp_sec_t::ninfinity());
    case LogicalTypeId::TIMESTAMP_MS:
      return Value::TIMESTAMPMS(timestamp_ms_t::ninfinity());
    case LogicalTypeId::TIMESTAMP_NS:
      return Value::TIMESTAMPNS(timestamp_ns_t::ninfinity());
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(timestamp_tz_t::ninfinity());
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(timestamp_tz_ns_t::ninfinity());
    case LogicalTypeId::FLOAT:
      return Value::FLOAT(-std::numeric_limits<float>::infinity());
    case LogicalTypeId::DOUBLE:
      return Value::DOUBLE(-std::numeric_limits<double>::infinity());
    default:
      throw InvalidTypeException(type,
                                 "NegativeInfinity requires numeric type");
  }
}

Value Value::BOOLEAN(bool value) {
  Value result(LogicalType::BOOLEAN);
  result.value_.boolean = value;
  result.is_null = false;
  return result;
}

Value Value::TINYINT(int8_t value) {
  Value result(LogicalType::TINYINT);
  result.value_.tinyint = value;
  result.is_null = false;
  return result;
}

Value Value::SMALLINT(int16_t value) {
  Value result(LogicalType::SMALLINT);
  result.value_.smallint = value;
  result.is_null = false;
  return result;
}

Value Value::INTEGER(int32_t value) {
  Value result(LogicalType::INTEGER);
  result.value_.integer = value;
  result.is_null = false;
  return result;
}

Value Value::BIGINT(int64_t value) {
  Value result(LogicalType::BIGINT);
  result.value_.bigint = value;
  result.is_null = false;
  return result;
}

Value Value::HUGEINT(hugeint_t value) {
  Value result(LogicalType::HUGEINT);
  result.value_.hugeint = value;
  result.is_null = false;
  return result;
}

Value Value::UHUGEINT(uhugeint_t value) {
  Value result(LogicalType::UHUGEINT);
  result.value_.uhugeint = value;
  result.is_null = false;
  return result;
}

Value Value::UUID(hugeint_t value) {
  Value result(LogicalType::UUID);
  result.value_.hugeint = value;
  result.is_null = false;
  return result;
}

Value Value::UUID(const std::string& value) {
  Value result(LogicalType::UUID);
  result.value_.hugeint = UUID::FromString(value);
  result.is_null = false;
  return result;
}

Value Value::UTINYINT(uint8_t value) {
  Value result(LogicalType::UTINYINT);
  result.value_.utinyint = value;
  result.is_null = false;
  return result;
}

Value Value::USMALLINT(uint16_t value) {
  Value result(LogicalType::USMALLINT);
  result.value_.usmallint = value;
  result.is_null = false;
  return result;
}

Value Value::UINTEGER(uint32_t value) {
  Value result(LogicalType::UINTEGER);
  result.value_.uinteger = value;
  result.is_null = false;
  return result;
}

Value Value::UBIGINT(uint64_t value) {
  Value result(LogicalType::UBIGINT);
  result.value_.ubigint = value;
  result.is_null = false;
  return result;
}

template<>
bool Value::IsFinite(date_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_sec_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_ms_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_ns_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_tz_t input) {
  return input.IsFinite();
}

template<>
bool Value::IsFinite(timestamp_tz_ns_t input) {
  return input.IsFinite();
}

bool Value::StringIsValid(const char* str, idx_t length) {
  return irs::utf8_utils::IsValid(str, length);
}

Value Value::DECIMAL(int16_t value, uint8_t width, uint8_t scale) {
  return Value::DECIMAL(int64_t(value), width, scale);
}

Value Value::DECIMAL(int32_t value, uint8_t width, uint8_t scale) {
  return Value::DECIMAL(int64_t(value), width, scale);
}

Value Value::DECIMAL(int64_t value, uint8_t width, uint8_t scale) {
  auto decimal_type = LogicalType::DECIMAL(width, scale);
  Value result(decimal_type);
  switch (decimal_type.InternalType()) {
    case PhysicalType::INT16:
      result.value_.smallint = NumericCast<int16_t>(value);
      break;
    case PhysicalType::INT32:
      result.value_.integer = NumericCast<int32_t>(value);
      break;
    case PhysicalType::INT64:
      result.value_.bigint = value;
      break;
    default:
      result.value_.hugeint = value;
      break;
  }
  result.type_.Verify();
  result.is_null = false;
  return result;
}

Value Value::DECIMAL(hugeint_t value, uint8_t width, uint8_t scale) {
  D_ASSERT(width >= Decimal::MAX_WIDTH_INT64 &&
           width <= Decimal::MAX_WIDTH_INT128);
  Value result(LogicalType::DECIMAL(width, scale));
  result.value_.hugeint = value;
  result.is_null = false;
  return result;
}

Value Value::FLOAT(float value) {
  Value result(LogicalType::FLOAT);
  result.value_.float_ = value;
  result.is_null = false;
  return result;
}

Value Value::DOUBLE(double value) {
  Value result(LogicalType::DOUBLE);
  result.value_.double_ = value;
  result.is_null = false;
  return result;
}

Value Value::POINTER(uintptr_t value) {
  Value result(LogicalType::POINTER);
  result.value_.pointer = value;
  result.is_null = false;
  return result;
}

Value Value::DATE(date_t value) {
  Value result(LogicalType::DATE);
  result.value_.date = value;
  result.is_null = false;
  return result;
}

Value Value::TIME(dtime_t value) {
  Value result(LogicalType::TIME);
  result.value_.time = value;
  result.is_null = false;
  return result;
}

Value Value::TIME_NS(dtime_ns_t value) {
  Value result(LogicalType::TIME_NS);
  result.value_.time_ns = value;
  result.is_null = false;
  return result;
}

Value Value::TIMETZ(dtime_tz_t value) {
  Value result(LogicalType::TIME_TZ);
  result.value_.timetz = value;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMP(timestamp_t value) {
  Value result(LogicalType::TIMESTAMP);
  result.value_.timestamp = value;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMPSEC(timestamp_sec_t timestamp) {
  Value result(LogicalType::TIMESTAMP_S);
  result.value_.timestamp_s = timestamp;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMPMS(timestamp_ms_t timestamp) {
  Value result(LogicalType::TIMESTAMP_MS);
  result.value_.timestamp_ms = timestamp;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMPNS(timestamp_ns_t timestamp) {
  Value result(LogicalType::TIMESTAMP_NS);
  result.value_.timestamp_ns = timestamp;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMPTZ(timestamp_tz_t value) {
  Value result(LogicalType::TIMESTAMP_TZ);
  result.value_.timestamp_tz = value;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMPTZNS(timestamp_tz_ns_t value) {
  Value result(LogicalType::TIMESTAMP_TZ_NS);
  result.value_.timestamp_tz_ns = value;
  result.is_null = false;
  return result;
}

Value Value::TIMESTAMP(date_t date, dtime_t time) {
  return Value::TIMESTAMP(Timestamp::FromDatetime(date, time));
}

Value Value::STRUCT(const LogicalType& type, std::vector<Value> struct_values) {
  Value result;
  auto& child_types = StructType::GetChildTypes(type);
  for (size_t i = 0; i < struct_values.size(); i++) {
    if (struct_values[i].type() != child_types[i].second) {
      struct_values[i] = struct_values[i].DefaultCastAs(child_types[i].second);
    }
  }
  result.value_info_ =
    std::make_shared<NestedValueInfo>(std::move(struct_values));
  result.type_ = type;
  result.is_null = false;
  return result;
}

Value Value::STRUCT(child_list_t<Value> values) {
  child_list_t<LogicalType> child_types;
  std::vector<Value> struct_values;
  for (auto& child : values) {
    child_types.push_back(
      std::make_pair(std::move(child.first), child.second.type()));
    struct_values.push_back(std::move(child.second));
  }
  return Value::STRUCT(LogicalType::STRUCT(child_types),
                       std::move(struct_values));
}

Value Value::TUPLE(std::vector<Value> values) {
  std::vector<LogicalType> child_types;
  child_types.reserve(values.size());
  for (auto& child : values) {
    child_types.push_back(child.type());
  }
  return Value::STRUCT(LogicalType::TUPLE(std::move(child_types)),
                       std::move(values));
}

Value Value::VARIANT(std::vector<Value> val) {
  D_ASSERT(val.size() == 4);
  D_ASSERT(val[0].type().id() == LogicalTypeId::LIST);
  D_ASSERT(val[1].type().id() == LogicalTypeId::LIST);
  D_ASSERT(val[2].type().id() == LogicalTypeId::LIST);
  D_ASSERT(val[3].type().id() == LogicalTypeId::BLOB);
  return Value::STRUCT(LogicalType::VARIANT(), std::move(val));
}

void MapKeyCheck(value_set_t& unique_keys, const Value& key) {
  // NULL key check.
  if (key.IsNull()) {
    MapVector::EvalMapInvalidReason(MapInvalidReason::NULL_KEY);
  }

  // Duplicate key check.
  if (!unique_keys.insert(key).second) {
    MapVector::EvalMapInvalidReason(MapInvalidReason::DUPLICATE_KEY);
  }
}

Value Value::MAP(const LogicalType& child_type,
                 std::vector<Value> values) {  // NOLINT
  std::vector<Value> map_keys;
  std::vector<Value> map_values;
  map_keys.reserve(values.size());
  map_values.reserve(values.size());

  for (auto& val : values) {
    D_ASSERT(val.type().InternalType() == PhysicalType::STRUCT);
    auto& children = StructValue::GetChildren(val);
    D_ASSERT(children.size() == 2);
    map_keys.push_back(children[0]);
    map_values.push_back(children[1]);
  }

  auto& key_type = StructType::GetChildType(child_type, 0);
  auto& value_type = StructType::GetChildType(child_type, 1);
  return Value::MAP(key_type, value_type, std::move(map_keys),
                    std::move(map_values));
}

Value Value::MAP(const LogicalType& key_type, const LogicalType& value_type,
                 std::vector<Value> keys, std::vector<Value> values) {
  D_ASSERT(keys.size() == values.size());
  Value result;

  result.type_ = LogicalType::MAP(key_type, value_type);
  result.is_null = false;
  value_set_t unique_keys;

  const auto& struct_type = ListType::GetChildType(result.type_);
  for (idx_t i = 0; i < keys.size(); i++) {
    std::vector<Value> new_children;
    new_children.reserve(2);

    auto& key = keys[i];
    if (key.type() != key_type) {
      key = key.DefaultCastAs(key_type);
    }
    MapKeyCheck(unique_keys, key);

    new_children.push_back(std::move(key));
    new_children.push_back(std::move(values[i]));
    values[i] = Value::STRUCT(struct_type, std::move(new_children));
  }

  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(values));
  return result;
}

Value Value::MAP(const InsertionOrderPreservingMap<std::string>& kv_pairs) {
  Value result;
  result.type_ = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
  result.is_null = false;
  std::vector<Value> pairs;
  for (auto& kv : kv_pairs) {
    pairs.push_back(
      Value::STRUCT({{"key", Value(kv.first)}, {"value", Value(kv.second)}}));
  }
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(pairs));
  return result;
}

Value Value::UNION(child_list_t<LogicalType> members, uint8_t tag,
                   Value value) {
  D_ASSERT(!members.empty());
  D_ASSERT(members.size() <= UnionType::MAX_UNION_MEMBERS);
  D_ASSERT(members.size() > tag);

  D_ASSERT(value.type() == members[tag].second);

  Value result;
  result.is_null = false;
  // add the tag to the front of the struct
  std::vector<Value> union_values;
  union_values.emplace_back(Value::UTINYINT(tag));
  for (idx_t i = 0; i < members.size(); i++) {
    if (i != tag) {
      union_values.emplace_back(members[i].second);
    } else {
      union_values.emplace_back(nullptr);
    }
  }
  union_values[tag + 1] = std::move(value);
  result.value_info_ =
    std::make_shared<NestedValueInfo>(std::move(union_values));
  result.type_ = LogicalType::UNION(std::move(members));
  return result;
}

Value Value::LIST(const LogicalType& child_type, std::vector<Value> values) {
  Value result;
  result.type_ = LogicalType::LIST(child_type);
  result.is_null = false;
  for (auto& val : values) {
    if (val.type() != child_type) {
      val = val.DefaultCastAs(child_type);
    }
  }
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(values));
  return result;
}

Value Value::LIST(std::vector<Value> values) {
  if (values.empty()) {
    throw InternalException(
      "Value::LIST(values) cannot be used to make an empty list - use "
      "Value::LIST(type, values) instead");
  }
  auto& type = values[0].type();
  return Value::LIST(type, std::move(values));
}

Value Value::ARRAY(const LogicalType& child_type, std::vector<Value> values) {
  Value result;
  result.type_ = LogicalType::ARRAY(child_type, values.size());
  for (auto& val : values) {
    if (val.type() != child_type) {
      val = val.DefaultCastAs(child_type);
    }
  }
  result.value_info_ = std::make_shared<NestedValueInfo>(std::move(values));
  result.is_null = false;
  return result;
}

Value Value::BLOB(const_data_ptr_t data, idx_t len) {
  return BLOB_RAW(std::string(const_char_ptr_cast(data), len));
}

Value Value::BLOB_RAW(std::string data) {  // NOLINT
  Value result(LogicalType::BLOB);
  result.is_null = false;
  result.value_info_ = std::make_shared<StringValueInfo>(std::move(data));
  return result;
}

Value Value::BIGNUM(const_data_ptr_t data, idx_t len) {
  return BIGNUM(std::string(const_char_ptr_cast(data), len));
}

Value Value::BIGNUM(std::string data) {
  Value result(LogicalType::BIGNUM);
  result.is_null = false;
  result.value_info_ = std::make_shared<StringValueInfo>(std::move(data));
  return result;
}

Value Value::GEOMETRY(const_data_ptr_t data, idx_t len,
                      const CoordinateReferenceSystem& crs) {
  Value result;
  result.type_ = LogicalType::GEOMETRY(
    crs);  // construct type explicitly so that we get the LogicalTypeInfo
  result.is_null = false;
  result.value_info_ = std::make_shared<StringValueInfo>(
    std::string(const_char_ptr_cast(data), len));
  return result;
}

Value Value::GEOMETRY(const_data_ptr_t data, idx_t len) {
  Value result;
  result.type_ = LogicalType::GEOMETRY();  // construct type explicitly so that
                                           // we get the LogicalTypeInfo
  result.is_null = false;
  result.value_info_ = std::make_shared<StringValueInfo>(
    std::string(const_char_ptr_cast(data), len));
  return result;
}

Value Value::TYPE(const LogicalType& type) {
  MemoryStream stream;
  BinarySerializer::Serialize(type, stream);
  auto data_ptr = const_char_ptr_cast(stream.GetData());
  auto data_len = stream.GetPosition();

  Value result(LogicalType::TYPE());
  result.is_null = false;
  result.value_info_ =
    std::make_shared<StringValueInfo>(std::string(data_ptr, data_len));
  return result;
}

Value Value::TYPE(const string_t& serialized_type) {
  Value result(LogicalType::TYPE());
  result.is_null = false;
  result.value_info_ =
    std::make_shared<StringValueInfo>(serialized_type.GetString());
  return result;
}

Value Value::BLOB(const std::string& data) {
  Value result(LogicalType::BLOB);
  result.is_null = false;
  result.value_info_ =
    std::make_shared<StringValueInfo>(Blob::ToBlob(string_t(data)));
  return result;
}

Value Value::BIT(const_data_ptr_t data, idx_t len) {
  Value result(LogicalType::BIT);
  result.is_null = false;
  result.value_info_ = std::make_shared<StringValueInfo>(
    std::string(const_char_ptr_cast(data), len));
  return result;
}

Value Value::BIT(const std::string& data) {
  Value result(LogicalType::BIT);
  result.is_null = false;
  result.value_info_ =
    std::make_shared<StringValueInfo>(Bit::ToBit(string_t(data)));
  return result;
}

Value Value::ENUM(uint64_t value, const LogicalType& original_type) {
  D_ASSERT(original_type.id() == LogicalTypeId::ENUM);
  Value result(original_type);
  switch (original_type.InternalType()) {
    case PhysicalType::UINT8:
      result.value_.utinyint = NumericCast<uint8_t>(value);
      break;
    case PhysicalType::UINT16:
      result.value_.usmallint = NumericCast<uint16_t>(value);
      break;
    case PhysicalType::UINT32:
      result.value_.uinteger = NumericCast<uint32_t>(value);
      break;
    default:
      throw InternalException("Incorrect Physical Type for ENUM");
  }
  result.is_null = false;
  return result;
}

Value Value::INTERVAL(int32_t months, int32_t days, int64_t micros) {
  Value result(LogicalType::INTERVAL);
  result.is_null = false;
  result.value_.interval.months = months;
  result.value_.interval.days = days;
  result.value_.interval.micros = micros;
  return result;
}

Value Value::INTERVAL(interval_t interval) {
  return Value::INTERVAL(interval.months, interval.days, interval.micros);
}

//===--------------------------------------------------------------------===//
// CreateValue
//===--------------------------------------------------------------------===//
template<>
Value Value::CreateValue(bool value) {
  return Value::BOOLEAN(value);
}

template<>
Value Value::CreateValue(int8_t value) {
  return Value::TINYINT(value);
}

template<>
Value Value::CreateValue(int16_t value) {
  return Value::SMALLINT(value);
}

template<>
Value Value::CreateValue(int32_t value) {
  return Value::INTEGER(value);
}

template<>
Value Value::CreateValue(int64_t value) {
  return Value::BIGINT(value);
}

template<>
Value Value::CreateValue(uint8_t value) {
  return Value::UTINYINT(value);
}

template<>
Value Value::CreateValue(uint16_t value) {
  return Value::USMALLINT(value);
}

template<>
Value Value::CreateValue(uint32_t value) {
  return Value::UINTEGER(value);
}

template<>
Value Value::CreateValue(uint64_t value) {
  return Value::UBIGINT(value);
}

template<>
Value Value::CreateValue(hugeint_t value) {
  return Value::HUGEINT(value);
}

template<>
Value Value::CreateValue(uhugeint_t value) {
  return Value::UHUGEINT(value);
}

template<>
Value Value::CreateValue(date_t value) {
  return Value::DATE(value);
}

template<>
Value Value::CreateValue(dtime_t value) {
  return Value::TIME(value);
}

template<>
Value Value::CreateValue(dtime_ns_t value) {
  return Value::TIME_NS(value);
}

template<>
Value Value::CreateValue(dtime_tz_t value) {
  return Value::TIMETZ(value);
}

template<>
Value Value::CreateValue(timestamp_t value) {
  return Value::TIMESTAMP(value);
}

template<>
Value Value::CreateValue(timestamp_sec_t value) {
  return Value::TIMESTAMPSEC(value);
}

template<>
Value Value::CreateValue(timestamp_ms_t value) {
  return Value::TIMESTAMPMS(value);
}

template<>
Value Value::CreateValue(timestamp_ns_t value) {
  return Value::TIMESTAMPNS(value);
}

template<>
Value Value::CreateValue(timestamp_tz_t value) {
  return Value::TIMESTAMPTZ(value);
}

template<>
Value Value::CreateValue(timestamp_tz_ns_t value) {
  return Value::TIMESTAMPTZNS(value);
}

template<>
Value Value::CreateValue(const char* value) {
  return Value(std::string_view(value));
}

template<>
Value Value::CreateValue(string_t value) {
  return Value(value);
}

template<>
Value Value::CreateValue(float value) {
  return Value::FLOAT(value);
}

template<>
Value Value::CreateValue(double value) {
  return Value::DOUBLE(value);
}

template<>
Value Value::CreateValue(interval_t value) {
  return Value::INTERVAL(value);
}

template<>
Value Value::CreateValue(Value value) {
  return value;
}

//===--------------------------------------------------------------------===//
// GetValue
//===--------------------------------------------------------------------===//
template<typename T>
T Value::GetValueInternal() const {
  if (IsNull()) {
    throw InternalException("Calling GetValueInternal on a value that is NULL");
  }
  switch (type_.id()) {
    case LogicalTypeId::BOOLEAN:
      return Cast::Operation<bool, T>(value_.boolean);
    case LogicalTypeId::TINYINT:
      return Cast::Operation<int8_t, T>(value_.tinyint);
    case LogicalTypeId::SMALLINT:
      return Cast::Operation<int16_t, T>(value_.smallint);
    case LogicalTypeId::INTEGER:
      return Cast::Operation<int32_t, T>(value_.integer);
    case LogicalTypeId::BIGINT:
      return Cast::Operation<int64_t, T>(value_.bigint);
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UUID:
      return Cast::Operation<hugeint_t, T>(value_.hugeint);
    case LogicalTypeId::UHUGEINT:
      return Cast::Operation<uhugeint_t, T>(value_.uhugeint);
    case LogicalTypeId::DATE:
      return Cast::Operation<date_t, T>(value_.date);
    case LogicalTypeId::TIME:
      return Cast::Operation<dtime_t, T>(value_.time);
    case LogicalTypeId::TIME_NS:
      return Cast::Operation<dtime_ns_t, T>(value_.time_ns);
    case LogicalTypeId::TIME_TZ:
      return Cast::Operation<dtime_tz_t, T>(value_.timetz);
    case LogicalTypeId::TIMESTAMP:
      return Cast::Operation<timestamp_t, T>(value_.timestamp);
    case LogicalTypeId::TIMESTAMP_SEC:
      return Cast::Operation<timestamp_sec_t, T>(value_.timestamp_s);
    case LogicalTypeId::TIMESTAMP_MS:
      return Cast::Operation<timestamp_ms_t, T>(value_.timestamp_ms);
    case LogicalTypeId::TIMESTAMP_NS:
      return Cast::Operation<timestamp_ns_t, T>(value_.timestamp_ns);
    case LogicalTypeId::TIMESTAMP_TZ:
      return Cast::Operation<timestamp_tz_t, T>(value_.timestamp_tz);
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Cast::Operation<timestamp_tz_ns_t, T>(value_.timestamp_tz_ns);
    case LogicalTypeId::UTINYINT:
      return Cast::Operation<uint8_t, T>(value_.utinyint);
    case LogicalTypeId::USMALLINT:
      return Cast::Operation<uint16_t, T>(value_.usmallint);
    case LogicalTypeId::UINTEGER:
      return Cast::Operation<uint32_t, T>(value_.uinteger);
    case LogicalTypeId::UBIGINT:
      return Cast::Operation<uint64_t, T>(value_.ubigint);
    case LogicalTypeId::FLOAT:
      return Cast::Operation<float, T>(value_.float_);
    case LogicalTypeId::DOUBLE:
      return Cast::Operation<double, T>(value_.double_);
    case LogicalTypeId::VARCHAR:
      return Cast::Operation<string_t, T>(StringValue::Get(*this).c_str());
    case LogicalTypeId::INTERVAL:
      return Cast::Operation<interval_t, T>(value_.interval);
    case LogicalTypeId::DECIMAL:
      return DefaultCastAs(LogicalType::DOUBLE).GetValueInternal<T>();
    case LogicalTypeId::ENUM: {
      switch (type_.InternalType()) {
        case PhysicalType::UINT8:
          return Cast::Operation<uint8_t, T>(value_.utinyint);
        case PhysicalType::UINT16:
          return Cast::Operation<uint16_t, T>(value_.usmallint);
        case PhysicalType::UINT32:
          return Cast::Operation<uint32_t, T>(value_.uinteger);
        default:
          throw InternalException("Invalid Internal Type for ENUMs");
      }
    }
    default:
      throw NotImplementedException("Unimplemented type \"%s\" for GetValue()",
                                    type_.ToString());
  }
}

template<>
bool Value::GetValue() const {
  return GetValueInternal<int8_t>();
}
template<>
int8_t Value::GetValue() const {
  return GetValueInternal<int8_t>();
}
template<>
int16_t Value::GetValue() const {
  return GetValueInternal<int16_t>();
}
template<>
int32_t Value::GetValue() const {
  if (type_.id() == LogicalTypeId::DATE) {
    return value_.integer;
  }
  return GetValueInternal<int32_t>();
}
template<>
int64_t Value::GetValue() const {
  if (IsNull()) {
    throw InternalException("Calling GetValue on a value that is NULL");
  }
  switch (type_.id()) {
    case LogicalTypeId::TIMESTAMP:
      return value_.timestamp.value;
    case LogicalTypeId::TIMESTAMP_SEC:
      return value_.timestamp_s.value;
    case LogicalTypeId::TIMESTAMP_MS:
      return value_.timestamp_ms.value;
    case LogicalTypeId::TIMESTAMP_NS:
      return value_.timestamp_ns.value;
    case LogicalTypeId::TIMESTAMP_TZ:
      return value_.timestamp_tz.value;
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return value_.timestamp_tz_ns.value;
    case LogicalTypeId::TIME:
      return value_.bigint;
    default:
      return GetValueInternal<int64_t>();
  }
}
template<>
hugeint_t Value::GetValue() const {
  return GetValueInternal<hugeint_t>();
}
template<>
uint8_t Value::GetValue() const {
  return GetValueInternal<uint8_t>();
}
template<>
uint16_t Value::GetValue() const {
  return GetValueInternal<uint16_t>();
}
template<>
uint32_t Value::GetValue() const {
  return GetValueInternal<uint32_t>();
}
template<>
uint64_t Value::GetValue() const {
  return GetValueInternal<uint64_t>();
}
template<>
uhugeint_t Value::GetValue() const {
  return GetValueInternal<uhugeint_t>();
}
template<>
std::string Value::GetValue() const {
  return ToString();
}
template<>
float Value::GetValue() const {
  return GetValueInternal<float>();
}
template<>
double Value::GetValue() const {
  return GetValueInternal<double>();
}
template<>
date_t Value::GetValue() const {
  return GetValueInternal<date_t>();
}
template<>
dtime_t Value::GetValue() const {
  return GetValueInternal<dtime_t>();
}

template<>
dtime_ns_t Value::GetValue() const {
  return GetValueInternal<dtime_ns_t>();
}

template<>
timestamp_t Value::GetValue() const {
  return GetValueInternal<timestamp_t>();
}

template<>
timestamp_sec_t Value::GetValue() const {
  return GetValueInternal<timestamp_sec_t>();
}

template<>
timestamp_ms_t Value::GetValue() const {
  return GetValueInternal<timestamp_ms_t>();
}

template<>
timestamp_ns_t Value::GetValue() const {
  return GetValueInternal<timestamp_ns_t>();
}

template<>
timestamp_tz_t Value::GetValue() const {
  return GetValueInternal<timestamp_tz_t>();
}

template<>
timestamp_tz_ns_t Value::GetValue() const {
  return GetValueInternal<timestamp_tz_ns_t>();
}

template<>
dtime_tz_t Value::GetValue() const {
  return GetValueInternal<dtime_tz_t>();
}

template<>
interval_t Value::GetValue() const {
  return GetValueInternal<interval_t>();
}

template<>
Value Value::GetValue() const {
  return Value(*this);
}

template<>
Identifier Value::GetValue() const {
  return Identifier(GetValue<std::string>());
}

uintptr_t Value::GetPointer() const {
  D_ASSERT(type() == LogicalType::POINTER);
  return value_.pointer;
}

Value Value::Numeric(const LogicalType& type, int64_t value) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      D_ASSERT(value == 0 || value == 1);
      return Value::BOOLEAN(value ? true : false);
    case LogicalTypeId::TINYINT:
      D_ASSERT(value >= std::numeric_limits<int8_t>::min() &&
               value <= std::numeric_limits<int8_t>::max());
      return Value::TINYINT((int8_t)value);
    case LogicalTypeId::SMALLINT:
      D_ASSERT(value >= std::numeric_limits<int16_t>::min() &&
               value <= std::numeric_limits<int16_t>::max());
      return Value::SMALLINT((int16_t)value);
    case LogicalTypeId::INTEGER:
      D_ASSERT(value >= std::numeric_limits<int32_t>::min() &&
               value <= std::numeric_limits<int32_t>::max());
      return Value::INTEGER((int32_t)value);
    case LogicalTypeId::BIGINT:
      return Value::BIGINT(value);
    case LogicalTypeId::UTINYINT:
      D_ASSERT(value >= std::numeric_limits<uint8_t>::min() &&
               value <= std::numeric_limits<uint8_t>::max());
      return Value::UTINYINT((uint8_t)value);
    case LogicalTypeId::USMALLINT:
      D_ASSERT(value >= std::numeric_limits<uint16_t>::min() &&
               value <= std::numeric_limits<uint16_t>::max());
      return Value::USMALLINT((uint16_t)value);
    case LogicalTypeId::UINTEGER:
      D_ASSERT(value >= std::numeric_limits<uint32_t>::min() &&
               value <= std::numeric_limits<uint32_t>::max());
      return Value::UINTEGER((uint32_t)value);
    case LogicalTypeId::UBIGINT:
      D_ASSERT(value >= 0);
      return Value::UBIGINT(NumericCast<uint64_t>(value));
    case LogicalTypeId::HUGEINT:
      return Value::HUGEINT(value);
    case LogicalTypeId::UHUGEINT:
      return Value::UHUGEINT(NumericCast<uint64_t>(value));
    case LogicalTypeId::DECIMAL:
      return Value::DECIMAL(value, DecimalType::GetWidth(type),
                            DecimalType::GetScale(type));
    case LogicalTypeId::FLOAT:
      return Value((float)value);
    case LogicalTypeId::DOUBLE:
      return Value((double)value);
    case LogicalTypeId::POINTER:
      return Value::POINTER(NumericCast<uintptr_t>(value));
    case LogicalTypeId::DATE:
      D_ASSERT(value >= std::numeric_limits<int32_t>::min() &&
               value <= std::numeric_limits<int32_t>::max());
      return Value::DATE(date_t(NumericCast<int32_t>(value)));
    case LogicalTypeId::TIME:
      return Value::TIME(dtime_t(value));
    case LogicalTypeId::TIME_NS:
      return Value::TIME_NS(dtime_ns_t(value));
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(timestamp_t(value));
    case LogicalTypeId::TIMESTAMP_SEC:
      return Value::TIMESTAMPSEC(timestamp_sec_t(value));
    case LogicalTypeId::TIMESTAMP_MS:
      return Value::TIMESTAMPMS(timestamp_ms_t(value));
    case LogicalTypeId::TIMESTAMP_NS:
      return Value::TIMESTAMPNS(timestamp_ns_t(value));
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(timestamp_tz_t(value));
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(timestamp_tz_ns_t(value));
    case LogicalTypeId::ENUM:
      return Value::ENUM(NumericCast<uint64_t>(value), type);
    default:
      throw InvalidTypeException(type, "Numeric requires numeric type");
  }
}

Value Value::Numeric(const LogicalType& type, hugeint_t value) {
#ifdef DEBUG
  // perform a throwing cast to verify that the type fits
  Value::HUGEINT(value).DefaultCastAs(type);
#endif
  switch (type.id()) {
    case LogicalTypeId::HUGEINT:
      return Value::HUGEINT(value);
    case LogicalTypeId::UBIGINT:
      return Value::UBIGINT(Hugeint::Cast<uint64_t>(value));
    default:
      return Value::Numeric(type, Hugeint::Cast<int64_t>(value));
  }
}

Value Value::Numeric(const LogicalType& type, uhugeint_t value) {
#ifdef DEBUG
  // perform a throwing cast to verify that the type fits
  Value::UHUGEINT(value).DefaultCastAs(type);
#endif
  switch (type.id()) {
    case LogicalTypeId::UHUGEINT:
      return Value::UHUGEINT(value);
    case LogicalTypeId::UBIGINT:
      return Value::UBIGINT(Uhugeint::Cast<uint64_t>(value));
    default:
      return Value::Numeric(type, Uhugeint::Cast<int64_t>(value));
  }
}

//===--------------------------------------------------------------------===//
// GetValueUnsafe
//===--------------------------------------------------------------------===//
template<>
bool Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::BOOL);
  return value_.boolean;
}

template<>
int8_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT8 ||
           type_.InternalType() == PhysicalType::BOOL);
  return value_.tinyint;
}

template<>
int16_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT16);
  return value_.smallint;
}

template<>
int32_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT32);
  return value_.integer;
}

template<>
int64_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.bigint;
}

template<>
hugeint_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT128);
  return value_.hugeint;
}

template<>
uint8_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::UINT8);
  return value_.utinyint;
}

template<>
uint16_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::UINT16);
  return value_.usmallint;
}

template<>
uint32_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::UINT32);
  return value_.uinteger;
}

template<>
uint64_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::UINT64);
  return value_.ubigint;
}

template<>
uhugeint_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::UINT128);
  return value_.uhugeint;
}

template<>
std::string Value::GetValueUnsafe() const {
  return StringValue::Get(*this);
}

template<>
string_t Value::GetValueUnsafe() const {
  return string_t(StringValue::Get(*this));
}

template<>
bignum_t Value::GetValueUnsafe() const {
  return bignum_t(StringValue::Get(*this));
}

template<>
float Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::FLOAT);
  return value_.float_;
}

template<>
double Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::DOUBLE);
  return value_.double_;
}

template<>
date_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT32);
  return value_.date;
}

template<>
dtime_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.time;
}

template<>
dtime_ns_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.time_ns;
}

template<>
dtime_tz_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timetz;
}

template<>
timestamp_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp;
}

template<>
timestamp_sec_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp_s;
}

template<>
timestamp_ms_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp_ms;
}

template<>
timestamp_ns_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp_ns;
}

template<>
timestamp_tz_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp_tz;
}

template<>
timestamp_tz_ns_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INT64);
  return value_.timestamp_tz_ns;
}

template<>
interval_t Value::GetValueUnsafe() const {
  D_ASSERT(type_.InternalType() == PhysicalType::INTERVAL);
  return value_.interval;
}

//===--------------------------------------------------------------------===//
// GetPointerToData
//===--------------------------------------------------------------------===//

//===--------------------------------------------------------------------===//
// Hash
//===--------------------------------------------------------------------===//
void Value::HashTo(absl::HashState state) const {
  HashDataTo(absl::HashState::combine(std::move(state), type_));
}

absl::HashState Value::HashDataTo(absl::HashState state) const {
  state = absl::HashState::combine(std::move(state), is_null);
  if (is_null) {
    return state;
  }
  const auto combine_children = [&](const std::vector<Value>& children) {
    StackDepth::Check();
    for (const auto& child : children) {
      state = child.HashDataTo(std::move(state));
    }
    return absl::HashState::combine(std::move(state), children.size());
  };
  switch (type_.InternalType()) {
    case PhysicalType::BOOL:
      return absl::HashState::combine(std::move(state), value_.boolean);
    case PhysicalType::INT8:
      return absl::HashState::combine(std::move(state), value_.tinyint);
    case PhysicalType::INT16:
      return absl::HashState::combine(std::move(state), value_.smallint);
    case PhysicalType::INT32:
      return absl::HashState::combine(std::move(state), value_.integer);
    case PhysicalType::INT64:
      return absl::HashState::combine(std::move(state), value_.bigint);
    case PhysicalType::UINT8:
      return absl::HashState::combine(std::move(state), value_.utinyint);
    case PhysicalType::UINT16:
      return absl::HashState::combine(std::move(state), value_.usmallint);
    case PhysicalType::UINT32:
      return absl::HashState::combine(std::move(state), value_.uinteger);
    case PhysicalType::UINT64:
      return absl::HashState::combine(std::move(state), value_.ubigint);
    case PhysicalType::INT128:
      return absl::HashState::combine(std::move(state), value_.hugeint);
    case PhysicalType::UINT128:
      return absl::HashState::combine(std::move(state), value_.uhugeint);
    case PhysicalType::FLOAT:
      return absl::HashState::combine(std::move(state), value_.float_);
    case PhysicalType::DOUBLE:
      return absl::HashState::combine(std::move(state), value_.double_);
    case PhysicalType::INTERVAL:
      return absl::HashState::combine(std::move(state), value_.interval);
    case PhysicalType::VARCHAR:
      return absl::HashState::combine(
        std::move(state), std::string_view{StringValue::Get(*this)});
    case PhysicalType::STRUCT:
      if (type_.id() == LogicalTypeId::VARIANT) {
        return absl::HashState::combine(std::move(state),
                                        VariantValue::GetKey(*this));
      }
      return combine_children(StructValue::GetChildren(*this));
    case PhysicalType::LIST:
      return combine_children(ListValue::GetChildren(*this));
    case PhysicalType::ARRAY:
      return combine_children(ArrayValue::GetChildren(*this));
    default:
      return state;
  }
}

std::string Value::ToString() const {
  if (IsNull()) {
    return "NULL";
  }
  if (type_ == LogicalType::VARCHAR) {
    return StringValue::Get(*this);
  }
  return StringValue::Get(DefaultCastAs(LogicalType::VARCHAR));
}

std::string Value::ToSQLString() const {
  if (IsNull()) {
    auto res = ToString();
    if (type_.id() != LogicalTypeId::SQLNULL) {
      absl::StrAppend(&res, "::", type_.ToString());
    }
    return res;
  }
  switch (type_.id()) {
    case LogicalTypeId::UUID:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::BIT:
    case LogicalTypeId::GEOMETRY:
      return absl::StrCat("'", ToString(), "'::", type_.ToString());
    case LogicalTypeId::BLOB:
      return absl::StrCat("'\\x",
                          absl::BytesToHexString(StringValue::Get(*this)),
                          "'::", type_.ToString());
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::ENUM:
    case LogicalTypeId::TYPE: {
      auto str_val = ToString();
      if (str_val.size() == 1 && str_val[0] == '\0') {
        return "chr(0)";
      }
      return absl::StrCat("'", absl::StrReplaceAll(str_val, {{"'", "''"}}),
                          "'");
    }
    case LogicalTypeId::VARIANT: {
      Vector tmp(*this, count_t(1));
      RecursiveUnifiedVectorFormat format;
      Vector::RecursiveToUnifiedFormat(tmp, format);
      UnifiedVariantVectorData vector_data(format);
      auto val = VariantUtils::ConvertVariantToValue(vector_data, 0, 0);
      if (val.type().id() == LogicalTypeId::STRUCT) {
        child_list_t<Value> children;
        auto& values = StructValue::GetChildren(val);
        for (idx_t i = 0; i < values.size(); i++) {
          children.emplace_back(
            StructType::GetChildName(val.type(), i),
            values[i].DefaultCastAs(LogicalType::VARIANT()));
        }
        val = Value::STRUCT(std::move(children));
        return absl::StrCat("CAST(", val.ToSQLString(), " AS VARIANT)");
      }
      if (val.type().id() == LogicalTypeId::LIST) {
        val = Value::LIST(LogicalType::VARIANT(), ListValue::GetChildren(val));
        return absl::StrCat("CAST(", val.ToSQLString(), " AS VARIANT)");
      }
      // Preserve the payload's type as well as its value (e.g. SMALLINT versus
      // INTEGER).
      return absl::StrCat("CAST(CAST(", val.ToSQLString(), " AS ",
                          val.type().ToString(), ") AS VARIANT)");
    }
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
      return NestedToSQLString(
        *this, [](const Value& child) { return child.ToSQLString(); });
    case LogicalTypeId::FLOAT:
      if (!std::isfinite(FloatValue::Get(*this)) ||
          (FloatValue::Get(*this) == 0 &&
           std::signbit(FloatValue::Get(*this)))) {
        return absl::StrCat("'", ToString(), "'::", type_.ToString());
      }
      return ToString();
    case LogicalTypeId::DOUBLE: {
      double val = DoubleValue::Get(*this);
      // A numeric -0.0 literal is parsed as DECIMAL, losing the floating-point
      // sign.
      if (val == 0 && std::signbit(val)) {
        return absl::StrCat("'", ToString(), "'::", type_.ToString());
      }
      if (!std::isfinite(val)) {
        if (!Value::IsNan(val)) {
          // to infinity and beyond
          return val < 0 ? "-1e1000" : "1e1000";
        }
        return absl::StrCat("'", ToString(), "'::", type_.ToString());
      }
      return ToString();
    }
    default:
      return ToString();
  }
}

std::string Value::NestedToSQLString(
  const Value& value,
  const std::function<std::string(const Value&)>& child_to_sql) {
  StackDepth::Check();
  auto& type = value.type();
  switch (type.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::STRUCT: {
      const bool is_unnamed = type.id() == LogicalTypeId::TUPLE;
      auto& child_types = StructType::GetChildTypes(type);
      auto& struct_values = StructValue::GetChildren(value);
      // a single-element tuple needs a trailing comma to round-trip: (1,) -
      // otherwise (1) is just grouping
      return absl::StrCat(
        is_unnamed ? "(" : "{",
        absl::StrJoin(std::views::iota(size_t{0}, struct_values.size()), ", ",
                      [&](std::string* out, size_t i) {
                        if (!is_unnamed) {
                          SQLStringFormatter()(out, child_types[i].first);
                          out->append(": ");
                        }
                        out->append(child_to_sql(struct_values[i]));
                      }),
        is_unnamed && struct_values.size() == 1 ? "," : "",
        is_unnamed ? ")" : "}");
    }
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY: {
      auto& children = ListOrArrayChildren(value);
      return absl::StrCat(
        "[",
        absl::StrJoin(children, ", ",
                      [&](std::string* out, const Value& child) {
                        out->append(child_to_sql(child));
                      }),
        "]");
    }
    case LogicalTypeId::MAP: {
      // A bare `MAP {...}` literal infers its element types from the entries
      // (and `MAP {}` infers MAP(INTEGER, INTEGER)), so it does not faithfully
      // round-trip on its own. Append an explicit cast to the real type
      return absl::StrCat(
        "MAP {",
        absl::StrJoin(MapValue::GetChildren(value), ", ",
                      [&](std::string* out, const Value& entry) {
                        auto& kv = StructValue::GetChildren(entry);
                        absl::StrAppend(out, child_to_sql(kv[0]), ": ",
                                        child_to_sql(kv[1]));
                      }),
        "}::", type.ToString());
    }
    case LogicalTypeId::UNION: {
      auto union_tag = UnionValue::GetTag(value);
      auto& tag_name = UnionType::GetMemberName(type, union_tag);
      return absl::StrCat("union_value(", SQLIdentifier::ToString(tag_name),
                          " := ", child_to_sql(UnionValue::GetValue(value)),
                          ")::", type.ToString());
    }
    default:
      throw InternalException(
        "Value::NestedToSQLString called on non-nested type %s",
        type.ToString());
  }
}

//===--------------------------------------------------------------------===//
// Type-specific getters
//===--------------------------------------------------------------------===//
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowGetOnNull(const LogicalType& type) {
  throw InternalException("Calling a getter of type %s on a NULL value",
                          type.ToString());
}

template<typename T>
T GetNonNull(const Value& value) {
  if (value.IsNull()) {
    ThrowGetOnNull(value.type());
  }
  return value.GetValueUnsafe<T>();
}

}  // namespace

bool BooleanValue::Get(const Value& value) { return GetNonNull<bool>(value); }

int8_t TinyIntValue::Get(const Value& value) {
  return GetNonNull<int8_t>(value);
}

int16_t SmallIntValue::Get(const Value& value) {
  return GetNonNull<int16_t>(value);
}

int32_t IntegerValue::Get(const Value& value) {
  return GetNonNull<int32_t>(value);
}

int64_t BigIntValue::Get(const Value& value) {
  return GetNonNull<int64_t>(value);
}

hugeint_t HugeIntValue::Get(const Value& value) {
  return GetNonNull<hugeint_t>(value);
}

uint8_t UTinyIntValue::Get(const Value& value) {
  return GetNonNull<uint8_t>(value);
}

uint16_t USmallIntValue::Get(const Value& value) {
  return GetNonNull<uint16_t>(value);
}

uint32_t UIntegerValue::Get(const Value& value) {
  return GetNonNull<uint32_t>(value);
}

uint64_t UBigIntValue::Get(const Value& value) {
  return GetNonNull<uint64_t>(value);
}

uhugeint_t UhugeIntValue::Get(const Value& value) {
  return GetNonNull<uhugeint_t>(value);
}

float FloatValue::Get(const Value& value) { return GetNonNull<float>(value); }

double DoubleValue::Get(const Value& value) {
  return GetNonNull<double>(value);
}

const std::string& StringValue::Get(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling StringValue::Get on a NULL value");
  }
  D_ASSERT(value.type().InternalType() == PhysicalType::VARCHAR);
  D_ASSERT(value.value_info_);
  return value.value_info_->Get<StringValueInfo>().GetString();
}

LogicalType TypeValue::GetType(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling TypeValue::GetType on a NULL value");
  }
  D_ASSERT(value.type().id() == LogicalTypeId::TYPE);
  D_ASSERT(value.value_info_);
  auto& type_str = value.value_info_->Get<StringValueInfo>().GetString();
  auto str = string_t(type_str);
  MemoryStream stream(data_ptr_cast(str.GetDataWriteable()), str.GetSize());
  BinaryDeserializer deserializer(stream);
  return LogicalType::Deserialize(deserializer);
}

timestamp_t TimestampValue::Get(const Value& value) {
  return GetNonNull<timestamp_t>(value);
}

interval_t IntervalValue::Get(const Value& value) {
  return GetNonNull<interval_t>(value);
}

const std::vector<Value>& StructValue::GetChildren(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling StructValue::GetChildren on a NULL value");
  }
  D_ASSERT(value.type().InternalType() == PhysicalType::STRUCT);
  D_ASSERT(value.value_info_);
  return value.value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& MapValue::GetChildren(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling MapValue::GetChildren on a NULL value");
  }
  D_ASSERT(value.type().id() == LogicalTypeId::MAP);
  D_ASSERT(value.type().InternalType() == PhysicalType::LIST);
  D_ASSERT(value.value_info_);
  return value.value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& ListValue::GetChildren(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling ListValue::GetChildren on a NULL value");
  }
  D_ASSERT(value.type().InternalType() == PhysicalType::LIST);
  D_ASSERT(value.value_info_);
  return value.value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& ArrayValue::GetChildren(const Value& value) {
  if (value.is_null) {
    throw InternalException("Calling ArrayValue::GetChildren on a NULL value");
  }
  D_ASSERT(value.type().InternalType() == PhysicalType::ARRAY);
  D_ASSERT(value.value_info_);
  return value.value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& ListOrArrayChildren(const Value& value) {
  return value.type().id() == LogicalTypeId::ARRAY
           ? ArrayValue::GetChildren(value)
           : ListValue::GetChildren(value);
}

const Value& UnionValue::GetValue(const Value& value) {
  D_ASSERT(value.type().id() == LogicalTypeId::UNION);
  auto& children = StructValue::GetChildren(value);
  auto tag = children[0].GetValueUnsafe<union_tag_t>();
  D_ASSERT(tag < children.size() - 1);
  return children[tag + 1];
}

union_tag_t UnionValue::GetTag(const Value& value) {
  D_ASSERT(value.type().id() == LogicalTypeId::UNION);
  auto& children = StructValue::GetChildren(value);
  auto tag = children[0].GetValueUnsafe<union_tag_t>();
  D_ASSERT(tag < children.size() - 1);
  return tag;
}

Value VariantValue::GetValue(const Value& variant_val) {
  D_ASSERT(variant_val.type().id() == LogicalTypeId::VARIANT &&
           !variant_val.IsNull());
  Vector tmp(variant_val, count_t(1));
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(tmp, format);
  UnifiedVariantVectorData vector_data(format);
  return VariantUtils::ConvertVariantToValue(vector_data, 0, 0);
}

std::string VariantValue::GetKey(const Value& variant_val) {
  D_ASSERT(variant_val.type().id() == LogicalTypeId::VARIANT &&
           !variant_val.IsNull());
  const Vector vector(variant_val, count_t(1));
  VariantKeyEncoder encoder;
  return std::string(encoder.Encode(vector.Values<VectorVariantType>()[0]));
}

hugeint_t IntegralValue::Get(const Value& value) {
  switch (value.type().InternalType()) {
    case PhysicalType::INT8:
      return TinyIntValue::Get(value);
    case PhysicalType::INT16:
      return SmallIntValue::Get(value);
    case PhysicalType::INT32:
      return IntegerValue::Get(value);
    case PhysicalType::INT64:
      return BigIntValue::Get(value);
    case PhysicalType::INT128:
      return HugeIntValue::Get(value);
    case PhysicalType::UINT8:
      return UTinyIntValue::Get(value);
    case PhysicalType::UINT16:
      return USmallIntValue::Get(value);
    case PhysicalType::UINT32:
      return UIntegerValue::Get(value);
    case PhysicalType::UINT64:
      return NumericCast<int64_t>(UBigIntValue::Get(value));
    case PhysicalType::UINT128:
      return static_cast<hugeint_t>(UhugeIntValue::Get(value));
    default:
      throw InternalException(
        "Invalid internal type \"%s\" for IntegralValue::Get",
        value.type().ToString());
  }
}

//===--------------------------------------------------------------------===//
// Comparison Operators
//===--------------------------------------------------------------------===//
bool Value::operator==(const Value& rhs) const {
  return ValueOperations::Equals(*this, rhs);
}

bool Value::operator<(const Value& rhs) const {
  return ValueOperations::LessThan(*this, rhs);
}

bool Value::operator>(const Value& rhs) const {
  return ValueOperations::GreaterThan(*this, rhs);
}

bool Value::operator<=(const Value& rhs) const {
  return ValueOperations::LessThanEquals(*this, rhs);
}

bool Value::operator>=(const Value& rhs) const {
  return ValueOperations::GreaterThanEquals(*this, rhs);
}

bool Value::operator==(const int64_t& rhs) const {
  return *this == Value::Numeric(type_, rhs);
}

bool Value::operator>(const int64_t& rhs) const {
  return *this > Value::Numeric(type_, rhs);
}

std::optional<Value> Value::TryCastAs(CastFunctionSet& set,
                                      GetCastFunctionInput& get_input,
                                      const LogicalType& target_type,
                                      std::string* error_message,
                                      bool strict) const {
  if (type_ == target_type) {
    return Copy();
  }
  Vector input(*this, count_t(1));
  Vector result(target_type, 1);
  // always pass an error string - VectorOperations::TryCast throws instead of
  // returning false without one
  std::string local_error;
  if (!VectorOperations::TryCast(set, get_input, input, result, 1,
                                 error_message ? error_message : &local_error,
                                 strict)) {
    return std::nullopt;
  }
  return result.GetValue(0);
}

std::optional<Value> Value::TryCastAs(ClientContext& context,
                                      const LogicalType& target_type,
                                      std::string* error_message,
                                      bool strict) const {
  GetCastFunctionInput get_input(context);
  return TryCastAs(CastFunctionSet::Get(), get_input, target_type,
                   error_message, strict);
}

std::optional<Value> Value::DefaultTryCastAs(const LogicalType& target_type,
                                             std::string* error_message,
                                             bool strict) const {
  CastFunctionSet set;
  GetCastFunctionInput get_input;
  return TryCastAs(set, get_input, target_type, error_message, strict);
}

Value Value::CastAs(CastFunctionSet& set, GetCastFunctionInput& get_input,
                    const LogicalType& target_type, bool strict) const {
  if (target_type.id() == LogicalTypeId::ANY) {
    return *this;
  }
  std::string error_message;
  auto new_value =
    TryCastAs(set, get_input, target_type, &error_message, strict);
  if (!new_value) {
    throw InvalidInputException("Failed to cast value: %s", error_message);
  }
  return std::move(*new_value);
}

Value Value::CastAs(ClientContext& context, const LogicalType& target_type,
                    bool strict) const {
  GetCastFunctionInput get_input(context);
  return CastAs(CastFunctionSet::Get(), get_input, target_type, strict);
}

Value Value::DefaultCastAs(const LogicalType& target_type, bool strict) const {
  CastFunctionSet set;
  GetCastFunctionInput get_input;
  return CastAs(set, get_input, target_type, strict);
}

Value Value::WithType(LogicalType new_type) const {
  Value result = *this;
  result.type_ = std::move(new_type);
  return result;
}

static const LogicalType& GetChildType(const LogicalType& parent_type,
                                       idx_t i) {
  switch (parent_type.InternalType()) {
    case PhysicalType::LIST:
      return ListType::GetChildType(parent_type);
    case PhysicalType::STRUCT:
      return StructType::GetChildType(parent_type, i);
    case PhysicalType::ARRAY:
      return ArrayType::GetChildType(parent_type);
    default:
      throw InternalException("Parent type is not a nested type");
  }
}

static bool SerializeTypeMatches(const LogicalType& expected_type,
                                 const LogicalType& actual_type) {
  if (expected_type.id() != actual_type.id()) {
    // type id needs to be the same
    return false;
  }
  if (expected_type.IsNested()) {
    // for nested types that is enough - we will recurse into the children and
    // check there again anyway
    return true;
  }
  // otherwise we do a deep comparison of the type (e.g. decimal flags need to
  // be consistent)
  return expected_type == actual_type;
}

void Value::SerializeChildren(Serializer& serializer,
                              std::span<const Value> children,
                              const LogicalType& parent_type) {
  serializer.WriteObject(102, "value", [&](Serializer& child_serializer) {
    child_serializer.WriteList(
      100, "children", children.size(), [&](Serializer::List& list, idx_t i) {
        auto& value_type = GetChildType(parent_type, i);
        bool serialize_type =
          value_type.InternalType() == PhysicalType::INVALID;
        if (!serialize_type &&
            !SerializeTypeMatches(value_type, children[i].type())) {
          throw InternalException(
            "Error when serializing type - serializing a child of a nested "
            "value with type "
            "%s, but expected type %s",
            children[i].type(), value_type);
        }
        list.WriteObject([&](Serializer& element_serializer) {
          children[i].SerializeInternal(element_serializer, serialize_type);
        });
      });
  });
}

void Value::SerializeInternal(Serializer& serializer,
                              bool serialize_type) const {
  if (serialize_type) {
    // only the root value needs to serialize its type
    serializer.WriteProperty(100, "type", type_);
  }
  serializer.WriteProperty(101, "is_null", is_null);
  if (IsNull()) {
    return;
  }

  if (type_.id() == LogicalTypeId::TYPE) {
    // special case for TYPE values: serialize the type as a nested object
    auto type_value = TypeValue::GetType(*this);
    serializer.WriteProperty(102, "value", type_value);
    return;
  }

  switch (type_.InternalType()) {
    case PhysicalType::BIT:
      throw InternalException("BIT type should not be serialized");
    case PhysicalType::BOOL:
      serializer.WriteProperty(102, "value", value_.boolean);
      break;
    case PhysicalType::INT8:
      serializer.WriteProperty(102, "value", value_.tinyint);
      break;
    case PhysicalType::INT16:
      serializer.WriteProperty(102, "value", value_.smallint);
      break;
    case PhysicalType::INT32:
      serializer.WriteProperty(102, "value", value_.integer);
      break;
    case PhysicalType::INT64:
      serializer.WriteProperty(102, "value", value_.bigint);
      break;
    case PhysicalType::UINT8:
      serializer.WriteProperty(102, "value", value_.utinyint);
      break;
    case PhysicalType::UINT16:
      serializer.WriteProperty(102, "value", value_.usmallint);
      break;
    case PhysicalType::UINT32:
      serializer.WriteProperty(102, "value", value_.uinteger);
      break;
    case PhysicalType::UINT64:
      serializer.WriteProperty(102, "value", value_.ubigint);
      break;
    case PhysicalType::INT128:
      serializer.WriteProperty(102, "value", value_.hugeint);
      break;
    case PhysicalType::UINT128:
      serializer.WriteProperty(102, "value", value_.uhugeint);
      break;
    case PhysicalType::FLOAT:
      serializer.WriteProperty(102, "value", value_.float_);
      break;
    case PhysicalType::DOUBLE:
      serializer.WriteProperty(102, "value", value_.double_);
      break;
    case PhysicalType::INTERVAL:
      serializer.WriteProperty(102, "value", value_.interval);
      break;
    case PhysicalType::VARCHAR: {
      if (type_.id() == LogicalTypeId::BLOB) {
        auto blob_str = Blob::ToString(StringValue::Get(*this));
        serializer.WriteProperty(102, "value", blob_str);
      } else if (type_.id() == LogicalTypeId::GEOMETRY) {
        auto text = Blob::ToString(StringValue::Get(*this));
        serializer.WriteProperty(102, "value", text);
        serializer.WriteProperty(103, "geometry_format",
                                 GeometryStorageType::WKB);
      } else {
        serializer.WriteProperty(102, "value", StringValue::Get(*this));
      }
    } break;
    case PhysicalType::LIST:
      SerializeChildren(serializer, ListValue::GetChildren(*this), type_);
      break;
    case PhysicalType::STRUCT:
      SerializeChildren(serializer, StructValue::GetChildren(*this), type_);
      break;
    case PhysicalType::ARRAY:
      SerializeChildren(serializer, ArrayValue::GetChildren(*this), type_);
      break;
    default:
      throw NotImplementedException("Unimplemented type for Serialize");
  }
}

void Value::Serialize(Serializer& serializer) const {
  // serialize the value - the top-level value always needs to serialize its
  // type
  SerializeInternal(serializer, true);
}

static std::vector<Value> DeserializeChildren(Deserializer& deserializer,
                                              const LogicalType& parent_type) {
  const auto physical_type = parent_type.InternalType();
  const bool any_count = physical_type == PhysicalType::LIST;
  const idx_t expected = any_count ? 0
                         : physical_type == PhysicalType::ARRAY
                           ? ArrayType::GetSize(parent_type)
                           : StructType::GetChildCount(parent_type);
  const auto require_count = [&](idx_t count, bool fits) {
    if (!any_count && !fits) {
      deserializer.ThrowInvalid(
        absl::StrCat("A value of type ", parent_type.ToString(), " can't have ",
                     count, " children"));
    }
  };
  std::vector<Value> children;
  deserializer.ReadObject(102, "value", [&](Deserializer& value) {
    value.ReadList(100, "children", [&](Deserializer::List& list, idx_t i) {
      require_count(i + 1, i < expected);
      const auto& type = GetChildType(parent_type, i);
      value.Set<const LogicalType&>(type);
      children.push_back(list.ReadElement<Value>());
      value.Unset<LogicalType>();
      if (type.InternalType() != PhysicalType::INVALID &&
          !SerializeTypeMatches(type, children.back().type())) {
        value.ThrowInvalid(
          absl::StrCat("A child of type ", children.back().type().ToString(),
                       " can't be in a ", parent_type.ToString()));
      }
    });
  });
  require_count(children.size(), children.size() == expected);
  return children;
}

Value Value::Deserialize(Deserializer& deserializer) {
  auto type = deserializer.ReadPropertyWithExplicitDefault<LogicalType>(
    100, "type", LogicalTypeId::INVALID);
  if (type.InternalType() == PhysicalType::INVALID) {
    deserializer.RequirePart("type", deserializer.Has<const LogicalType&>());
    type = deserializer.Get<const LogicalType&>();
  }
  auto is_null = deserializer.ReadProperty<bool>(101, "is_null");
  Value new_value = Value(type);
  if (is_null) {
    return new_value;
  }
  new_value.is_null = false;

  if (type.id() == LogicalTypeId::TYPE) {
    // special case for TYPE values: deserialize the type as a nested object
    auto type_value = deserializer.ReadProperty<LogicalType>(102, "value");
    return Value::TYPE(type_value);
  }

  switch (type.InternalType()) {
    case PhysicalType::BIT:
      throw InternalException("BIT type should not be deserialized");
    case PhysicalType::BOOL:
      new_value.value_.boolean = deserializer.ReadProperty<bool>(102, "value");
      break;
    case PhysicalType::UINT8:
      new_value.value_.utinyint =
        deserializer.ReadProperty<uint8_t>(102, "value");
      break;
    case PhysicalType::INT8:
      new_value.value_.tinyint =
        deserializer.ReadProperty<int8_t>(102, "value");
      break;
    case PhysicalType::UINT16:
      new_value.value_.usmallint =
        deserializer.ReadProperty<uint16_t>(102, "value");
      break;
    case PhysicalType::INT16:
      new_value.value_.smallint =
        deserializer.ReadProperty<int16_t>(102, "value");
      break;
    case PhysicalType::UINT32:
      new_value.value_.uinteger =
        deserializer.ReadProperty<uint32_t>(102, "value");
      break;
    case PhysicalType::INT32:
      new_value.value_.integer =
        deserializer.ReadProperty<int32_t>(102, "value");
      break;
    case PhysicalType::UINT64:
      new_value.value_.ubigint =
        deserializer.ReadProperty<uint64_t>(102, "value");
      break;
    case PhysicalType::INT64:
      new_value.value_.bigint =
        deserializer.ReadProperty<int64_t>(102, "value");
      break;
    case PhysicalType::UINT128:
      new_value.value_.uhugeint =
        deserializer.ReadProperty<uhugeint_t>(102, "value");
      break;
    case PhysicalType::INT128:
      new_value.value_.hugeint =
        deserializer.ReadProperty<hugeint_t>(102, "value");
      break;
    case PhysicalType::FLOAT:
      new_value.value_.float_ = deserializer.ReadProperty<float>(102, "value");
      break;
    case PhysicalType::DOUBLE:
      new_value.value_.double_ =
        deserializer.ReadProperty<double>(102, "value");
      break;
    case PhysicalType::INTERVAL:
      new_value.value_.interval =
        deserializer.ReadProperty<interval_t>(102, "value");
      break;
    case PhysicalType::VARCHAR: {
      if (type.id() == LogicalTypeId::BLOB) {
        auto str = deserializer.ReadProperty<std::string>(102, "value");
        new_value.value_info_ =
          std::make_shared<StringValueInfo>(Blob::ToBlob(str));
      } else if (type.id() == LogicalTypeId::GEOMETRY) {
        auto text = deserializer.ReadProperty<std::string>(102, "value");
        auto type = deserializer.ReadProperty<GeometryStorageType>(
          103, "geometry_format");
        if (type != GeometryStorageType::WKB) {
          throw InternalException(
            "Unknown geometry format in value deserialization");
        }
        new_value.value_info_ =
          std::make_shared<StringValueInfo>(Blob::ToBlob(text));
      } else {
        auto str = deserializer.ReadProperty<std::string>(102, "value");
        new_value.value_info_ =
          std::make_shared<StringValueInfo>(std::move(str));
      }
    } break;
    case PhysicalType::LIST:
    case PhysicalType::STRUCT:
    case PhysicalType::ARRAY:
      new_value.value_info_ = std::make_shared<NestedValueInfo>(
        DeserializeChildren(deserializer, type));
      break;
    default:
      throw NotImplementedException("Unimplemented type for Deserialize");
  }
  if (type.id() == LogicalTypeId::ENUM &&
      new_value.GetValue<uint32_t>() >= EnumType::GetSize(type)) {
    deserializer.ThrowInvalid(
      absl::StrCat("An enum of ", EnumType::GetSize(type),
                   " values has no value ", new_value.GetValue<uint32_t>()));
  }
  return new_value;
}

bool Value::NotDistinctFrom(const Value& lvalue, const Value& rvalue) {
  return ValueOperations::NotDistinctFrom(lvalue, rvalue);
}

bool Value::HasSameData(const Value& other) const {
  if (is_null || other.is_null) {
    return is_null == other.is_null;
  }
  const auto type = type_.InternalType();
  if (TypeIsConstantSize(type)) {
    return std::memcmp(&value_, &other.value_, GetTypeIdSize(type)) == 0;
  }
  if (type == PhysicalType::VARCHAR) {
    return StringValue::Get(*this) == StringValue::Get(other);
  }
  StackDepth::Check();
  return absl::c_equal(value_info_->Get<NestedValueInfo>().GetValues(),
                       other.value_info_->Get<NestedValueInfo>().GetValues(),
                       [](const Value& left, const Value& right) {
                         return left.HasSameData(right);
                       });
}

static std::string SanitizeValue(std::string input) {
  // some results might contain padding spaces, e.g. when rendering
  // VARCHAR(10) and the string only has 6 characters, they will be padded
  // with spaces to 10 in the rendering. We don't do that here yet as we
  // are looking at internal structures. So just ignore any extra spaces
  // on the right
  absl::StripTrailingAsciiWhitespace(&input);
  // for result checking code, replace null bytes with their escaped value (\0)
  return absl::StrReplaceAll(input, {{std::string_view("\0", 1), "\\0"}});
}

bool Value::ValuesAreEqual(CastFunctionSet& set,
                           GetCastFunctionInput& get_input,
                           const Value& result_value, const Value& value) {
  if (result_value.IsNull() != value.IsNull()) {
    return false;
  }
  if (result_value.IsNull() && value.IsNull()) {
    // NULL = NULL in checking code
    return true;
  }
  switch (value.type_.id()) {
    case LogicalTypeId::FLOAT: {
      auto other = result_value.CastAs(set, get_input, LogicalType::FLOAT);
      float ldecimal = value.value_.float_;
      float rdecimal = other.value_.float_;
      return ApproxEqual(ldecimal, rdecimal);
    }
    case LogicalTypeId::DOUBLE: {
      auto other = result_value.CastAs(set, get_input, LogicalType::DOUBLE);
      double ldecimal = value.value_.double_;
      double rdecimal = other.value_.double_;
      return ApproxEqual(ldecimal, rdecimal);
    }
    case LogicalTypeId::VARCHAR: {
      auto other = result_value.CastAs(set, get_input, LogicalType::VARCHAR);
      std::string left = SanitizeValue(StringValue::Get(other));
      std::string right = SanitizeValue(StringValue::Get(value));
      return left == right;
    }
    default:
      if (result_value.type_.id() == LogicalTypeId::FLOAT ||
          result_value.type_.id() == LogicalTypeId::DOUBLE) {
        return Value::ValuesAreEqual(set, get_input, value, result_value);
      }
      return value == result_value;
  }
}

bool Value::DefaultValuesAreEqual(const Value& result_value,
                                  const Value& value) {
  CastFunctionSet set;
  GetCastFunctionInput get_input;
  return Value::ValuesAreEqual(set, get_input, result_value, value);
}

}  // namespace duckdb
