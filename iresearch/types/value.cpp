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
#include <absl/functional/function_ref.h>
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
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/temporal_cast.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value_map.hpp"
#include "iresearch/types/value_operations.hpp"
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

  template<typename T>
  T& Get() {
    if (type != T::TYPE) {
      throw InternalException("ExtraValueInfo type mismatch");
    }
    return (T&)*this;
  }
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
  std::vector<Value> values;
};
//===--------------------------------------------------------------------===//
// Value
//===--------------------------------------------------------------------===//
Value::Value(LogicalType type) : type_(std::move(type)), is_null(true) {}

Value::Value(int32_t val) : Value(LogicalType::INTEGER, val) {}

Value::Value(bool val) : Value(LogicalType::BOOLEAN, val) {}

Value::Value(int64_t val) : Value(LogicalType::BIGINT, val) {}

Value::Value(float val) : Value(LogicalType::FLOAT, val) {}

Value::Value(double val) : Value(LogicalType::DOUBLE, val) {}

Value::Value(const Identifier& val) : Value(val.GetIdentifierName()) {}

Value::Value(const char* val) : Value(absl::NullSafeStringView(val)) {}

Value::Value(std::nullptr_t val) : Value(LogicalType::VARCHAR) {}

Value::Value(string_t val) : Value(val.AsView()) {}

template<typename TEXT>
static std::shared_ptr<StringValueInfo> ValidText(TEXT&& text) {
  if (!Value::StringIsValid(text)) {
    throw ErrorManager::InvalidUnicodeError(text, "value construction");
  }
  return std::make_shared<StringValueInfo>(
    std::string(std::forward<TEXT>(text)));
}

Value::Value(std::string val)
  : Value(LogicalType::VARCHAR, ValidText(std::move(val))) {}

Value::Value(std::string_view val)
  : Value(LogicalType::VARCHAR, ValidText(val)) {}

Value::~Value() = default;

Value::Value(const Value& other) = default;

Value::Value(Value&& other) noexcept = default;

Value& Value::operator=(const Value& other) = default;

Value& Value::operator=(Value&& other) noexcept = default;

template<bool MAX, typename T>
static T Bound() {
  if constexpr (std::is_same_v<T, bool>) {
    return MAX;
  } else if constexpr (std::is_same_v<T, date_t>) {
    return MAX ? Date::FromDate(Date::DATE_MAX_YEAR, Date::DATE_MAX_MONTH,
                                Date::DATE_MAX_DAY)
               : Date::FromDate(Date::DATE_MIN_YEAR, Date::DATE_MIN_MONTH,
                                Date::DATE_MIN_DAY);
  } else if constexpr (std::is_same_v<T, dtime_tz_t>) {
    // "00:00:00+1559" and "24:00:00-1559" from the PG docs, but actually
    // 00:00:00+15:59:59 and 24:00:00-15:59:59
    return MAX ? dtime_tz_t(Bound<MAX, dtime_t>(), dtime_tz_t::MIN_OFFSET)
               : dtime_tz_t(Bound<MAX, dtime_t>(), dtime_tz_t::MAX_OFFSET);
  } else if constexpr (TemporalCast::IS_TIME<T>) {
    // 24:00:00 according to PG
    return T(MAX ? Interval::SECS_PER_DAY * T::PRECISION : 0);
  } else if constexpr (!TemporalCast::IS_TIMESTAMP<T>) {
    return MAX ? NumericLimits<T>::Maximum() : NumericLimits<T>::Minimum();
  } else if constexpr (T::PRECISION < timestamp_t::PRECISION) {
    return T(Bound<MAX, timestamp_t>().value /
             (timestamp_t::PRECISION / T::PRECISION));
  } else {
    return T(MAX ? T::infinity().value - 1 : T::ninfinity().value + 1);
  }
}

template<bool MAX>
static Value BoundValue(const LogicalType& type) {
  return irs::ResolveOr<LogicalFixedWidthTypes>(
    type.id(), []<typename T> { return Value::CreateValue(Bound<MAX, T>()); },
    [&] {
      switch (type.id()) {
        case LogicalTypeId::SQLNULL:
          return Value::INTEGER(Bound<MAX, int32_t>());
        case LogicalTypeId::UUID:
          return Value::UUID(Bound<MAX, hugeint_t>());
        case LogicalTypeId::DECIMAL: {
          auto width = DecimalType::GetWidth(type);
          auto scale = DecimalType::GetScale(type);
          return irs::Resolve<DecimalTypes>(
            type.InternalType(), [&]<typename T> {
              const auto limit = T(kPowersOfTen<T>[width] - 1);
              return Value::DECIMAL(MAX ? limit : T(-limit), width, scale);
            });
        }
        case LogicalTypeId::ENUM: {
          const auto size = MAX ? EnumType::GetSize(type) : 0;
          return Value::ENUM(size - (size ? 1 : 0), type);
        }
        case LogicalTypeId::BIGNUM: {
          static constexpr std::string_view LOWEST =
            "-1797693134862315708145274237317043567980705675258449965989174"
            "76803157260780028538760589558632766878171540458953514382464234"
            "32132688946418276846754670353751698604991057655128207624549009"
            "03893289440758685084551339423045832369032229481658085593321233"
            "48274797826204144723168738177180919299881250404026184124858368";
          return Value::BIGNUM(
            Bignum::VarcharToBignum(LOWEST.substr(MAX ? 1 : 0)));
        }
        default:
          throw InvalidTypeException(
            type, MAX ? "MaximumValue requires numeric type"
                      : "MinimumValue requires numeric type");
      }
    });
}

Value Value::MinimumValue(const LogicalType& type) {
  return BoundValue<false>(type);
}

Value Value::MaximumValue(const LogicalType& type) {
  return BoundValue<true>(type);
}

template<bool NEGATIVE>
static Value InfinityValue(const LogicalType& type) {
  const auto unsupported = [&]() -> Value {
    throw InvalidTypeException(
      type, NEGATIVE ? "NegativeInfinity requires numeric type"
                     : "Infinity requires numeric type");
  };
  return irs::ResolveOr<LogicalFixedWidthTypes>(
    type.id(),
    [&]<typename T> {
      if constexpr (std::is_floating_point_v<T>) {
        constexpr auto infinity = std::numeric_limits<T>::infinity();
        return Value::CreateValue(NEGATIVE ? -infinity : infinity);
      } else if constexpr (requires { T::infinity(); }) {
        return Value::CreateValue(NEGATIVE ? T::ninfinity() : T::infinity());
      } else {
        return unsupported();
      }
    },
    unsupported);
}

Value Value::Infinity(const LogicalType& type) {
  return InfinityValue<false>(type);
}

Value Value::NegativeInfinity(const LogicalType& type) {
  return InfinityValue<true>(type);
}

Value Value::BOOLEAN(bool value) { return Value(LogicalType::BOOLEAN, value); }

Value Value::TINYINT(int8_t value) {
  return Value(LogicalType::TINYINT, value);
}

Value Value::SMALLINT(int16_t value) {
  return Value(LogicalType::SMALLINT, value);
}

Value Value::INTEGER(int32_t value) {
  return Value(LogicalType::INTEGER, value);
}

Value Value::BIGINT(int64_t value) { return Value(LogicalType::BIGINT, value); }

Value Value::HUGEINT(hugeint_t value) {
  return Value(LogicalType::HUGEINT, value);
}

Value Value::UHUGEINT(uhugeint_t value) {
  return Value(LogicalType::UHUGEINT, value);
}

Value Value::UUID(hugeint_t value) { return Value(LogicalType::UUID, value); }

Value Value::UTINYINT(uint8_t value) {
  return Value(LogicalType::UTINYINT, value);
}

Value Value::USMALLINT(uint16_t value) {
  return Value(LogicalType::USMALLINT, value);
}

Value Value::UINTEGER(uint32_t value) {
  return Value(LogicalType::UINTEGER, value);
}

Value Value::UBIGINT(uint64_t value) {
  return Value(LogicalType::UBIGINT, value);
}

Value Value::FLOAT(float value) { return Value(LogicalType::FLOAT, value); }

Value Value::DOUBLE(double value) { return Value(LogicalType::DOUBLE, value); }

Value Value::POINTER(uintptr_t value) {
  return Value(LogicalType::POINTER, value);
}

Value Value::DATE(date_t value) { return Value(LogicalType::DATE, value); }

Value Value::TIME(dtime_t value) { return Value(LogicalType::TIME, value); }

Value Value::TIME_NS(dtime_ns_t value) {
  return Value(LogicalType::TIME_NS, value);
}

Value Value::TIMETZ(dtime_tz_t value) {
  return Value(LogicalType::TIME_TZ, value);
}

Value Value::TIMESTAMP(timestamp_t value) {
  return Value(LogicalType::TIMESTAMP, value);
}

Value Value::TIMESTAMPSEC(timestamp_sec_t value) {
  return Value(LogicalType::TIMESTAMP_S, value);
}

Value Value::TIMESTAMPMS(timestamp_ms_t value) {
  return Value(LogicalType::TIMESTAMP_MS, value);
}

Value Value::TIMESTAMPNS(timestamp_ns_t value) {
  return Value(LogicalType::TIMESTAMP_NS, value);
}

Value Value::TIMESTAMPTZ(timestamp_tz_t value) {
  return Value(LogicalType::TIMESTAMP_TZ, value);
}

Value Value::TIMESTAMPTZNS(timestamp_tz_ns_t value) {
  return Value(LogicalType::TIMESTAMP_TZ_NS, value);
}

Value Value::INTERVAL(interval_t value) {
  return Value(LogicalType::INTERVAL, value);
}

Value Value::INTERVAL(int32_t months, int32_t days, int64_t micros) {
  return INTERVAL({.months = months, .days = days, .micros = micros});
}

Value Value::UUID(const std::string& value) {
  return UUID(UUID::FromString(value));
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
  auto type = LogicalType::DECIMAL(width, scale);
  type.Verify();
  return irs::Resolve<DecimalTypes>(type.InternalType(), [&]<typename T> {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      return Value(std::move(type), hugeint_t(value));
    } else {
      return Value(std::move(type), NumericCast<T>(value));
    }
  });
}

Value Value::DECIMAL(hugeint_t value, uint8_t width, uint8_t scale) {
  D_ASSERT(width >= Decimal::MAX_WIDTH_INT64 &&
           width <= Decimal::MAX_WIDTH_INT128);
  return Value(LogicalType::DECIMAL(width, scale), value);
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
  if (unique_keys.find(key) != unique_keys.end()) {
    MapVector::EvalMapInvalidReason(MapInvalidReason::DUPLICATE_KEY);
  }
  unique_keys.insert(key);
}

Value Value::MAP(const LogicalType& child_type,
                 std::vector<Value> values) {  // NOLINT
  std::vector<Value> map_keys;
  std::vector<Value> map_values;
  value_set_t unique_keys;

  for (auto& val : values) {
    D_ASSERT(val.type().InternalType() == PhysicalType::STRUCT);
    auto& children = StructValue::GetChildren(val);
    D_ASSERT(children.size() == 2);

    auto& key = children[0];
    MapKeyCheck(unique_keys, key);

    map_keys.push_back(key);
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

static std::shared_ptr<NestedValueInfo> CastChildren(
  const LogicalType& type, std::vector<Value> values) {
  for (auto& value : values) {
    if (value.type() != type) {
      value = value.DefaultCastAs(type);
    }
  }
  return std::make_shared<NestedValueInfo>(std::move(values));
}

Value Value::LIST(const LogicalType& child_type, std::vector<Value> values) {
  return Value(LogicalType::LIST(child_type),
               CastChildren(child_type, std::move(values)));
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
  auto type = LogicalType::ARRAY(child_type, values.size());
  return Value(std::move(type), CastChildren(child_type, std::move(values)));
}

static std::shared_ptr<StringValueInfo> Bytes(const_data_ptr_t data,
                                              idx_t len) {
  return std::make_shared<StringValueInfo>(
    std::string(const_char_ptr_cast(data), len));
}

Value Value::BLOB(const_data_ptr_t data, idx_t len) {
  return Value(LogicalType::BLOB, Bytes(data, len));
}

Value Value::BLOB_RAW(std::string data) {  // NOLINT
  return Value(LogicalType::BLOB,
               std::make_shared<StringValueInfo>(std::move(data)));
}

Value Value::BLOB(const std::string& data) {
  return BLOB_RAW(Blob::ToBlob(string_t(data)));
}

Value Value::BIGNUM(const_data_ptr_t data, idx_t len) {
  return Value(LogicalType::BIGNUM, Bytes(data, len));
}

Value Value::BIGNUM(std::string data) {
  return Value(LogicalType::BIGNUM,
               std::make_shared<StringValueInfo>(std::move(data)));
}

Value Value::GEOMETRY(const_data_ptr_t data, idx_t len,
                      const CoordinateReferenceSystem& crs) {
  return Value(LogicalType::GEOMETRY(crs), Bytes(data, len));
}

Value Value::GEOMETRY(const_data_ptr_t data, idx_t len) {
  return Value(LogicalType::GEOMETRY(), Bytes(data, len));
}

Value Value::TYPE(const LogicalType& type) {
  MemoryStream stream;
  BinarySerializer::Serialize(type, stream);
  return Value(LogicalType::TYPE(),
               Bytes(stream.GetData(), stream.GetPosition()));
}

Value Value::TYPE(const string_t& serialized_type) {
  return Value(LogicalType::TYPE(),
               std::make_shared<StringValueInfo>(serialized_type.GetString()));
}

Value Value::BIT(const_data_ptr_t data, idx_t len) {
  return Value(LogicalType::BIT, Bytes(data, len));
}

Value Value::BIT(std::string_view data) {
  return Value(LogicalType::BIT,
               std::make_shared<StringValueInfo>(Bit::ToBit(string_t(data))));
}

Value Value::ENUM(uint64_t value, const LogicalType& original_type) {
  D_ASSERT(original_type.id() == LogicalTypeId::ENUM);
  return irs::Resolve<EnumTypes>(original_type.InternalType(), [&]<typename T> {
    return Value(original_type, NumericCast<T>(value));
  });
}

//===--------------------------------------------------------------------===//
// GetValue
//===--------------------------------------------------------------------===//
template<typename T, typename SRC>
IRS_FORCE_INLINE static T FromStored(SRC stored) {
  if constexpr (std::is_same_v<T, int64_t> &&
                (TemporalCast::IS_TIMESTAMP<SRC> ||
                 std::is_same_v<SRC, dtime_t>)) {
    return stored.value;
  } else if constexpr (std::is_same_v<T, int32_t> &&
                       std::is_same_v<SRC, date_t>) {
    return stored.days;
  } else {
    return Cast::Operation<SRC, T>(stored);
  }
}

template<typename T>
IRS_NO_INLINE T Value::GetOtherValue() const {
  if (IsNull()) {
    throw InternalException("Calling GetValue on a value that is NULL");
  }
  switch (type_.id()) {
    case LogicalTypeId::VARCHAR:
      return Cast::Operation<string_t, T>(string_t(StringValue::Get(*this)));
    case LogicalTypeId::UUID:
      return FromStored<T>(value_.GetReferenceUnsafe<hugeint_t>());
    case LogicalTypeId::DECIMAL:
      return FromStored<T>(
        DoubleValue::Get(DefaultCastAs(LogicalType::DOUBLE)));
    case LogicalTypeId::ENUM:
      return irs::Resolve<EnumTypes>(type_.InternalType(), [&]<typename SRC> {
        return FromStored<T>(value_.GetReferenceUnsafe<SRC>());
      });
    default:
      throw NotImplementedException("Unimplemented type \"%s\" for GetValue()",
                                    type_.ToString());
  }
}

template<typename T>
T Value::GetValue() const {
  if constexpr (std::is_same_v<T, Value>) {
    return *this;
  } else if constexpr (std::is_same_v<T, std::string> ||
                       std::is_same_v<T, Identifier>) {
    return T(ToString());
  } else if constexpr (std::is_same_v<T, bool>) {
    return GetValue<int8_t>();
  } else {
    if (IsNull()) [[unlikely]] {
      return GetOtherValue<T>();
    }
    return irs::ResolveOr<LogicalFixedWidthTypes>(
      type_.id(),
      [&]<typename SRC> IRS_FORCE_INLINE {
        return FromStored<T>(value_.GetReferenceUnsafe<SRC>());
      },
      [&] { return GetOtherValue<T>(); });
  }
}

template bool Value::GetValue<bool>() const;
template int8_t Value::GetValue<int8_t>() const;
template int16_t Value::GetValue<int16_t>() const;
template int32_t Value::GetValue<int32_t>() const;
template int64_t Value::GetValue<int64_t>() const;
template hugeint_t Value::GetValue<hugeint_t>() const;
template uint8_t Value::GetValue<uint8_t>() const;
template uint16_t Value::GetValue<uint16_t>() const;
template uint32_t Value::GetValue<uint32_t>() const;
template uint64_t Value::GetValue<uint64_t>() const;
template uhugeint_t Value::GetValue<uhugeint_t>() const;
template float Value::GetValue<float>() const;
template double Value::GetValue<double>() const;
template date_t Value::GetValue<date_t>() const;
template dtime_t Value::GetValue<dtime_t>() const;
template dtime_ns_t Value::GetValue<dtime_ns_t>() const;
template dtime_tz_t Value::GetValue<dtime_tz_t>() const;
template timestamp_t Value::GetValue<timestamp_t>() const;
template timestamp_sec_t Value::GetValue<timestamp_sec_t>() const;
template timestamp_ms_t Value::GetValue<timestamp_ms_t>() const;
template timestamp_ns_t Value::GetValue<timestamp_ns_t>() const;
template timestamp_tz_t Value::GetValue<timestamp_tz_t>() const;
template timestamp_tz_ns_t Value::GetValue<timestamp_tz_ns_t>() const;
template interval_t Value::GetValue<interval_t>() const;
template std::string Value::GetValue<std::string>() const;
template Identifier Value::GetValue<Identifier>() const;
template Value Value::GetValue<Value>() const;

uintptr_t Value::GetPointer() const {
  D_ASSERT(type() == LogicalType::POINTER);
  return value_.GetReferenceUnsafe<uintptr_t>();
}

Value Value::Numeric(const LogicalType& type, int64_t value) {
  const auto unsupported = [&]() -> Value {
    throw InvalidTypeException(type, "Numeric requires numeric type");
  };
  return irs::ResolveOr<LogicalFixedWidthTypes>(
    type.id(),
    [&]<typename T> {
      if constexpr (std::is_same_v<T, dtime_tz_t> ||
                    std::is_same_v<T, interval_t>) {
        return unsupported();
      } else if constexpr (std::is_same_v<T, bool>) {
        D_ASSERT(value == 0 || value == 1);
        return CreateValue(value != 0);
      } else if constexpr (std::is_same_v<T, date_t>) {
        return CreateValue(date_t(NumericCast<int32_t>(value)));
      } else if constexpr (std::is_same_v<T, uint64_t> ||
                           std::is_same_v<T, uhugeint_t>) {
        return CreateValue(T(NumericCast<uint64_t>(value)));
      } else if constexpr (std::is_integral_v<T>) {
        return CreateValue(UnsafeNumericCast<T>(value));
      } else {
        return CreateValue(T(value));
      }
    },
    [&] {
      switch (type.id()) {
        case LogicalTypeId::DECIMAL:
          return DECIMAL(value, DecimalType::GetWidth(type),
                         DecimalType::GetScale(type));
        case LogicalTypeId::POINTER:
          return POINTER(NumericCast<uintptr_t>(value));
        case LogicalTypeId::ENUM:
          return ENUM(NumericCast<uint64_t>(value), type);
        default:
          return unsupported();
      }
    });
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
// Hash
//===--------------------------------------------------------------------===//
hash_t Value::Hash() const {
  if (IsNull()) {
    return 0;
  }
  Vector input(*this, count_t(1));
  Vector result(LogicalType::HASH, 1);
  VectorOperations::Hash(input, result);

  if (result.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return *ConstantVector::GetData<hash_t>(result);
  }
  return FlatVector::GetData<hash_t>(result)[0];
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
  absl::FunctionRef<std::string(const Value&)> child_to_sql) {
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

const std::vector<Value>& Value::Children(PhysicalType type) const {
  if (is_null) {
    throw InternalException("Calling GetChildren of type %s on a NULL value",
                            type_.ToString());
  }
  D_ASSERT(type_.InternalType() == type);
  D_ASSERT(value_info_);
  return value_info_->Get<NestedValueInfo>().GetValues();
}

const std::vector<Value>& StructValue::GetChildren(const Value& value) {
  return value.Children(PhysicalType::STRUCT);
}

const std::vector<Value>& MapValue::GetChildren(const Value& value) {
  D_ASSERT(value.type().id() == LogicalTypeId::MAP);
  return value.Children(PhysicalType::LIST);
}

const std::vector<Value>& ListValue::GetChildren(const Value& value) {
  return value.Children(PhysicalType::LIST);
}

const std::vector<Value>& ArrayValue::GetChildren(const Value& value) {
  return value.Children(PhysicalType::ARRAY);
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

hugeint_t IntegralValue::Get(const Value& value) {
  return irs::ResolveOr<IntegralTypes>(
    value.type().InternalType(),
    [&]<typename T> {
      const auto integral = FixedValue<T>::Get(value);
      if constexpr (std::is_integral_v<T>) {
        return Hugeint::Convert(integral);
      } else {
        return static_cast<hugeint_t>(integral);
      }
    },
    [&]() -> hugeint_t {
      throw InternalException(
        "Invalid internal type \"%s\" for IntegralValue::Get",
        value.type().ToString());
    });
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

  irs::ResolveOr<FixedWidthTypes>(
    type_.InternalType(),
    [&]<typename T> {
      serializer.WriteProperty(102, "value", value_.GetReferenceUnsafe<T>());
    },
    [&] {
      switch (type_.InternalType()) {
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
    });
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

  irs::ResolveOr<FixedWidthTypes>(
    type.InternalType(),
    [&]<typename T> {
      new_value.value_.GetReferenceUnsafe<T>() =
        deserializer.ReadProperty<T>(102, "value");
    },
    [&] {
      switch (type.InternalType()) {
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
    });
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
      float ldecimal = FloatValue::Get(value);
      float rdecimal = FloatValue::Get(other);
      return ApproxEqual(ldecimal, rdecimal);
    }
    case LogicalTypeId::DOUBLE: {
      auto other = result_value.CastAs(set, get_input, LogicalType::DOUBLE);
      double ldecimal = DoubleValue::Get(value);
      double rdecimal = DoubleValue::Get(other);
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
