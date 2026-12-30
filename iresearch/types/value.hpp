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

#include <cmath>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class CastFunctionSet;
struct GetCastFunctionInput;
struct ExtraValueInfo;

//! The Value object holds a single arbitrary value of any type that can be
//! stored in the database.
class Value {
  friend struct StringValue;
  friend struct StructValue;
  friend struct ListValue;
  friend struct UnionValue;
  friend struct ArrayValue;
  friend struct MapValue;
  friend struct TypeValue;

 public:
  //! Create an empty NULL value of the specified type
  explicit Value(LogicalType type = LogicalType::SQLNULL);
  //! Create an INTEGER value
  Value(int32_t val);  // NOLINT: Allow implicit conversion from `int32_t`
  //! Create a BOOLEAN value
  explicit Value(bool val);
  //! Create a BIGINT value
  Value(int64_t val);  // NOLINT: Allow implicit conversion from `int64_t`
  //! Create a FLOAT value
  Value(float val);  // NOLINT: Allow implicit conversion from `float`
  //! Create a DOUBLE value
  Value(double val);  // NOLINT: Allow implicit conversion from `double`
  //! Create a VARCHAR value
  Value(
    const char* val);  // NOLINT: Allow implicit conversion from `const char *`
  Value(const Identifier&
          val);  // NOLINT: Allow implicit conversion from `Identifier`
  //! Create a NULL value
  Value(
    std::nullptr_t val);  // NOLINT: Allow implicit conversion from `nullptr_t`
  //! Create a VARCHAR value
  Value(string_t val);  // NOLINT: Allow implicit conversion from `string_t`
  //! Create a VARCHAR value
  Value(std::string val);  // NOLINT: Allow implicit conversion from `string`
  //! Create a VARCHAR value
  Value(std::string_view
          val);  // NOLINT: Allow implicit conversion from `std::string_view`
  //! Copy constructor
  Value(const Value& other);
  //! Move constructor
  Value(Value&& other) noexcept;
  //! Destructor
  ~Value();

  // copy assignment
  Value& operator=(const Value& other);
  // move assignment
  Value& operator=(Value&& other) noexcept;

  inline const LogicalType& type() const {  // NOLINT
    return type_;
  }
  inline bool IsNull() const { return is_null; }

  //! Create the lowest possible value of a given type (numeric only)
  static Value MinimumValue(const LogicalType& type);
  //! Create the highest possible value of a given type (numeric only)
  static Value MaximumValue(const LogicalType& type);
  //! Create the negative infinite value of a given type (numeric only)
  static Value NegativeInfinity(const LogicalType& type);
  //! Create the positive infinite value of a given type (numeric only)
  static Value Infinity(const LogicalType& type);
  //! Create a Numeric value of the specified type with the specified value
  static Value Numeric(const LogicalType& type, int64_t value);
  static Value Numeric(const LogicalType& type, hugeint_t value);
  static Value Numeric(const LogicalType& type, uhugeint_t value);

  //! Create a boolean Value from a specified value
  static Value BOOLEAN(bool value);
  //! Create a tinyint Value from a specified value
  static Value TINYINT(int8_t value);
  //! Create a smallint Value from a specified value
  static Value SMALLINT(int16_t value);
  //! Create an integer Value from a specified value
  static Value INTEGER(int32_t value);
  //! Create a bigint Value from a specified value
  static Value BIGINT(int64_t value);
  //! Create an unsigned tinyint Value from a specified value
  static Value UTINYINT(uint8_t value);
  //! Create an unsigned smallint Value from a specified value
  static Value USMALLINT(uint16_t value);
  //! Create an unsigned integer Value from a specified value
  static Value UINTEGER(uint32_t value);
  //! Create an unsigned bigint Value from a specified value
  static Value UBIGINT(uint64_t value);
  //! Create a hugeint Value from a specified value
  static Value HUGEINT(hugeint_t value);
  //! Create a uhugeint Value from a specified value
  static Value UHUGEINT(uhugeint_t value);
  //! Create a uuid Value from a specified value
  static Value UUID(const std::string& value);
  //! Create a uuid Value from a specified value
  static Value UUID(hugeint_t value);
  //! Create a pointer Value from a specified value
  static Value POINTER(uintptr_t value);
  //! Create a date Value from a specified date
  static Value DATE(date_t date);
  //! Create a time Value from a specified time
  static Value TIME(dtime_t time);
  static Value TIME_NS(dtime_ns_t time);
  static Value TIMETZ(dtime_tz_t time);
  //! Create a timestamp Value from a specified date/time combination.
  static Value TIMESTAMP(date_t date, dtime_t time);
  //! Create a timestamp Value from a specified value.
  static Value TIMESTAMP(timestamp_t timestamp);
  //! Create a timestamp_s Value from a specified value.
  static Value TIMESTAMPSEC(timestamp_sec_t timestamp);
  //! Create a timestamp_ms Value from a specified value.
  static Value TIMESTAMPMS(timestamp_ms_t timestamp);
  //! Create a timestamp_ns Value from a specified value.
  static Value TIMESTAMPNS(timestamp_ns_t timestamp);
  //! Create a timestamp_tz Value from a specified value.
  static Value TIMESTAMPTZ(timestamp_tz_t timestamp);
  //! Create a timestamp_tz_ns Value from a specified value.
  static Value TIMESTAMPTZNS(timestamp_tz_ns_t timestamp);
  static Value INTERVAL(int32_t months, int32_t days, int64_t micros);
  static Value INTERVAL(interval_t interval);

  // Create a enum Value from a specified uint value
  static Value ENUM(uint64_t value, const LogicalType& original_type);

  // Decimal values
  static Value DECIMAL(int16_t value, uint8_t width, uint8_t scale);
  static Value DECIMAL(int32_t value, uint8_t width, uint8_t scale);
  static Value DECIMAL(int64_t value, uint8_t width, uint8_t scale);
  static Value DECIMAL(hugeint_t value, uint8_t width, uint8_t scale);
  //! Create a float Value from a specified value
  static Value FLOAT(float value);
  //! Create a double Value from a specified value
  static Value DOUBLE(double value);
  //! Create a struct value with given list of entries
  static Value STRUCT(child_list_t<Value> values);
  static Value STRUCT(const LogicalType& type,
                      std::vector<Value> struct_values);
  //! Create an unnamed TUPLE value of the given child values
  static Value TUPLE(std::vector<Value> values);
  static Value AGGREGATE_STATE(const LogicalType& type,
                               std::vector<Value> underlying_struct_values);
  //! Create a variant value with given list of internal variant data
  //! (keys/children/values/data)
  static Value VARIANT(std::vector<Value> children);
  //! Create a list value with the given entries
  static Value LIST(const LogicalType& child_type, std::vector<Value> values);
  //! Create a list value with the given entries
  //! The type of the first value determines the list type. The list cannot be
  //! empty.
  static Value LIST(std::vector<Value> values);
  // Create an array value with the given entries
  static Value ARRAY(const LogicalType& type, std::vector<Value> values);
  //! Create a map value with the given entries
  static Value MAP(const LogicalType& child_type, std::vector<Value> values);
  //! Create a map value with the given entries
  static Value MAP(const LogicalType& key_type, const LogicalType& value_type,
                   std::vector<Value> keys, std::vector<Value> values);
  //! Create a map value from a set of key-value pairs
  static Value MAP(const InsertionOrderPreservingMap<std::string>& kv_pairs);

  //! Create a union value from a selected value and a tag from a set of
  //! alternatives.
  static Value UNION(child_list_t<LogicalType> members, uint8_t tag,
                     Value value);

  //! Create a blob Value from a data pointer and a length: no bytes are
  //! interpreted
  static Value BLOB(const_data_ptr_t data, idx_t len);
  //! Create a blob Value that takes over the bytes of `data`: no bytes are
  //! interpreted
  static Value BLOB_RAW(std::string data);  // NOLINT
  static Value BLOB_RAW(std::string_view data) {
    return Value::BLOB(
      const_data_ptr_cast(
        data.data()),  // NOLINT(bugprone-suspicious-stringview-data-usage):
                       // length is passed
      data.size());
  }
  //! Creates a blob by casting a specified string to a blob (i.e. interpreting
  //! \x characters)
  static Value BLOB(const std::string& data);
  //! Creates a bitstring by casting a specified string to a bitstring
  static Value BIT(const_data_ptr_t data, idx_t len);
  static Value BIT(const std::string& data);
  static Value BIGNUM(const_data_ptr_t data, idx_t len);
  static Value BIGNUM(std::string data);

  static Value GEOMETRY(const_data_ptr_t data, idx_t len);
  static Value GEOMETRY(const_data_ptr_t data, idx_t len,
                        const CoordinateReferenceSystem& crs);

  static Value TYPE(const LogicalType& type);
  static Value TYPE(const string_t& serialized_type);

  //! Creates an aggregate state

  template<typename T>
  T GetValue() const;
  template<typename T>
  static Value CreateValue(T value) {
    static_assert(false, "No specialization exists for this type");
    return Value(nullptr);
  }
  // Returns the internal value. Unlike GetValue(), this method does not perform
  // casting, and assumes T matches the type of the value. Only use this if you
  // know what you are doing.
  template<typename T>
  T GetValueUnsafe() const;

  //! Return a copy of this value
  Value Copy() const { return Value(*this); }

  template<typename H>
  friend H AbslHashValue(H state, const Value& value) {
    value.HashTo(absl::HashState::Create(&state));
    return state;
  }
  void HashTo(absl::HashState state) const;
  //! Convert this value to a string
  std::string ToString() const;
  //! Convert this value to a SQL-parseable string
  std::string ToSQLString() const;
  //! Render a nested value as SQL via child_to_sql
  static std::string NestedToSQLString(
    const Value& value,
    const std::function<std::string(const Value&)>& child_to_sql);

  uintptr_t GetPointer() const;

  //! Cast this value to another type, throws exception if its not possible
  Value CastAs(CastFunctionSet& set, GetCastFunctionInput& get_input,
               const LogicalType& target_type, bool strict = false) const;
  Value CastAs(ClientContext& context, const LogicalType& target_type,
               bool strict = false) const;
  Value DefaultCastAs(const LogicalType& target_type,
                      bool strict = false) const;
  //! Tries to cast this value to another type - returns the result, or nullopt
  //! if the cast is not possible. Never throws on a failed cast; pass
  //! "error_message" to obtain the reason for the failure
  std::optional<Value> TryCastAs(CastFunctionSet& set,
                                 GetCastFunctionInput& get_input,
                                 const LogicalType& target_type,
                                 std::string* error_message = nullptr,
                                 bool strict = false) const;
  std::optional<Value> TryCastAs(ClientContext& context,
                                 const LogicalType& target_type,
                                 std::string* error_message = nullptr,
                                 bool strict = false) const;
  std::optional<Value> DefaultTryCastAs(const LogicalType& target_type,
                                        std::string* error_message = nullptr,
                                        bool strict = false) const;

  //! Returns a copy of this value with its type replaced - the underlying value
  //! is reinterpreted, not cast
  Value WithType(LogicalType new_type) const;

  //! Serializes a Value to a stand-alone binary blob
  void Serialize(Serializer& serializer) const;
  //! Deserializes a Value from a blob
  static Value Deserialize(Deserializer& deserializer);

  //===--------------------------------------------------------------------===//
  // Comparison Operators
  //===--------------------------------------------------------------------===//
  bool operator==(const Value& rhs) const;
  bool operator<(const Value& rhs) const;
  bool operator>(const Value& rhs) const;
  bool operator<=(const Value& rhs) const;
  bool operator>=(const Value& rhs) const;

  bool operator==(const int64_t& rhs) const;
  bool operator>(const int64_t& rhs) const;

  template<typename T>
  static bool IsNan(T value) {
    throw InternalException("Unimplemented template type for Value::IsNan");
  }
  template<typename T>
  static bool IsFinite(T value) {
    return true;
  }
  static bool StringIsValid(const char* str, idx_t length);
  static bool StringIsValid(std::string_view str) {
    return StringIsValid(str.data(), str.size());
  }

  //! Returns true if the values are (approximately) equivalent. Note this is
  //! NOT the SQL equivalence. For this function, NULL values are equivalent and
  //! floating point values that are close are equivalent.
  static bool ValuesAreEqual(CastFunctionSet& set,
                             GetCastFunctionInput& get_input,
                             const Value& result_value, const Value& value);
  static bool DefaultValuesAreEqual(const Value& result_value,
                                    const Value& value);
  //! Returns true if the values are not distinct from each other, following SQL
  //! semantics for NOT DISTINCT FROM.
  static bool NotDistinctFrom(const Value& lvalue, const Value& rvalue);
  bool HasSameData(const Value& other) const;
  bool IsSame(const Value& other) const {
    return type_.IsSame(other.type_) && HasSameData(other);
  }

  friend std::ostream& operator<<(std::ostream& out, const Value& val) {
    out << val.ToString();
    return out;
  }

 private:
  void SerializeInternal(Serializer& serializer, bool serialize_type) const;
  static void SerializeChildren(Serializer& serializer,
                                std::span<const Value> children,
                                const LogicalType& parent_type);

 private:
  //! The logical of the value
  LogicalType type_;  // NOLINT

  //! Whether or not the value is NULL
  bool is_null;

  //! The value of the object, if it is of a constant size Type
  union Val {
    bool boolean;
    int8_t tinyint;
    int16_t smallint;
    int32_t integer;
    int64_t bigint;
    uint8_t utinyint;
    uint16_t usmallint;
    uint32_t uinteger;
    uint64_t ubigint;
    hugeint_t hugeint;
    uhugeint_t uhugeint;
    float float_;    // NOLINT
    double double_;  // NOLINT
    uintptr_t pointer;
    uint64_t hash;
    date_t date;
    dtime_t time;
    dtime_ns_t time_ns;
    dtime_tz_t timetz;
    timestamp_t timestamp;
    timestamp_sec_t timestamp_s;
    timestamp_ms_t timestamp_ms;
    timestamp_ns_t timestamp_ns;
    timestamp_tz_t timestamp_tz;
    timestamp_tz_ns_t timestamp_tz_ns;
    interval_t interval;
  } value_;  // NOLINT

  std::shared_ptr<ExtraValueInfo> value_info_;  // NOLINT

 private:
  template<typename T>
  T GetValueInternal() const;

  absl::HashState HashDataTo(absl::HashState state) const;
};

//===--------------------------------------------------------------------===//
// Type-specific getters
//===--------------------------------------------------------------------===//
// Note that these are equivalent to calling GetValueUnsafe<X>, meaning no cast
// will be performed instead, an assertion will be triggered if the value is not
// of the correct type
struct BooleanValue {
  static bool Get(const Value& value);
};

struct TinyIntValue {
  static int8_t Get(const Value& value);
};

struct SmallIntValue {
  static int16_t Get(const Value& value);
};

struct IntegerValue {
  static int32_t Get(const Value& value);
};

struct BigIntValue {
  static int64_t Get(const Value& value);
};

struct HugeIntValue {
  static hugeint_t Get(const Value& value);
};

struct UTinyIntValue {
  static uint8_t Get(const Value& value);
};

struct USmallIntValue {
  static uint16_t Get(const Value& value);
};

struct UIntegerValue {
  static uint32_t Get(const Value& value);
};

struct UBigIntValue {
  static uint64_t Get(const Value& value);
};

struct UhugeIntValue {
  static uhugeint_t Get(const Value& value);
};

struct FloatValue {
  static float Get(const Value& value);
};

struct DoubleValue {
  static double Get(const Value& value);
};

struct StringValue {
  static const std::string& Get(const Value& value);
};

struct DateValue {};

struct TimeValue {};

struct TimestampValue {
  static timestamp_t Get(const Value& value);
};

struct TimestampSValue {};

struct TimestampMSValue {};

struct TimestampNSValue {};

struct TimestampTZValue {};

struct TimestampTZNSValue {};

struct IntervalValue {
  static interval_t Get(const Value& value);
};

struct StructValue {
  static const std::vector<Value>& GetChildren(const Value& value);
};

struct MapValue {
  static const std::vector<Value>& GetChildren(const Value& value);
};

struct ListValue {
  static const std::vector<Value>& GetChildren(const Value& value);
};

struct ArrayValue {
  static const std::vector<Value>& GetChildren(const Value& value);
};

const std::vector<Value>& ListOrArrayChildren(const Value& value);

struct UnionValue {
  static const Value& GetValue(const Value& value);
  static uint8_t GetTag(const Value& value);
};

struct TypeValue {
  static LogicalType GetType(const Value& value);
};

struct VariantValue {
  //! Convert a (non-null) VARIANT-typed Value back to a plain Value
  static Value GetValue(const Value& variant_val);
  //! What decides whether two (non-null) VARIANT-typed Values are equal and
  //! which one comes first (see VariantKeyEncoder)
  static std::string GetKey(const Value& variant_val);
};

//! Return the internal integral value for any type that is stored as an
//! integral value internally This can be used on values of type integer,
//! uinteger, but also date, timestamp, decimal, etc
struct IntegralValue {
  static hugeint_t Get(const Value& value);
};

template<>
Value Value::CreateValue(bool value);
template<>
Value Value::CreateValue(uint8_t value);
template<>
Value Value::CreateValue(uint16_t value);
template<>
Value Value::CreateValue(uint32_t value);
template<>
Value Value::CreateValue(uint64_t value);
template<>
Value Value::CreateValue(int8_t value);
template<>
Value Value::CreateValue(int16_t value);
template<>
Value Value::CreateValue(int32_t value);
template<>
Value Value::CreateValue(int64_t value);
template<>
Value Value::CreateValue(hugeint_t value);
template<>
Value Value::CreateValue(uhugeint_t value);
template<>
Value Value::CreateValue(date_t value);
template<>
Value Value::CreateValue(dtime_t value);
template<>
Value Value::CreateValue(dtime_ns_t value);
template<>
Value Value::CreateValue(dtime_tz_t value);
template<>
Value Value::CreateValue(timestamp_t value);
template<>
Value Value::CreateValue(timestamp_sec_t value);
template<>
Value Value::CreateValue(timestamp_ms_t value);
template<>
Value Value::CreateValue(timestamp_ns_t value);
template<>
Value Value::CreateValue(timestamp_tz_t value);
template<>
Value Value::CreateValue(timestamp_tz_ns_t value);
template<>
Value Value::CreateValue(const char* value);
template<>
Value Value::CreateValue(string_t value);
template<>
Value Value::CreateValue(float value);
template<>
Value Value::CreateValue(double value);
template<>
Value Value::CreateValue(interval_t value);
template<>
Value Value::CreateValue(Value value);

template<>
bool Value::GetValue() const;
template<>
int8_t Value::GetValue() const;
template<>
int16_t Value::GetValue() const;
template<>
int32_t Value::GetValue() const;
template<>
int64_t Value::GetValue() const;
template<>
uint8_t Value::GetValue() const;
template<>
uint16_t Value::GetValue() const;
template<>
uint32_t Value::GetValue() const;
template<>
uint64_t Value::GetValue() const;
template<>
hugeint_t Value::GetValue() const;
template<>
uhugeint_t Value::GetValue() const;
template<>
std::string Value::GetValue() const;
template<>
float Value::GetValue() const;
template<>
double Value::GetValue() const;
template<>
date_t Value::GetValue() const;
template<>
dtime_t Value::GetValue() const;
template<>
dtime_ns_t Value::GetValue() const;
template<>
dtime_tz_t Value::GetValue() const;
template<>
timestamp_t Value::GetValue() const;
template<>
timestamp_ms_t Value::GetValue() const;
template<>
timestamp_ns_t Value::GetValue() const;
template<>
timestamp_tz_t Value::GetValue() const;
template<>
timestamp_tz_ns_t Value::GetValue() const;
template<>
interval_t Value::GetValue() const;
// Not a logical type like the specializations above, but a semantic wrapper
// around the string value. It mirrors the implicit Value(const Identifier &)
// constructor, so identifiers can round-trip through a Value.
template<>
Identifier Value::GetValue() const;

template<>
bool Value::GetValueUnsafe() const;
template<>
int8_t Value::GetValueUnsafe() const;
template<>
int16_t Value::GetValueUnsafe() const;
template<>
int32_t Value::GetValueUnsafe() const;
template<>
int64_t Value::GetValueUnsafe() const;
template<>
hugeint_t Value::GetValueUnsafe() const;
template<>
uhugeint_t Value::GetValueUnsafe() const;
template<>
uint8_t Value::GetValueUnsafe() const;
template<>
uint16_t Value::GetValueUnsafe() const;
template<>
uint32_t Value::GetValueUnsafe() const;
template<>
uint64_t Value::GetValueUnsafe() const;
template<>
std::string Value::GetValueUnsafe() const;
template<>
string_t Value::GetValueUnsafe() const;
template<>
float Value::GetValueUnsafe() const;
template<>
double Value::GetValueUnsafe() const;
template<>
date_t Value::GetValueUnsafe() const;
template<>
timestamp_t Value::GetValueUnsafe() const;
template<>
timestamp_sec_t Value::GetValueUnsafe() const;
template<>
timestamp_ms_t Value::GetValueUnsafe() const;
template<>
timestamp_ns_t Value::GetValueUnsafe() const;
template<>
timestamp_tz_t Value::GetValueUnsafe() const;
template<>
timestamp_tz_ns_t Value::GetValueUnsafe() const;
template<>
interval_t Value::GetValueUnsafe() const;

template<>
inline bool Value::IsNan(float input) {
  return std::isnan(input);
}
template<>
inline bool Value::IsNan(double input) {
  return std::isnan(input);
}

template<>
inline bool Value::IsFinite(float input) {
  return std::isfinite(input);
}
template<>
inline bool Value::IsFinite(double input) {
  return std::isfinite(input);
}
template<>
bool Value::IsFinite(date_t input);
template<>
bool Value::IsFinite(timestamp_t input);
template<>
bool Value::IsFinite(timestamp_sec_t input);
template<>
bool Value::IsFinite(timestamp_ms_t input);
template<>
bool Value::IsFinite(timestamp_ns_t input);
template<>
bool Value::IsFinite(timestamp_tz_t input);
template<>
bool Value::IsFinite(timestamp_tz_ns_t input);

}  // namespace duckdb
