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

#include <ostream>
#include <span>
#include <string>
#include <type_traits>
#include <vector>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/name/quoting.hpp"

namespace duckdb {

class Identifier;

enum class PhysicalType : uint8_t;
struct LogicalType;

enum class ExceptionFormatValueType : uint8_t {
  FORMAT_VALUE_TYPE_DOUBLE,
  FORMAT_VALUE_TYPE_INTEGER,
  FORMAT_VALUE_TYPE_STRING,
};

struct ExceptionFormatValue {
  ExceptionFormatValue(double dbl_val)
    : type(ExceptionFormatValueType::FORMAT_VALUE_TYPE_DOUBLE),
      dbl_val(dbl_val) {}  // NOLINT
  ExceptionFormatValue(int64_t int_val)
    : type(ExceptionFormatValueType::FORMAT_VALUE_TYPE_INTEGER),
      int_val(int_val) {}                // NOLINT
  ExceptionFormatValue(idx_t uint_val);  // NOLINT
  ExceptionFormatValue(std::string str_val)
    : type(ExceptionFormatValueType::FORMAT_VALUE_TYPE_STRING),
      str_val(std::move(str_val)) {}         // NOLINT
  ExceptionFormatValue(hugeint_t hg_val);    // NOLINT
  ExceptionFormatValue(uhugeint_t uhg_val);  // NOLINT

  ExceptionFormatValueType type;

  double dbl_val = 0;
  hugeint_t int_val = 0;
  std::string str_val;

 public:
  template<typename T>
  static ExceptionFormatValue CreateFormatValue(const T& value) {
    if constexpr (std::is_unsigned_v<T>) {
      return idx_t{value};
    } else {
      return int64_t(value);
    }
  }
  template<size_t N>
  static ExceptionFormatValue CreateFormatValue(const char (&value)[N]) {
    const char* ptr = value;
    return CreateFormatValue<const char*>(ptr);
  }
  static std::string Format(std::string_view msg,
                            std::span<const ExceptionFormatValue> values);
};

template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const PhysicalType& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const LogicalType& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const float& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const double& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const std::string& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const Identifier& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const char* const& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  char* const& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const std::string_view& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const hugeint_t& value);
template<>
ExceptionFormatValue ExceptionFormatValue::CreateFormatValue(
  const uhugeint_t& value);

}  // namespace duckdb
