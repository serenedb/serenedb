////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/types/variant_comparison.hpp"

#include <array>
#include <bit>
#include <cmath>
#include <compare>
#include <limits>
#include <magic_enum/magic_enum.hpp>

#include "fast_float/fast_float.h"
#include "iresearch/common/number_text_float.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/radix.hpp"
#include "iresearch/common/types/bignum.hpp"
#include "iresearch/common/types/uhugeint.hpp"
#include "iresearch/common/types/variant_iterator.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {
namespace {

constexpr int64_t NANOS_PER_MICRO = 1000;
constexpr int64_t NANOS_PER_MILLI = 1000000;
constexpr int64_t NANOS_PER_SEC = 1000000000;
constexpr int64_t NANOS_PER_DAY = 86400LL * NANOS_PER_SEC;

constexpr uint64_t MAX_EXACT_INTEGER = uint64_t(1)
                                       << std::numeric_limits<double>::digits;
constexpr uint64_t MAX_EXACT_DECIMAL =
  NumberText::POW10[std::numeric_limits<double>::digits10] - 1;

constexpr data_t DIGITS_FOLLOW = 0xFF;

constexpr int MIN_SCALED_EXPONENT = -6;

constexpr auto FLOAT_SCALES = [] {
  constexpr int DIGITS = std::numeric_limits<float>::digits - 1;
  std::array<double, DIGITS - MIN_SCALED_EXPONENT> scales;
  for (int exponent = MIN_SCALED_EXPONENT; exponent < DIGITS; exponent++) {
    uint64_t scale = 1;
    while (scale * 10 < uint64_t(1) << (DIGITS - exponent)) {
      scale *= 10;
    }
    scales[exponent - MIN_SCALED_EXPONENT] = static_cast<double>(scale);
  }
  return scales;
}();

struct SignificantDigits {
  SignificantDigits() = default;
  SignificantDigits(std::string_view text, int64_t last_exponent)
    : exponent(last_exponent + static_cast<int64_t>(text.size()) - 1),
      digits(text.substr(0, text.find_last_not_of('0') + 1)) {}

  int64_t exponent = 0;
  std::string_view digits;

  auto operator<=>(const SignificantDigits& other) const = default;
};

void AppendDigits(bool negative, const SignificantDigits& number,
                  std::string& key) {
  const auto digits = number.digits;
  const idx_t pairs = (digits.size() + 1) / 2;
  key.push_back(static_cast<char>(DIGITS_FOLLOW));
  const auto start = key.size();
  key.resize_and_overwrite(start + sizeof(int32_t) + pairs, [&](char* data,
                                                                size_t size) {
    auto* out = data + start;
    Radix::EncodeData<int32_t>(data_ptr_cast(out),
                               static_cast<int32_t>(number.exponent));
    out += sizeof(int32_t);
    for (idx_t i = 0; i < pairs; i++) {
      const auto high = digits[2 * i] - '0';
      const auto low = 2 * i + 1 < digits.size() ? digits[2 * i + 1] - '0' : 0;
      out[i] = static_cast<char>((high * 10 + low) * 2 + (i + 1 < pairs));
    }
    if (negative) {
      for (auto i = start; i < size; i++) {
        data[i] = static_cast<char>(~data[i]);
      }
    }
    return size;
  });
}

IRS_NO_INLINE void AppendLongNumber(double nearest,
                                    const SignificantDigits& number,
                                    std::string& key) {
  const bool negative = std::signbit(nearest);
  auto order = std::strong_ordering::less;
  if (std::isfinite(nearest)) {
    const auto shortest = fmt::zmij::to_decimal(std::abs(nearest));
    char text[NumberText::SLACK];
    const auto* end = NumberText::WriteUnsigned(shortest.sig, text);
    order = number <=> SignificantDigits({text, end}, shortest.exp);
  }
  if (negative) {
    order = 0 <=> order;
  }
  VariantAppendFixedKey(Radix::EncodeDouble(nearest) - (order < 0), key);
  if (order != 0) {
    AppendDigits(negative, number, key);
  }
}

template<typename VISIT>
IRS_NO_INLINE void VisitLongDecimal(double nearest, uint64_t significand,
                                    int exponent, VISIT& visit) {
  char text[NumberText::SLACK];
  const auto* end = NumberText::WriteUnsigned(significand, text);
  visit(nearest, SignificantDigits({text, end}, exponent));
}

template<typename VISIT>
void VisitDecimal(bool negative, uint64_t significand, int exponent,
                  VISIT& visit) {
  const auto magnitude =
    exponent == 0 ? static_cast<double>(significand)
                  : fast_float::integer_times_pow10(significand, exponent);
  const auto nearest = negative ? -magnitude : magnitude;
  if (significand <= (exponent == 0 ? MAX_EXACT_INTEGER : MAX_EXACT_DECIMAL)) {
    visit(nearest, SignificantDigits());
    return;
  }
  VisitLongDecimal(nearest, significand, exponent, visit);
}

template<typename VISIT>
IRS_NO_INLINE void VisitDecimal(bool negative, NumberText::Wide significand,
                                int exponent, VISIT& visit) {
  if (significand.upper == 0) {
    VisitDecimal(negative, significand.lower, exponent, visit);
    return;
  }
  char text[2 * NumberText::SLACK];
  auto* digits_end = NumberText::WriteUnsigned(
    uhugeint_t(significand.upper, significand.lower), text);
  *digits_end = 'e';
  const auto* end = NumberText::WriteSigned(int64_t(exponent), digits_end + 1);
  double nearest;
  fast_float::from_chars(text, end, nearest);
  visit(negative ? -nearest : nearest,
        SignificantDigits({text, digits_end}, exponent));
}

template<typename T, typename VISIT>
void VisitInteger(T value, int exponent, VISIT& visit) {
  VisitDecimal(value < 0, NumberText::Magnitude(value), exponent, visit);
}

template<typename VISIT>
IRS_NO_INLINE void VisitBignum(bignum_t value, VISIT& visit) {
  const auto text = Bignum::BignumToVarchar(value);
  double nearest;
  fast_float::from_chars(text.data(), text.data() + text.size(), nearest);
  visit(nearest, SignificantDigits(
                   std::string_view(text).substr(text.starts_with('-')), 0));
}

template<typename VISIT>
void VisitFloat(float value, VISIT& visit) {
  constexpr uint32_t FIRST =
    std::numeric_limits<float>::max_exponent - 1 + MIN_SCALED_EXPONENT;
  const auto bits = std::bit_cast<uint32_t>(std::abs(value));
  const auto exponent =
    (bits >> (std::numeric_limits<float>::digits - 1)) - FIRST;
  if (exponent < FLOAT_SCALES.size()) {
    const auto scale = FLOAT_SCALES[exponent];
    const auto nearest = std::nearbyint(value * scale) / scale;
    if (static_cast<float>(nearest) == value) {
      visit(nearest, SignificantDigits());
      return;
    }
  }
  if (!std::isfinite(value)) {
    visit(value, SignificantDigits());
    return;
  }
  const auto shortest = fmt::zmij::to_decimal(value);
  const auto magnitude =
    fast_float::integer_times_pow10(shortest.sig, shortest.exp);
  visit(shortest.negative ? -magnitude : magnitude, SignificantDigits());
}

template<typename VISIT>
void VisitNumber(VariantLogicalType type_id, const VariantNode& node,
                 VISIT&& visit) {
  switch (type_id) {
    case VariantLogicalType::INT8:
      return VisitInteger(Load<int8_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::INT16:
      return VisitInteger(Load<int16_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::INT32:
      return VisitInteger(Load<int32_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::INT64:
      return VisitInteger(Load<int64_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::INT128:
      return VisitInteger(Load<hugeint_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::UINT8:
      return VisitInteger(Load<uint8_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::UINT16:
      return VisitInteger(Load<uint16_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::UINT32:
      return VisitInteger(Load<uint32_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::UINT64:
      return VisitInteger(Load<uint64_t>(node.GetDataPointer()), 0, visit);
    case VariantLogicalType::UINT128: {
      const auto value = Load<uhugeint_t>(node.GetDataPointer());
      return VisitDecimal(false, NumberText::Wide{value.upper, value.lower}, 0,
                          visit);
    }
    case VariantLogicalType::DECIMAL: {
      const auto decimal = node.GetDecimal();
      const auto exponent = -static_cast<int>(decimal.scale);
      switch (decimal.GetPhysicalType()) {
        case PhysicalType::INT16:
          return VisitInteger(Load<int16_t>(decimal.value_ptr), exponent,
                              visit);
        case PhysicalType::INT32:
          return VisitInteger(Load<int32_t>(decimal.value_ptr), exponent,
                              visit);
        case PhysicalType::INT64:
          return VisitInteger(Load<int64_t>(decimal.value_ptr), exponent,
                              visit);
        default:
          return VisitInteger(Load<hugeint_t>(decimal.value_ptr), exponent,
                              visit);
      }
    }
    case VariantLogicalType::BIGNUM:
      return VisitBignum(bignum_t(node.GetString()), visit);
    case VariantLogicalType::FLOAT:
      return VisitFloat(Load<float>(node.GetDataPointer()), visit);
    case VariantLogicalType::DOUBLE:
      return visit(Load<double>(node.GetDataPointer()), SignificantDigits());
    default:
      throw InternalException("%s is not a number type of VARIANT",
                              magic_enum::enum_name(type_id));
  }
}

double NearestDouble(VariantLogicalType type_id, const VariantNode& node) {
  double result;
  VisitNumber(type_id, node, [&](double nearest, const SignificantDigits&) {
    result = nearest;
  });
  return result;
}

}  // namespace

VariantComparisonType GetVariantComparisonType(VariantLogicalType type) {
  switch (type) {
    case VariantLogicalType::VARIANT_NULL:
      return VariantComparisonType::NULL_VALUE;
    case VariantLogicalType::BOOL_TRUE:
    case VariantLogicalType::BOOL_FALSE:
      return VariantComparisonType::BOOLEAN;
      // all numbers fold into a single NUMBER rank (compared by numeric value)
    case VariantLogicalType::INT8:
    case VariantLogicalType::INT16:
    case VariantLogicalType::INT32:
    case VariantLogicalType::INT64:
    case VariantLogicalType::INT128:
    case VariantLogicalType::UINT8:
    case VariantLogicalType::UINT16:
    case VariantLogicalType::UINT32:
    case VariantLogicalType::UINT64:
    case VariantLogicalType::UINT128:
    case VariantLogicalType::DECIMAL:
    case VariantLogicalType::BIGNUM:
    case VariantLogicalType::FLOAT:
    case VariantLogicalType::DOUBLE:
      return VariantComparisonType::NUMBER;
    case VariantLogicalType::VARCHAR:
      return VariantComparisonType::VARCHAR;
    case VariantLogicalType::BLOB:
      return VariantComparisonType::BLOB;
    case VariantLogicalType::UUID:
      return VariantComparisonType::UUID;
      // DATE folds into the TIMESTAMP rank (a date compares as midnight of that
      // day), together with all non-tz TIMESTAMP precisions (SEC / MILIS /
      // MICROS / NANOS)
    case VariantLogicalType::DATE:
    case VariantLogicalType::TIMESTAMP_SEC:
    case VariantLogicalType::TIMESTAMP_MILIS:
    case VariantLogicalType::TIMESTAMP_MICROS:
    case VariantLogicalType::TIMESTAMP_NANOS:
      return VariantComparisonType::TIMESTAMP;
      // TIMESTAMP WITH TIME ZONE precisions fold into a single TIMESTAMP_TZ
      // rank
    case VariantLogicalType::TIMESTAMP_MICROS_TZ:
    case VariantLogicalType::TIMESTAMP_NANOS_TZ:
      return VariantComparisonType::TIMESTAMP_TZ;
      // TIME precisions fold into a single TIME rank
    case VariantLogicalType::TIME_MICROS:
    case VariantLogicalType::TIME_NANOS:
      return VariantComparisonType::TIME;
    case VariantLogicalType::TIME_MICROS_TZ:
      return VariantComparisonType::TIME_TZ;
    case VariantLogicalType::INTERVAL:
      return VariantComparisonType::INTERVAL;
    case VariantLogicalType::BITSTRING:
      return VariantComparisonType::BITSTRING;
    case VariantLogicalType::GEOMETRY:
      return VariantComparisonType::GEOMETRY;
    case VariantLogicalType::ARRAY:
      return VariantComparisonType::ARRAY;
    case VariantLogicalType::OBJECT:
      return VariantComparisonType::OBJECT;
    default:
      throw NotImplementedException("Variant type %s is not supported",
                                    magic_enum::enum_name(type));
  }
}

void VariantAppendNumberKey(VariantLogicalType type_id, const VariantNode& node,
                            std::string& key) {
  VisitNumber(type_id, node,
              [&](double nearest, const SignificantDigits& number) {
                if (number.digits.empty()) {
                  VariantAppendFixedKey(nearest, key);
                } else {
                  AppendLongNumber(nearest, number, key);
                }
              });
}

bool VariantNumbersEqual(VariantLogicalType left_type, const VariantNode& left,
                         VariantLogicalType right_type,
                         const VariantNode& right) {
  if (left_type == VariantLogicalType::FLOAT &&
      right_type == VariantLogicalType::FLOAT) {
    return Equals::Operation(Load<float>(left.GetDataPointer()),
                             Load<float>(right.GetDataPointer()));
  }
  if (!Equals::Operation(NearestDouble(left_type, left),
                         NearestDouble(right_type, right))) {
    return false;
  }
  std::string left_key;
  std::string right_key;
  VariantAppendNumberKey(left_type, left, left_key);
  VariantAppendNumberKey(right_type, right, right_key);
  return left_key == right_key;
}

hugeint_t VariantGetTimestampValue(VariantLogicalType type_id,
                                   const VariantNode& node) {
  switch (type_id) {
    case VariantLogicalType::DATE:
      return hugeint_t(node.GetData<int32_t>()) * hugeint_t(NANOS_PER_DAY);
    case VariantLogicalType::TIMESTAMP_SEC:
      return hugeint_t(node.GetData<int64_t>()) * hugeint_t(NANOS_PER_SEC);
    case VariantLogicalType::TIMESTAMP_MILIS:
      return hugeint_t(node.GetData<int64_t>()) * hugeint_t(NANOS_PER_MILLI);
    case VariantLogicalType::TIMESTAMP_MICROS:
      return hugeint_t(node.GetData<int64_t>()) * hugeint_t(NANOS_PER_MICRO);
    case VariantLogicalType::TIMESTAMP_NANOS:
      return hugeint_t(node.GetData<int64_t>());
    default:
      throw InternalException(
        "VariantGetTimestampValue called on non-TIMESTAMP type");
  }
}

hugeint_t VariantGetTimestampTZValue(VariantLogicalType type_id,
                                     const VariantNode& node) {
  switch (type_id) {
    case VariantLogicalType::TIMESTAMP_MICROS_TZ:
      return hugeint_t(node.GetData<int64_t>()) * hugeint_t(NANOS_PER_MICRO);
    case VariantLogicalType::TIMESTAMP_NANOS_TZ:
      return hugeint_t(node.GetData<int64_t>());
    default:
      throw InternalException(
        "VariantGetTimestampTZValue called on non-TIMESTAMP_TZ type");
  }
}

int64_t VariantGetTimeValue(VariantLogicalType type_id,
                            const VariantNode& node) {
  switch (type_id) {
    case VariantLogicalType::TIME_MICROS:
      return node.GetData<int64_t>() * NANOS_PER_MICRO;
    case VariantLogicalType::TIME_NANOS:
      return node.GetData<int64_t>();
    default:
      throw InternalException("VariantGetTimeValue called on non-TIME type");
  }
}

}  // namespace duckdb
