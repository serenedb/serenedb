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

#include "iresearch/types/variant/comparison.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <bit>
#include <cmath>
#include <compare>
#include <limits>
#include <magic_enum/magic_enum.hpp>

#include "fast_float/fast_float.h"
#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/number_float.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sort/ordered_bytes.hpp"
#include "iresearch/vector/operations/sort_key_strings.hpp"

namespace duckdb {
namespace {

constexpr int64_t NANOS_PER_MICRO = 1000;
constexpr int64_t NANOS_PER_MILLI = 1000000;
constexpr int64_t NANOS_PER_SEC = 1000000000;
constexpr int64_t NANOS_PER_DAY = 86400LL * NANOS_PER_SEC;

constexpr uint64_t MAX_EXACT_INTEGER = uint64_t(1)
                                       << std::numeric_limits<double>::digits;
constexpr uint64_t MAX_EXACT_DECIMAL =
  kPowersOfTen<uint64_t>[std::numeric_limits<double>::digits10] - 1;

constexpr data_t DIGITS_FOLLOW = 0xFF;

constexpr int FLOAT_DIGITS = std::numeric_limits<float>::digits - 1;
constexpr int MAX_SHIFT = std::numeric_limits<uint64_t>::digits - 1;

using FloatDecimals = irs::simd::Vec<double, 2>;

struct FloatScale {
  FloatDecimals ratio;
  FloatDecimals up;
  FloatDecimals down;
};

constexpr auto FLOAT_SCALES = [] {
  std::array<FloatScale, 2 * MAX_SHIFT + 1> scales;
  for (int shift = 0; shift <= MAX_SHIFT; shift++) {
    const auto power =
      absl::c_upper_bound(kPowersOfTen<uint64_t>, uint64_t(1) << shift);
    const auto above = static_cast<double>(power[0]);
    const auto below = static_cast<double>(power[-1]);
    scales[MAX_SHIFT + shift] = {
      .ratio = {1 / above, 1 / below}, .up = {1, 1}, .down = {above, below}};
    scales[MAX_SHIFT - shift] = {
      .ratio = {below, above}, .up = {below, above}, .down = {1, 1}};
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

template<typename WRITE>
void Append(char first, idx_t bytes, std::string& key, WRITE&& write) {
  const auto start = key.size();
  key.resize_and_overwrite(start + 1 + bytes, [&](char* data, size_t size) {
    data[start] = first;
    write(data_ptr_cast(data + start + 1));
    return size;
  });
}

template<typename T>
void AppendFixed(VariantComparisonType rank, T value, std::string& key) {
  Append(static_cast<char>(rank), sizeof(T), key,
         [&](data_ptr_t out) { Radix::EncodeData<T>(out, value); });
}

void AppendDigits(bool negative, const SignificantDigits& number,
                  std::string& key) {
  const auto digits = number.digits;
  const idx_t pairs = (digits.size() + 1) / 2;
  const auto start = key.size();
  key.resize_and_overwrite(
    start + sizeof(DIGITS_FOLLOW) + sizeof(int32_t) + pairs,
    [&](char* data, size_t size) {
      auto* out = data_ptr_cast(data + start);
      *out++ = DIGITS_FOLLOW;
      Radix::EncodeData<int32_t>(out, static_cast<int32_t>(number.exponent));
      auto* pair = out + sizeof(int32_t);
      for (idx_t i = 0; i < pairs; i++) {
        const auto high = digits[2 * i] - '0';
        const auto low =
          2 * i + 1 < digits.size() ? digits[2 * i + 1] - '0' : 0;
        pair[i] = static_cast<data_t>((high * 10 + low) * 2 + (i + 1 < pairs));
      }
      if (negative) {
        for (const auto* end = data_ptr_cast(data + size); out != end; out++) {
          *out = static_cast<data_t>(~*out);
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
  AppendFixed(VariantComparisonType::NUMBER,
              Radix::EncodeDouble(nearest) - (order < 0), key);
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

IRS_NO_INLINE double PrintedFloatDecimal(float value) {
  if (value == 0 || !std::isfinite(value)) {
    return value;
  }
  const auto shortest = fmt::zmij::to_decimal(value);
  const auto magnitude =
    fast_float::integer_times_pow10(shortest.sig, shortest.exp);
  return shortest.negative ? -magnitude : magnitude;
}

double FloatDecimal(uint32_t bits) {
  constexpr uint32_t FIRST =
    std::numeric_limits<float>::max_exponent - 1 + FLOAT_DIGITS - MAX_SHIFT;
  const auto value = std::bit_cast<float>(bits);
  const auto exponent = ((bits << 1) >> (FLOAT_DIGITS + 1)) - FIRST;
  if (exponent >= FLOAT_SCALES.size()) {
    return PrintedFloatDecimal(value);
  }
  const auto& [ratio, up, down] = FLOAT_SCALES[exponent];
  const double exact = value;
  const FloatDecimals decimals =
    __builtin_elementwise_nearbyint(exact * ratio) * down / up;
  const FloatDecimals longer =
    __builtin_shufflevector(decimals, decimals, 1, 1);
  const double back = static_cast<float>(decimals[0]);
  return (FloatDecimals{back, back} == exact ? decimals : longer)[0];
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
      return irs::Resolve<DecimalTypes>(
        decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
          return VisitInteger(decimal.GetValue<T>(), exponent, visit);
        });
    }
    case VariantLogicalType::BIGNUM:
      return VisitBignum(bignum_t(node.GetString()), visit);
    case VariantLogicalType::FLOAT:
      return visit(FloatDecimal(Load<uint32_t>(node.GetDataPointer())),
                   SignificantDigits());
    case VariantLogicalType::DOUBLE:
      return visit(Load<double>(node.GetDataPointer()), SignificantDigits());
    default:
      SDB_UNREACHABLE();
  }
}

double NearestDouble(VariantLogicalType type_id, const VariantNode& node) {
  double result;
  VisitNumber(type_id, node, [&](double nearest, const SignificantDigits&) {
    result = nearest;
  });
  return result;
}

void AppendNumber(VariantLogicalType type_id, const VariantNode& node,
                  std::string& key) {
  VisitNumber(type_id, node,
              [&](double nearest, const SignificantDigits& number) {
                if (number.digits.empty()) {
                  AppendFixed(VariantComparisonType::NUMBER, nearest, key);
                } else {
                  AppendLongNumber(nearest, number, key);
                }
              });
}

constexpr char LIST_DELIMITER = 0;
constexpr char OBJECT_ENTRY = 1;

template<typename OPERATOR>
void AppendText(char first, const string_t& text, std::string& key) {
  Append(first, OPERATOR::GetEncodeLength(text), key,
         [&](data_ptr_t out) { OPERATOR::template Encode<false>(out, text); });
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
    case VariantLogicalType::GEOGRAPHY:
      return VariantComparisonType::GEOGRAPHY;
    case VariantLogicalType::ARRAY:
      return VariantComparisonType::ARRAY;
    case VariantLogicalType::OBJECT:
      return VariantComparisonType::OBJECT;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Variant type ", magic_enum::enum_name(type),
                              " is not supported"));
  }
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
  AppendNumber(left_type, left, left_key);
  AppendNumber(right_type, right, right_key);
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("VariantGetTimestampValue called on non-TIMESTAMP type"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("VariantGetTimestampTZValue called on non-TIMESTAMP_TZ type"));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("VariantGetTimeValue called on non-TIME type"));
  }
}

bool VariantKeyEncoder::AppendNode(const VariantNode& node) {
  const auto type_id = node.GetTypeId();
  const auto comparison_type = GetVariantComparisonType(type_id);
  // write the type rank - this guarantees values are ordered by type first
  const auto rank = static_cast<char>(comparison_type);

  switch (comparison_type) {
    case VariantComparisonType::NULL_VALUE:
      // no payload - the rank fully describes the value
      key.push_back(rank);
      break;
    case VariantComparisonType::BOOLEAN:
      AppendFixed(comparison_type, type_id == VariantLogicalType::BOOL_TRUE,
                  key);
      break;
    // all numbers fold into the NUMBER rank and compare by numeric value
    case VariantComparisonType::NUMBER:
      AppendNumber(type_id, node, key);
      break;
    case VariantComparisonType::UUID:
      AppendFixed(comparison_type, node.GetData<hugeint_t>(), key);
      break;
    // DATE and all (non-tz) TIMESTAMP precisions fold into the TIMESTAMP rank
    // and compare as the number of nanoseconds since the epoch (DATE compares
    // as midnight of that day, TIMESTAMP WITH TIME ZONE as its UTC instant).
    // int128 is used so that the conversion to nanoseconds is lossless across
    // the full range of each type. The type rank already separates the tz /
    // non-tz groups.
    case VariantComparisonType::TIMESTAMP:
      AppendFixed(comparison_type, VariantGetTimestampValue(type_id, node),
                  key);
      break;
    case VariantComparisonType::TIMESTAMP_TZ:
      AppendFixed(comparison_type, VariantGetTimestampTZValue(type_id, node),
                  key);
      break;
    // TIME precisions fold into the TIME rank and compare as nanoseconds since
    // midnight (fits in int64)
    case VariantComparisonType::TIME:
      AppendFixed(comparison_type, VariantGetTimeValue(type_id, node), key);
      break;
    case VariantComparisonType::TIME_TZ:
      // TIME WITH TIME ZONE requires a dedicated byte-comparable transform
      AppendFixed(comparison_type, node.GetData<dtime_tz_t>().sort_key(), key);
      break;
    case VariantComparisonType::INTERVAL:
      // normalize the interval so that equal intervals encode identically
      AppendFixed(comparison_type, node.GetData<interval_t>().Normalize(), key);
      break;
    case VariantComparisonType::VARCHAR:
      AppendText<SortKeyVarcharOperator>(rank, node.GetString(), key);
      break;
    case VariantComparisonType::BLOB:
    case VariantComparisonType::GEOMETRY:
    case VariantComparisonType::GEOGRAPHY:
      AppendText<SortKeyBlobOperator>(rank, node.GetString(), key);
      break;
    case VariantComparisonType::BITSTRING: {
      // BIT is ordered by its logical bit sequence, not by its raw bytes -
      // expand each bit to a sort key byte (matching the
      // bitstring_byte_comparable collation), terminated so a shorter bitstring
      // (a prefix) sorts before a longer one
      auto bitstring = node.GetString();
      auto bit_length = Bit::BitLength(bitstring);
      Append(rank, bit_length + 1, key, [&](data_ptr_t out) {
        for (idx_t bit_idx = 0; bit_idx < bit_length; bit_idx++) {
          out[bit_idx] = Bit::SortKeyByte(bitstring, bit_idx);
        }
        out[bit_length] = SortKeyWord::STRING_DELIMITER;
      });
      break;
    }
    case VariantComparisonType::ARRAY:
      key.push_back(rank);
      open.emplace_back(std::in_place_type<VariantArrayIterator>, node);
      return true;
    case VariantComparisonType::OBJECT: {
      // process the children in string-sorted key order so that objects that
      // only differ in key order compare equal
      key.push_back(rank);
      const auto depth = open.size();
      auto& object =
        open.emplace_back(std::in_place_type<VariantObjectIterator>, node);
      object.keys = key_sorter.Sort(
        std::get<VariantObjectIterator>(object.children), depth);
      return true;
    }
  }
  return false;
}

bool VariantKeyEncoder::AppendChildren() {
  auto& [children, keys, next] = open.back();
  if (const auto* elements = std::get_if<VariantArrayIterator>(&children)) {
    while (next != elements->size()) {
      if (AppendNode((*elements)[next++])) {
        return false;
      }
    }
    return true;
  }
  const auto& object = std::get<VariantObjectIterator>(children);
  while (next != keys.size()) {
    const auto& [name, position] = keys[next++];
    AppendText<SortKeyVarcharOperator>(OBJECT_ENTRY, name, key);
    if (AppendNode(object.Value(position))) {
      return false;
    }
  }
  return true;
}

std::string_view VariantKeyEncoder::Encode(const VariantNode& root) {
  key.clear();
  open.clear();
  AppendNode(root);
  while (!open.empty()) {
    if (AppendChildren()) {
      open.pop_back();
      key.push_back(LIST_DELIMITER);
    }
  }
  return key;
}

}  // namespace duckdb
