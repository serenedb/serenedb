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

#include "server/parser/literal.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <bit>
#include <string_view>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

static_assert(sizeof(Literal) == 32);

Literal Literal::Null() { return Literal(LiteralKind::NULL_LITERAL, {}); }

Literal Literal::Integer(int64_t value) {
  return Integer(value < 0, value < 0 ? 0 - static_cast<uint64_t>(value)
                                      : static_cast<uint64_t>(value));
}

static uint32_t PrefixedIntegerDigitBits(std::string_view text) {
  const idx_t start = text[0] == '-' ? 1 : 0;
  if (text.size() < start + 3 || text[start] != '0') {
    return 0;
  }
  switch (text[start + 1] | 0x20) {
    case 'x':
      return 4;
    case 'o':
      return 3;
    case 'b':
      return 1;
    default:
      return 0;
  }
}

static bool IsDigits(std::string_view text) {
  char last = '_';
  for (const char c : text) {
    if (c == '_' ? last == '_' : !absl::ascii_isdigit(c)) {
      return false;
    }
    last = c;
  }
  return last != '_';
}

static bool IsIntegerText(std::string_view text) {
  absl::ConsumePrefix(&text, "-");
  if (text.empty()) {
    return false;
  }
  if (PrefixedIntegerDigitBits(text) != 0) {
    return Tokenizer::PrefixedIntegerLength(text) == text.size();
  }
  return IsDigits(text);
}

static inline const char* ReadPrefixedInteger(const char* pos, const char* end,
                                              uint32_t digit_bits,
                                              uint64_t& magnitude) {
  const auto unchecked_digits = static_cast<ptrdiff_t>(64 / digit_bits);
  const char* const unchecked_end =
    end - pos > unchecked_digits ? pos + unchecked_digits : end;
  uint64_t value = 0;
  for (; digit_bits == 4 && unchecked_end - pos >= 8; pos += 8) {
    uint64_t chars;
    memcpy(&chars, pos, sizeof(chars));
    if ((chars & chars >> 2 & 0x1010101010101010) != 0) {
      break;
    }
    chars =
      (chars & 0x0F0F0F0F0F0F0F0F) + 9 * (chars >> 6 & 0x0101010101010101);
    chars = (chars << 4 | chars >> 8) & 0x00FF00FF00FF00FF;
    chars = (chars << 8 | chars >> 16) & 0x0000FFFF0000FFFF;
    chars = static_cast<uint32_t>(chars << 16 | chars >> 32);
    value = value << 32 | chars;
  }
  for (; pos != unchecked_end; pos++) {
    if (*pos != '_') {
      value =
        value << digit_bits | static_cast<uint64_t>(absl::HexDigitValue(*pos));
    }
  }
  for (; pos != end; pos++) {
    if (*pos == '_') {
      continue;
    }
    if (value >> (64 - digit_bits) != 0) {
      break;
    }
    value =
      value << digit_bits | static_cast<uint64_t>(absl::HexDigitValue(*pos));
  }
  magnitude = value;
  return pos;
}

static const char* ReadDecimalDigits(const char* pos, const char* end,
                                     uint64_t& value) {
  for (; pos != end; pos++) {
    const auto digit = static_cast<uint8_t>(*pos - '0');
    if (digit > 9) {
      if (*pos == '_') {
        continue;
      }
      break;
    }
    if (!TryMultiplyOperator::Operation(value, uint64_t{10}, value) ||
        !TryAddOperator::Operation(value, uint64_t{digit}, value)) {
      break;
    }
  }
  return pos;
}

static const char* ReadDecimalInteger(std::string_view text,
                                      uint64_t& magnitude) {
  magnitude = 0;
  return ReadDecimalDigits(text.data() + (text[0] == '-' ? 1 : 0),
                           text.data() + text.size(), magnitude);
}

static bool TryMagnitudeToInt64(bool negative, uint64_t magnitude,
                                int64_t& result) {
  if (magnitude >
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + negative) {
    return false;
  }
  result = static_cast<int64_t>(negative ? 0 - magnitude : magnitude);
  return true;
}

static Value MagnitudeToValue(bool negative, uint64_t magnitude) {
  int64_t value;
  if (!TryMagnitudeToInt64(negative, magnitude, value)) {
    return Value::HUGEINT(
      hugeint_t(negative ? -1 : 0, negative ? 0 - magnitude : magnitude));
  }
  if (value >= std::numeric_limits<int32_t>::min() &&
      value <= std::numeric_limits<int32_t>::max()) {
    return Value::INTEGER(static_cast<int32_t>(value));
  }
  return Value::BIGINT(value);
}

static std::string PrefixedIntegerToBignum(const char* begin, const char* end,
                                           uint32_t digit_bits, idx_t bit_count,
                                           bool negative) {
  const idx_t size = (bit_count + 7) / 8;
  if (size > Bignum::MAX_DATA_SIZE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("Integer literal is out of range: a BIGNUM can hold max ",
              Bignum::MAX_DATA_SIZE, " data bytes, the literal has ", size));
  }
  std::string result(Bignum::BIGNUM_HEADER_SIZE + size, '\0');
  Bignum::SetHeader(result.data(), size, negative);
  char* const data = result.data() + Bignum::BIGNUM_HEADER_SIZE;
  const uint32_t complement = negative ? 0xFF : 0;
  uint32_t pending = 0;
  uint32_t pending_bits = 0;
  char* out = data + size;
  while (out != data && end != begin) {
    const char c = *--end;
    if (c == '_') {
      continue;
    }
    pending |= static_cast<uint32_t>(absl::HexDigitValue(c)) << pending_bits;
    pending_bits += digit_bits;
    if (pending_bits >= 8) {
      *--out = static_cast<char>(pending ^ complement);
      pending >>= 8;
      pending_bits -= 8;
    }
  }
  if (out != data) {
    *--out = static_cast<char>(pending ^ complement);
  }
  D_ASSERT(out == data);
  return result;
}

[[gnu::noinline]] static Value PrefixedIntegerToValue(std::string_view text,
                                                      uint32_t digit_bits) {
  const bool negative = text[0] == '-';
  const char* const begin = text.data() + (negative ? 3 : 2);
  const char* const end = text.data() + text.size();
  uint64_t low;
  const char* pos = ReadPrefixedInteger(begin, end, digit_bits, low);
  if (pos == end) {
    return MagnitudeToValue(negative, low);
  }
  uint64_t high = 0;
  for (; pos != end; pos++) {
    if (*pos == '_') {
      continue;
    }
    if (high >> (64 - digit_bits) != 0) {
      break;
    }
    high = high << digit_bits | low >> (64 - digit_bits);
    low = low << digit_bits | static_cast<uint64_t>(absl::HexDigitValue(*pos));
  }
  if (pos == end) {
    const auto upper =
      static_cast<int64_t>(negative ? ~high + (low == 0 ? 1 : 0) : high);
    if ((upper < 0) == negative) {
      return Value::HUGEINT(hugeint_t(upper, negative ? 0 - low : low));
    }
    if (!negative) {
      return Value::UHUGEINT(uhugeint_t(high, low));
    }
  }
  const std::string_view rest(pos, end);
  const auto rest_digits =
    rest.size() - static_cast<idx_t>(absl::c_count(rest, '_'));
  const idx_t bit_count =
    128 - static_cast<idx_t>(std::countl_zero(high)) + rest_digits * digit_bits;
  return Value::BIGNUM(
    PrefixedIntegerToBignum(begin, end, digit_bits, bit_count, negative));
}

[[gnu::noinline]] static Value WideDecimalIntegerToValue(
  std::string_view text) {
  const string_t str_val(text);
  hugeint_t hugeint_value;
  if (TryCast::Operation<string_t, hugeint_t>(str_val, hugeint_value)) {
    return Value::HUGEINT(hugeint_value);
  }
  uhugeint_t uhugeint_value;
  if (TryCast::Operation<string_t, uhugeint_t>(str_val, uhugeint_value)) {
    return Value::UHUGEINT(uhugeint_value);
  }
  return Value::BIGNUM(
    Bignum::VarcharToBignum(string_t(absl::StrReplaceAll(text, {{"_", ""}}))));
}

[[gnu::noinline]] static bool SpelledIntegerToInt64(std::string_view text,
                                                    int64_t& result) {
  const bool negative = text[0] == '-';
  const char* const end = text.data() + text.size();
  const auto digit_bits = PrefixedIntegerDigitBits(text);
  uint64_t magnitude;
  const char* const pos =
    digit_bits != 0 ? ReadPrefixedInteger(text.data() + (negative ? 3 : 2), end,
                                          digit_bits, magnitude)
                    : ReadDecimalInteger(text, magnitude);
  return pos == end && TryMagnitudeToInt64(negative, magnitude, result);
}

[[gnu::noinline]] static Value IntegerToValue(std::string_view text) {
  const auto digit_bits = PrefixedIntegerDigitBits(text);
  if (digit_bits != 0) {
    return PrefixedIntegerToValue(text, digit_bits);
  }
  uint64_t magnitude;
  if (ReadDecimalInteger(text, magnitude) != text.data() + text.size()) {
    return WideDecimalIntegerToValue(text);
  }
  return MagnitudeToValue(text[0] == '-', magnitude);
}

static std::string IntegerText(bool negative, uint64_t magnitude) {
  std::string text;
  text.resize_and_overwrite(std::numeric_limits<uint64_t>::digits10 + 2,
                            [negative, magnitude](char* out, size_t) {
                              char* pos = out;
                              if (negative) {
                                *pos++ = '-';
                              }
                              return NumberText::Default::WriteUnsignedExact(
                                       magnitude, NumberText::Digits(magnitude),
                                       pos) -
                                     out;
                            });
  return text;
}

static bool IsNumericMark(char c) { return c == '.' || c == 'e' || c == 'E'; }

static bool IsDigitOrSeparator(char c) {
  return c == '_' || absl::ascii_isdigit(c);
}

static bool IsNumericText(std::string_view text) {
  absl::ConsumePrefix(&text, "-");
  const auto number = text.substr(0, text.find_first_of("eE"));
  const auto whole = number.substr(0, number.find('.'));
  auto fraction = number.substr(whole.size());
  auto exponent = text.substr(number.size());
  if (fraction.empty() && exponent.empty()) {
    return false;
  }
  absl::ConsumePrefix(&fraction, ".");
  if (!exponent.empty()) {
    exponent.remove_prefix(1);
    if (!absl::ConsumePrefix(&exponent, "-")) {
      absl::ConsumePrefix(&exponent, "+");
    }
    if (!IsDigits(exponent)) {
      return false;
    }
  }
  return (whole.empty() ? !fraction.empty() : IsDigits(whole)) &&
         (fraction.empty() || IsDigits(fraction));
}

Literal Literal::SpelledNumber(std::string_view text, idx_t pos,
                               uint64_t value) {
  if (IsNumericMark(text[pos])) {
    return Literal(LiteralKind::NUMERIC, std::string(text));
  }
  const bool negative = text[0] == '-';
  const char* const end = text.data() + text.size();
  const auto digit_bits = PrefixedIntegerDigitBits(text);
  const char* const stop =
    digit_bits != 0
      ? ReadPrefixedInteger(text.data() + (negative ? 3 : 2), end, digit_bits,
                            value)
      : ReadDecimalDigits(text.data() + pos + negative, end, value);
  if (digit_bits == 0 && std::any_of(stop, end, IsNumericMark)) {
    return Literal(LiteralKind::NUMERIC, std::string(text));
  }
  SDB_IF_FAILURE("integer_literal_keeps_spelling") {
    return Literal(LiteralKind::INTEGER, std::string(text));
  }
  if (stop == end) {
    return Integer(negative, value);
  }
  if (digit_bits != 0 ||
      (text[negative] != '0' &&
       text.find('_', pos) == std::string_view::npos) ||
      !std::all_of(stop, end, IsDigitOrSeparator)) {
    return Literal(LiteralKind::INTEGER, std::string(text));
  }
  std::string decimal;
  decimal.resize_and_overwrite(
    text.size(), [text, negative](char* out, size_t) {
      char* const digits = out + negative;
      char* last = out;
      for (const char c : text) {
        if (c != '_' && (c != '0' || last != digits)) {
          *last++ = c;
        }
      }
      return last - out;
    });
  return Literal(LiteralKind::INTEGER, std::move(decimal));
}

Literal Literal::Hex(std::string text) {
  if (text.size() % 2 != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Hex string literal must have an even number of hex digits"));
  }
  for (auto c : text) {
    if (!absl::IsHexDigit(c)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("Hex string literal contains a non-hexadecimal character '",
                std::string_view(&c, 1), "'"));
    }
  }
  return Literal(LiteralKind::HEX, std::move(text));
}

Literal Literal::Bit(std::string text) {
  for (auto c : text) {
    if (c != '0' && c != '1') {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("Bit string literal contains a non-binary character '",
                std::string_view(&c, 1), "'"));
    }
  }
  return Literal(LiteralKind::BIT, std::move(text));
}

Literal Literal::Pointer(uintptr_t address) {
  return Literal(LiteralKind::POINTER, Value::POINTER(address).ToString());
}

bool Literal::TryGetInt64(int64_t& result) const {
  if (kind != LiteralKind::INTEGER) {
    return false;
  }
  if (holds_magnitude) {
    return TryMagnitudeToInt64(negative, magnitude, result);
  }
  return SpelledIntegerToInt64(text, result);
}

Literal Literal::Negate() const {
  D_ASSERT(IsNumeric());
  if (holds_magnitude) {
    return Integer(!negative, magnitude);
  }
  if (!text.empty() && text[0] == '-') {
    return Literal(kind, text.substr(1));
  }
  return Literal(kind, absl::StrCat("-", text));
}

static uintptr_t ParsePointer(std::string_view text) {
  uintptr_t address;
  if (!text.starts_with("0x") || !absl::SimpleHexAtoi(text, &address)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not convert string '", text, "' to a pointer"));
  }
  return address;
}

static Value NumberToValue(std::string_view val) {
  string_t str_val(val);
  bool try_cast_as_decimal = true;
  optional_idx decimal_position = optional_idx::Invalid();
  idx_t num_underscores = 0;
  idx_t num_integer_underscores = 0;
  for (idx_t i = 0; i < str_val.GetSize(); i++) {
    if (val[i] == '.') {
      // decimal point: cast as either decimal or double
      decimal_position = i;
    }
    if (val[i] == 'e' || val[i] == 'E') {
      // found exponent, cast as double
      try_cast_as_decimal = false;
    }
    if (val[i] == '_') {
      num_underscores++;
      if (!decimal_position.IsValid()) {
        num_integer_underscores++;
      }
    }
  }
  idx_t decimal_offset = val[0] == '-' ? 3 : 2;
  if (try_cast_as_decimal && decimal_position.IsValid() &&
      str_val.GetSize() - num_underscores <
        Decimal::MAX_WIDTH_DECIMAL + decimal_offset) {
    // figure out the width/scale based on the decimal position
    auto width = NumericCast<uint8_t>(str_val.GetSize() - 1 - num_underscores);
    auto scale = NumericCast<uint8_t>(width - decimal_position.GetIndex() +
                                      num_integer_underscores);
    if (val[0] == '-') {
      width--;
    }
    if (width <= Decimal::MAX_WIDTH_DECIMAL) {
      return Value(str_val).DefaultCastAs(LogicalType::DECIMAL(width, scale));
    }
  }
  // there is an exponent, or the value is too wide for a decimal
  if (num_underscores > 0) {
    auto cleaned = absl::StrReplaceAll(val, {{"_", ""}});
    return Value::DOUBLE(Cast::Operation<string_t, double>(string_t(cleaned)));
  }
  double dbl_value = Cast::Operation<string_t, double>(str_val);
  return Value::DOUBLE(dbl_value);
}

Value Literal::ToValue() const {
  switch (kind) {
    case LiteralKind::NULL_LITERAL:
      return Value();
    case LiteralKind::BOOLEAN:
      return Value::BOOLEAN(text == "true");
    case LiteralKind::INTEGER:
      if (holds_magnitude) {
        return MagnitudeToValue(negative, magnitude);
      }
      return IntegerToValue(text);
    case LiteralKind::NUMERIC:
      return NumberToValue(text);
    case LiteralKind::STRING:
      return Value(text);
    case LiteralKind::HEX: {
      std::string bytes;
      bytes.resize_and_overwrite(text.size() / 2, [&](char* data, size_t size) {
        irs::HexToBytes(text, data_ptr_cast(data));
        return size;
      });
      return Value::BLOB_RAW(std::move(bytes));
    }
    case LiteralKind::BIT:
      return Value::BIT(text);
    case LiteralKind::POINTER:
      return Value::POINTER(ParsePointer(text));
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Cannot convert an invalid literal to a value"));
  }
}

std::string Literal::ToString() const {
  switch (kind) {
    case LiteralKind::NULL_LITERAL:
      return "NULL";
    case LiteralKind::BOOLEAN:
      return text;
    case LiteralKind::INTEGER:
      if (holds_magnitude) {
        return IntegerText(negative, magnitude);
      }
      return text;
    case LiteralKind::NUMERIC:
      return text;
    case LiteralKind::STRING:
      return SQLString::ToString(text);
    case LiteralKind::HEX:
      return absl::StrCat("X'", text, "'");
    case LiteralKind::BIT:
      return absl::StrCat("B'", text, "'");
    case LiteralKind::POINTER:
      return text;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Cannot render an invalid literal"));
  }
}

hash_t Literal::Hash() const {
  auto hash = duckdb::Hash<uint8_t>(static_cast<uint8_t>(kind));
  if (holds_magnitude) {
    return CombineHash(
      hash, duckdb::Hash<uint64_t>(negative ? 0 - magnitude : magnitude));
  }
  return CombineHash(hash, duckdb::Hash(text.c_str(), text.size()));
}

bool Literal::operator==(const Literal& other) const {
  if (kind != other.kind || holds_magnitude != other.holds_magnitude) {
    return false;
  }
  return holds_magnitude
           ? negative == other.negative && magnitude == other.magnitude
           : text == other.text;
}

void Literal::Serialize(Serializer& serializer) const {
  serializer.WriteProperty<LiteralKind>(100, "kind", kind);
  if (holds_magnitude) {
    serializer.WritePropertyWithDefault<std::string>(
      101, "text", IntegerText(negative, magnitude));
  } else {
    serializer.WritePropertyWithDefault<std::string>(101, "text", text);
  }
  if (serializer.IsText()) {
    return;
  }
  serializer.WritePropertyWithDefault<sdb::catalog::Kind>(
    102, "named_builtin", named_builtin, sdb::catalog::Kind::None);
  serializer.WritePropertyWithDefault<sdb::catalog::Oid>(103, "named_oid",
                                                         named_oid, 0);
}

Literal Literal::Deserialize(Deserializer& deserializer) {
  Literal result;
  deserializer.ReadProperty<LiteralKind>(100, "kind", result.kind);
  deserializer.ReadPropertyWithDefault<std::string>(101, "text", result.text);
  if (!deserializer.IsText()) {
    deserializer.ReadPropertyWithExplicitDefault<sdb::catalog::Kind>(
      102, "named_builtin", result.named_builtin, sdb::catalog::Kind::None);
    deserializer.ReadPropertyWithExplicitDefault<sdb::catalog::Oid>(
      103, "named_oid", result.named_oid, 0);
  }
  bool valid = true;
  switch (result.kind) {
    case LiteralKind::INTEGER:
      if (!IsIntegerText(result.text)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("Could not convert string '", result.text, "' to Bignum"));
      }
      return Number(result.text);
    case LiteralKind::HEX:
      return Hex(std::move(result.text));
    case LiteralKind::BIT:
      return Bit(std::move(result.text));
    case LiteralKind::NULL_LITERAL:
    case LiteralKind::STRING:
      break;
    case LiteralKind::BOOLEAN:
      valid = result.text == "true" || result.text == "false";
      break;
    case LiteralKind::NUMERIC:
      valid = IsNumericText(result.text);
      break;
    case LiteralKind::POINTER:
      valid = !deserializer.IsText();
      break;
    case LiteralKind::INVALID:
      valid = false;
      break;
  }
  if (!valid) {
    deserializer.ThrowInvalid(absl::StrCat("'", result.text,
                                           "' can't be a literal of kind ",
                                           magic_enum::enum_name(result.kind)));
  }
  return result;
}

}  // namespace duckdb
