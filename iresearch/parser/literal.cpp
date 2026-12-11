#include "iresearch/parser/literal.hpp"

#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/number_text.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/bignum.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/value.hpp"

#include <absl/strings/str_replace.h>

#include <bit>

namespace duckdb {

Literal::Literal(LiteralKind kind_p, string text_p) : kind(kind_p), text(std::move(text_p)) {
}

Literal Literal::Null() {
	return Literal(LiteralKind::NULL_LITERAL, string());
}

Literal Literal::Boolean(bool value) {
	return Literal(LiteralKind::BOOLEAN, value ? "true" : "false");
}

Literal Literal::Integer(int64_t value) {
	return Integer(value < 0, value < 0 ? 0 - static_cast<uint64_t>(value) : static_cast<uint64_t>(value));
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

static inline const char *ReadPrefixedInteger(const char *pos, const char *end, uint32_t digit_bits,
                                              uint64_t &magnitude) {
	const auto unchecked_digits = static_cast<ptrdiff_t>(64 / digit_bits);
	const char *const unchecked_end = end - pos > unchecked_digits ? pos + unchecked_digits : end;
	uint64_t value = 0;
	for (; digit_bits == 4 && unchecked_end - pos >= 8; pos += 8) {
		uint64_t chars;
		memcpy(&chars, pos, sizeof(chars));
		if ((chars & chars >> 2 & 0x1010101010101010) != 0) {
			break;
		}
		chars = (chars & 0x0F0F0F0F0F0F0F0F) + 9 * (chars >> 6 & 0x0101010101010101);
		chars = (chars << 4 | chars >> 8) & 0x00FF00FF00FF00FF;
		chars = (chars << 8 | chars >> 16) & 0x0000FFFF0000FFFF;
		chars = static_cast<uint32_t>(chars << 16 | chars >> 32);
		value = value << 32 | chars;
	}
	for (; pos != unchecked_end; pos++) {
		if (*pos != '_') {
			value = value << digit_bits | static_cast<uint64_t>(Blob::HexValue(*pos));
		}
	}
	for (; pos != end; pos++) {
		if (*pos == '_') {
			continue;
		}
		if (value >> (64 - digit_bits) != 0) {
			break;
		}
		value = value << digit_bits | static_cast<uint64_t>(Blob::HexValue(*pos));
	}
	magnitude = value;
	return pos;
}

static const char *ReadDecimalInteger(std::string_view text, uint64_t &magnitude) {
	const char *pos = text.data() + (text[0] == '-' ? 1 : 0);
	const char *const end = text.data() + text.size();
	const auto unchecked_digits = std::numeric_limits<uint64_t>::digits10;
	const char *const unchecked_end = end - pos > unchecked_digits ? pos + unchecked_digits : end;
	uint64_t value = 0;
	for (; pos != unchecked_end; pos++) {
		const auto digit = static_cast<uint8_t>(*pos - '0');
		if (digit <= 9) {
			value = value * 10 + digit;
		} else if (*pos != '_') {
			break;
		}
	}
	for (; pos != end; pos++) {
		const auto digit = static_cast<uint8_t>(*pos - '0');
		if (digit > 9) {
			if (*pos == '_') {
				continue;
			}
			break;
		}
		if (__builtin_mul_overflow(value, 10, &value) || __builtin_add_overflow(value, digit, &value)) {
			break;
		}
	}
	magnitude = value;
	return pos;
}

static bool TryMagnitudeToInt64(bool negative, uint64_t magnitude, int64_t &result) {
	if (magnitude > static_cast<uint64_t>(NumericLimits<int64_t>::Maximum()) + negative) {
		return false;
	}
	result = static_cast<int64_t>(negative ? 0 - magnitude : magnitude);
	return true;
}

static Value MagnitudeToValue(bool negative, uint64_t magnitude) {
	int64_t value;
	if (!TryMagnitudeToInt64(negative, magnitude, value)) {
		return Value::HUGEINT(hugeint_t(negative ? -1 : 0, negative ? 0 - magnitude : magnitude));
	}
	if (value >= NumericLimits<int32_t>::Minimum() && value <= NumericLimits<int32_t>::Maximum()) {
		return Value::INTEGER(static_cast<int32_t>(value));
	}
	return Value::BIGINT(value);
}

static string PrefixedIntegerToBignum(const char *begin, const char *end, uint32_t digit_bits, idx_t bit_count,
                                      bool negative) {
	const idx_t size = (bit_count + 7) / 8;
	string result(Bignum::BIGNUM_HEADER_SIZE + size, '\0');
	Bignum::SetHeader(result.data(), size, negative);
	char *const data = result.data() + Bignum::BIGNUM_HEADER_SIZE;
	const uint32_t complement = negative ? 0xFF : 0;
	uint32_t pending = 0;
	uint32_t pending_bits = 0;
	char *out = data + size;
	while (out != data && end != begin) {
		const char c = *--end;
		if (c == '_') {
			continue;
		}
		pending |= static_cast<uint32_t>(Blob::HexValue(c)) << pending_bits;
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

[[gnu::noinline]] static Value PrefixedIntegerToValue(std::string_view text, uint32_t digit_bits) {
	const bool negative = text[0] == '-';
	const char *const begin = text.data() + (negative ? 3 : 2);
	const char *const end = text.data() + text.size();
	uint64_t low;
	const char *pos = ReadPrefixedInteger(begin, end, digit_bits, low);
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
		low = low << digit_bits | static_cast<uint64_t>(Blob::HexValue(*pos));
	}
	if (pos == end) {
		const auto upper = static_cast<int64_t>(negative ? ~high + (low == 0 ? 1 : 0) : high);
		if ((upper < 0) == negative) {
			return Value::HUGEINT(hugeint_t(upper, negative ? 0 - low : low));
		}
		if (!negative) {
			return Value::UHUGEINT(uhugeint_t(high, low));
		}
	}
	const auto rest_digits = static_cast<idx_t>(end - pos) - static_cast<idx_t>(std::count(pos, end, '_'));
	const idx_t bit_count = 128 - static_cast<idx_t>(std::countl_zero(high)) + rest_digits * digit_bits;
	return Value::BIGNUM(PrefixedIntegerToBignum(begin, end, digit_bits, bit_count, negative));
}

[[gnu::noinline]] static Value WideDecimalIntegerToValue(std::string_view text) {
	const string_t str_val(text);
	hugeint_t hugeint_value;
	if (TryCast::Operation<string_t, hugeint_t>(str_val, hugeint_value)) {
		return Value::HUGEINT(hugeint_value);
	}
	uhugeint_t uhugeint_value;
	if (TryCast::Operation<string_t, uhugeint_t>(str_val, uhugeint_value)) {
		return Value::UHUGEINT(uhugeint_value);
	}
	return Value::BIGNUM(Bignum::VarcharToBignum(string_t(absl::StrReplaceAll(text, {{"_", ""}}))));
}

[[gnu::noinline]] static bool SpelledIntegerToInt64(std::string_view text, int64_t &result) {
	const bool negative = text[0] == '-';
	const char *const end = text.data() + text.size();
	const auto digit_bits = PrefixedIntegerDigitBits(text);
	uint64_t magnitude;
	const char *const pos = digit_bits != 0
	                            ? ReadPrefixedInteger(text.data() + (negative ? 3 : 2), end, digit_bits, magnitude)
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

static string IntegerText(bool negative, uint64_t magnitude) {
	string text;
	text.resize_and_overwrite(std::numeric_limits<uint64_t>::digits10 + 2, [negative, magnitude](char *out, size_t) {
		char *pos = out;
		if (negative) {
			*pos++ = '-';
		}
		return NumberText::Default::WriteUnsignedExact(magnitude, NumberText::Digits(magnitude), pos) - out;
	});
	return text;
}

[[gnu::noinline]] static Literal NumericLiteral(std::string_view text) {
	return Literal(LiteralKind::NUMERIC, string(text));
}

[[gnu::noinline]] static Literal PrefixedLiteral(std::string_view text) {
	SDB_IF_FAILURE("integer_literal_keeps_spelling") {
		return Literal(LiteralKind::INTEGER, string(text));
	}
	const char *const end = text.data() + text.size();
	uint64_t value;
	const char *pos;
	switch (text[1] | 0x20) {
	case 'x':
		pos = ReadPrefixedInteger(text.data() + 2, end, 4, value);
		break;
	case 'o':
		pos = ReadPrefixedInteger(text.data() + 2, end, 3, value);
		break;
	default:
		pos = ReadPrefixedInteger(text.data() + 2, end, 1, value);
		break;
	}
	if (pos == end) {
		return Literal::Integer(false, value);
	}
	return Literal(LiteralKind::INTEGER, string(text));
}

[[gnu::noinline]] static Literal WideDecimalInteger(std::string_view text) {
	string decimal;
	decimal.resize_and_overwrite(text.size(), [text](char *out, size_t) {
		char *pos = out;
		for (const char c : text) {
			if (c != '_' && (c != '0' || pos != out)) {
				*pos++ = c;
			}
		}
		return pos - out;
	});
	return Literal(LiteralKind::INTEGER, std::move(decimal));
}

static bool IsNumericMark(char c) {
	return c == '.' || c == 'e' || c == 'E';
}

[[gnu::noinline]] static Literal SeparatedLiteral(std::string_view text, idx_t pos, uint64_t value) {
	if (text[pos] == '-') {
		return Literal::Number(text.substr(1)).Negate();
	}
	const char *it = text.data() + pos;
	const char *const end = text.data() + text.size();
	bool fits = true;
	bool separated = false;
	for (; it != end; it++) {
		const auto digit = static_cast<uint8_t>(*it - '0');
		if (digit > 9) {
			if (*it != '_') {
				break;
			}
			separated = true;
		} else if (fits) {
			fits = !__builtin_mul_overflow(value, 10, &value) && !__builtin_add_overflow(value, digit, &value);
		}
	}
	if (std::any_of(it, end, IsNumericMark)) {
		return NumericLiteral(text);
	}
	SDB_IF_FAILURE("integer_literal_keeps_spelling") {
		return Literal(LiteralKind::INTEGER, string(text));
	}
	if (fits && it == end) {
		return Literal::Integer(false, value);
	}
	if (!separated && text[0] != '0' && it == end) {
		return Literal(LiteralKind::INTEGER, string(text));
	}
	return WideDecimalInteger(text);
}

Literal Literal::SpelledNumber(std::string_view text, idx_t pos, uint64_t value) {
	if (IsNumericMark(text[pos])) {
		return Literal(LiteralKind::NUMERIC, string(text));
	}
	if (pos == 1 && text[0] == '0' && text.size() > 2) {
		const auto prefix = text[1] | 0x20;
		if (prefix == 'x' || prefix == 'o' || prefix == 'b') {
			return PrefixedLiteral(text);
		}
	}
	return SeparatedLiteral(text, pos, value);
}

Literal Literal::String(string text) {
	return Literal(LiteralKind::STRING, std::move(text));
}

Literal Literal::Hex(string text) {
	if (text.size() % 2 != 0) {
		throw ParserException("Hex string literal must have an even number of hex digits");
	}
	for (auto c : text) {
		if (!StringUtil::CharacterIsHex(c)) {
			throw ParserException("Hex string literal contains a non-hexadecimal character '%c'", c);
		}
	}
	return Literal(LiteralKind::HEX, std::move(text));
}

Literal Literal::Bit(string text) {
	for (auto c : text) {
		if (c != '0' && c != '1') {
			throw ParserException("Bit string literal contains a non-binary character '%c'", c);
		}
	}
	return Literal(LiteralKind::BIT, std::move(text));
}

Literal Literal::Pointer(uintptr_t address) {
	return Literal(LiteralKind::POINTER, Value::POINTER(address).ToString());
}

bool Literal::IsNumeric() const {
	return kind == LiteralKind::INTEGER || kind == LiteralKind::NUMERIC;
}

bool Literal::IsNull() const {
	return kind == LiteralKind::NULL_LITERAL;
}

bool Literal::TryGetInt64(int64_t &result) const {
	if (kind != LiteralKind::INTEGER) {
		return false;
	}
	if (text.empty()) {
		return TryMagnitudeToInt64(negative, magnitude, result);
	}
	return SpelledIntegerToInt64(text, result);
}

Literal Literal::Negate() const {
	D_ASSERT(IsNumeric());
	if (kind == LiteralKind::INTEGER && text.empty()) {
		return Integer(!negative, magnitude);
	}
	if (!text.empty() && text[0] == '-') {
		return Literal(kind, text.substr(1));
	}
	return Literal(kind, "-" + text);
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
	    str_val.GetSize() - num_underscores < Decimal::MAX_WIDTH_DECIMAL + decimal_offset) {
		// figure out the width/scale based on the decimal position
		auto width = NumericCast<uint8_t>(str_val.GetSize() - 1 - num_underscores);
		auto scale = NumericCast<uint8_t>(width - decimal_position.GetIndex() + num_integer_underscores);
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
		if (text.empty()) {
			return MagnitudeToValue(negative, magnitude);
		}
		return IntegerToValue(text);
	case LiteralKind::NUMERIC:
		return NumberToValue(text);
	case LiteralKind::STRING:
		return Value(text);
	case LiteralKind::HEX: {
		string bytes;
		bytes.reserve(text.size() / 2);
		for (idx_t i = 0; i + 1 < text.size(); i += 2) {
			auto byte = StringUtil::GetHexValue(text[i]) * 16 + StringUtil::GetHexValue(text[i + 1]);
			bytes.push_back(static_cast<char>(byte));
		}
		return Value::BLOB_RAW(std::move(bytes));
	}
	case LiteralKind::BIT:
		return Value::BIT(text);
	case LiteralKind::POINTER:
		return Value::POINTER(CastToPointer::Operation<string_t, uintptr_t>(string_t(text)));
	default:
		throw InternalException("Cannot convert an invalid literal to a value");
	}
}

string Literal::ToString() const {
	switch (kind) {
	case LiteralKind::NULL_LITERAL:
		return "NULL";
	case LiteralKind::BOOLEAN:
		return text;
	case LiteralKind::INTEGER:
		if (text.empty()) {
			return IntegerText(negative, magnitude);
		}
		return text;
	case LiteralKind::NUMERIC:
		return text;
	case LiteralKind::STRING:
		return SQLString::ToString(text);
	case LiteralKind::HEX:
		return "X'" + text + "'";
	case LiteralKind::BIT:
		return "B'" + text + "'";
	case LiteralKind::POINTER:
		return text;
	default:
		throw InternalException("Cannot render an invalid literal");
	}
}

hash_t Literal::Hash() const {
	auto hash = duckdb::Hash<uint8_t>(static_cast<uint8_t>(kind));
	if (text.empty()) {
		return CombineHash(hash, duckdb::Hash<uint64_t>(negative ? 0 - magnitude : magnitude));
	}
	return CombineHash(hash, duckdb::Hash(text.c_str(), text.size()));
}

bool Literal::operator==(const Literal &other) const {
	return kind == other.kind && negative == other.negative && magnitude == other.magnitude && text == other.text;
}

bool Literal::operator!=(const Literal &other) const {
	return !(*this == other);
}

void Literal::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<LiteralKind>(100, "kind", kind);
	if (kind == LiteralKind::INTEGER && text.empty()) {
		serializer.WritePropertyWithDefault<string>(101, "text", IntegerText(negative, magnitude));
	} else {
		serializer.WritePropertyWithDefault<string>(101, "text", text);
	}
}

Literal Literal::Deserialize(Deserializer &deserializer) {
	Literal result;
	deserializer.ReadProperty<LiteralKind>(100, "kind", result.kind);
	deserializer.ReadPropertyWithDefault<string>(101, "text", result.text);
	if (result.kind == LiteralKind::INTEGER) {
		return Number(result.text);
	}
	return result;
}

} // namespace duckdb
