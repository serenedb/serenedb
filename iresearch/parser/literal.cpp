#include "iresearch/parser/literal.hpp"

#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/bignum.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/value.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <bit>
#include <string_view>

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
	return Literal(LiteralKind::INTEGER, absl::StrCat(value));
}

static uint32_t PrefixedIntegerDigitBits(const string &text) {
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

static const char *ReadPrefixedInteger(const string &text, uint32_t digit_bits, uint64_t &magnitude) {
	const char *pos = text.data() + (text[0] == '-' ? 3 : 2);
	const char *const end = text.data() + text.size();
	uint64_t value = 0;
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

static bool TryMagnitudeToInt64(bool negative, uint64_t magnitude, int64_t &result) {
	if (magnitude > static_cast<uint64_t>(NumericLimits<int64_t>::Maximum()) + negative) {
		return false;
	}
	result = static_cast<int64_t>(negative ? 0 - magnitude : magnitude);
	return true;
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

static Value PrefixedIntegerToValue(const string &text, uint32_t digit_bits) {
	const bool negative = text[0] == '-';
	const char *const end = text.data() + text.size();
	uint64_t low;
	const char *pos = ReadPrefixedInteger(text, digit_bits, low);
	int64_t value;
	if (pos == end && TryMagnitudeToInt64(negative, low, value)) {
		if (value >= NumericLimits<int32_t>::Minimum() && value <= NumericLimits<int32_t>::Maximum()) {
			return Value::INTEGER(static_cast<int32_t>(value));
		}
		return Value::BIGINT(value);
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
	const std::string_view rest(pos, end);
	const auto rest_digits = rest.size() - static_cast<idx_t>(absl::c_count(rest, '_'));
	const idx_t bit_count = 128 - static_cast<idx_t>(std::countl_zero(high)) + rest_digits * digit_bits;
	return Value::BIGNUM(
	    PrefixedIntegerToBignum(text.data() + (negative ? 3 : 2), end, digit_bits, bit_count, negative));
}

Literal Literal::Number(string text) {
	const std::string_view view(text);
	idx_t pos = 0;
	while (pos < view.size() && view[pos] != '.' && view[pos] != 'e' && view[pos] != 'E') {
		pos++;
	}
	const bool numeric = pos < view.size() && PrefixedIntegerDigitBits(text) == 0;
	return Literal(numeric ? LiteralKind::NUMERIC : LiteralKind::INTEGER, std::move(text));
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
	const auto digit_bits = PrefixedIntegerDigitBits(text);
	if (digit_bits != 0) {
		uint64_t magnitude;
		return ReadPrefixedInteger(text, digit_bits, magnitude) == text.data() + text.size() &&
		       TryMagnitudeToInt64(text[0] == '-', magnitude, result);
	}
	return TryCast::Operation<string_t, int64_t>(string_t(text), result);
}

Literal Literal::Negate() const {
	D_ASSERT(IsNumeric());
	if (!text.empty() && text[0] == '-') {
		return Literal(kind, text.substr(1));
	}
	return Literal(kind, absl::StrCat("-", text));
}

static Value NumberToValue(const string &val) {
	const auto digit_bits = PrefixedIntegerDigitBits(val);
	if (digit_bits != 0) {
		return PrefixedIntegerToValue(val, digit_bits);
	}
	string_t str_val(val);
	bool try_cast_as_integer = true;
	bool try_cast_as_decimal = true;
	optional_idx decimal_position = optional_idx::Invalid();
	idx_t num_underscores = 0;
	idx_t num_integer_underscores = 0;
	for (idx_t i = 0; i < str_val.GetSize(); i++) {
		if (val[i] == '.') {
			// decimal point: cast as either decimal or double
			try_cast_as_integer = false;
			decimal_position = i;
		}
		if (val[i] == 'e' || val[i] == 'E') {
			// found exponent, cast as double
			try_cast_as_integer = false;
			try_cast_as_decimal = false;
		}
		if (val[i] == '_') {
			num_underscores++;
			if (!decimal_position.IsValid()) {
				num_integer_underscores++;
			}
		}
	}
	if (try_cast_as_integer) {
		int32_t int_value;
		if (TryCast::Operation<string_t, int32_t>(str_val, int_value)) {
			return Value::INTEGER(int_value);
		}
		int64_t bigint_value;
		if (TryCast::Operation<string_t, int64_t>(str_val, bigint_value)) {
			return Value::BIGINT(bigint_value);
		}
		hugeint_t hugeint_value;
		if (TryCast::Operation<string_t, hugeint_t>(str_val, hugeint_value)) {
			return Value::HUGEINT(hugeint_value);
		}
		uhugeint_t uhugeint_value;
		if (TryCast::Operation<string_t, uhugeint_t>(str_val, uhugeint_value)) {
			return Value::UHUGEINT(uhugeint_value);
		}
		// integers beyond uhugeint keep their precision as a bignum
		try {
			auto bignum_str = Bignum::VarcharToBignum(str_val);
			return Value::BIGNUM(bignum_str);
		} catch (const ConversionException &) {
			// not a valid bignum either: fall through to the decimal/double path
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
		throw InternalException("Cannot render an invalid literal");
	}
}

hash_t Literal::Hash() const {
	auto hash = duckdb::Hash<uint8_t>(static_cast<uint8_t>(kind));
	return CombineHash(hash, duckdb::Hash(text.c_str(), text.size()));
}

bool Literal::operator==(const Literal &other) const {
	return kind == other.kind && text == other.text;
}

bool Literal::operator!=(const Literal &other) const {
	return !(*this == other);
}

} // namespace duckdb
