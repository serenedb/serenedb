#include "iresearch/common/number_text.hpp"

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/number_text_float.hpp"

#include <absl/strings/numbers.h>
#include <bit>
#include <cmath>
#include <charconv>
#include <cstring>
#include <string_view>

namespace duckdb {

char *NumberText::WriteUnsigned(uint64_t value, char *out) {
#if ZMIJ_USE_IFMA
	if (HasIfma()) {
		return Ifma::WriteUnsignedOutOfLine(value, out);
	}
#endif
	return Default::WriteUnsigned(value, out);
}

char *NumberText::WriteSigned(int64_t value, char *out) {
	*out = '-';
	out += value < 0;
	return WriteUnsigned(Magnitude(value), out);
}

char *NumberText::WriteUnsigned(uhugeint_t value, char *out) {
	return WriteUnsignedWide({value.upper, value.lower}, out);
}

char *NumberText::WriteSigned(hugeint_t value, char *out) {
	*out = '-';
	out += value.upper < 0;
	return WriteUnsignedWide(Magnitude(value), out);
}

template <class T>
char *NumberText::WriteDecimal(T value, uint8_t width, uint8_t scale, char *out) {
	return WriteDecimalWith<Default>(value, scale, out);
}

template char *NumberText::WriteDecimal<int16_t>(int16_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<int32_t>(int32_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<int64_t>(int64_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<hugeint_t>(hugeint_t value, uint8_t width, uint8_t scale, char *out);

#if ZMIJ_USE_IFMA
template <class FORM, class T>
ZMIJ_IFMA_TARGET static char *WriteFloatIfma(T value, char *out) {
	return number_text_float::WriteFloat<FORM, NumberText::Ifma>(value, out);
}
#endif

template <class FORM, class T>
static char *WriteFloatOf(T value, char *out) {
#if ZMIJ_USE_IFMA
	if (NumberText::HasIfma()) {
		return WriteFloatIfma<FORM>(value, out);
	}
#endif
	return number_text_float::WriteFloat<FORM, NumberText::Default>(value, out);
}

template <>
char *NumberText::WriteFloat<NumberText::Postgres, double>(double value, char *out) {
	return WriteFloatOf<Postgres>(value, out);
}

template <>
char *NumberText::WriteFloat<NumberText::Postgres, float>(float value, char *out) {
	return WriteFloatOf<Postgres>(value, out);
}

template <>
char *NumberText::WriteFloat<NumberText::DuckDB, double>(double value, char *out) {
	return WriteFloatOf<DuckDB>(value, out);
}

template <>
char *NumberText::WriteFloat<NumberText::DuckDB, float>(float value, char *out) {
	return WriteFloatOf<DuckDB>(value, out);
}

template <>
char *NumberText::WriteFloat<NumberText::Json, double>(double value, char *out) {
	return WriteFloatOf<Json>(value, out);
}

char *NumberText::WriteFixed(double value, int precision, char *out) {
	return zmij::write_fixed(out, FixedSize(precision), value, precision);
}

char *NumberText::WriteScientific(double value, int precision, char *out) {
	return zmij::write_scientific(out, PrecisionSize(precision), value, precision);
}

char *NumberText::WriteGeneral(double value, int precision, char *out) {
	return zmij::write_general(out, PrecisionSize(precision), value, precision);
}

#if ZMIJ_USE_IFMA
ZMIJ_IFMA_TARGET char *NumberText::IfmaWriter::WriteUnsignedOutOfLine(uint64_t value, char *out) {
	return WriteUnsigned(value, out);
}
#endif

} // namespace duckdb
