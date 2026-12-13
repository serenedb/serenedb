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

#if defined(__x86_64__)
static const bool HAS_IFMA = __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl") &&
                             __builtin_cpu_supports("avx512bw") && __builtin_cpu_supports("avx512dq") &&
                             __builtin_cpu_supports("avx512ifma");
#endif

bool NumberText::HasIfma() {
#if defined(__x86_64__)
	return HAS_IFMA;
#else
	return false;
#endif
}

char *NumberText::WriteUnsigned(uint64_t value, char *out) {
#if defined(__x86_64__)
	if (HAS_IFMA) {
		return Ifma::WriteUnsignedOutOfLine(value, out);
	}
#endif
	return Default::WriteUnsigned(value, out);
}

char *NumberText::WriteSigned(int64_t value, char *out) {
#if defined(__x86_64__)
	if (HAS_IFMA) {
		return Ifma::WriteSignedOutOfLine(value, out);
	}
#endif
	return Default::WriteSigned(value, out);
}

#if DUCKDB_NUMBER_TEXT_SIMD
using WideWriter = NumberText::Mixed;
#else
using WideWriter = NumberText::Portable;
#endif

#if defined(__x86_64__)
DUCKDB_IFMA_TARGET static char *WriteUnsignedIfma(NumberText::Wide value, char *out) {
	return NumberText::WriteUnsignedWith<NumberText::IfmaMixed>(value, out);
}

DUCKDB_IFMA_TARGET static char *WriteSignedIfma(hugeint_t value, char *out) {
	return NumberText::WriteSignedWith<NumberText::IfmaMixed>(value, out);
}
#endif

char *NumberText::WriteUnsigned(uhugeint_t value, char *out) {
#if defined(__x86_64__)
	if (HAS_IFMA) {
		return WriteUnsignedIfma({value.upper, value.lower}, out);
	}
#endif
	return WriteUnsignedWith<WideWriter>({value.upper, value.lower}, out);
}

char *NumberText::WriteSigned(hugeint_t value, char *out) {
#if defined(__x86_64__)
	if (HAS_IFMA) {
		return WriteSignedIfma(value, out);
	}
#endif
	return WriteSignedWith<WideWriter>(value, out);
}

template <class T>
char *NumberText::WriteDecimal(T value, uint8_t width, uint8_t scale, char *out) {
	return WriteDecimalWith<Default>(value, scale, out);
}

template char *NumberText::WriteDecimal<int16_t>(int16_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<int32_t>(int32_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<int64_t>(int64_t value, uint8_t width, uint8_t scale, char *out);
template char *NumberText::WriteDecimal<hugeint_t>(hugeint_t value, uint8_t width, uint8_t scale, char *out);

#if defined(__x86_64__)
template <class FORM, class T>
DUCKDB_IFMA_TARGET static char *WriteFloatIfma(T value, char *out) {
	return number_text_float::WriteFloat<FORM, NumberText::Ifma>(value, out);
}
#endif

template <class FORM, class T>
static char *WriteFloatOf(T value, char *out) {
#if defined(__x86_64__)
	if (HAS_IFMA) {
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
	return fmt::zmij::write_fixed(out, FixedSize(precision), value, precision);
}

char *NumberText::WriteScientific(double value, int precision, char *out) {
	return fmt::zmij::write_scientific(out, PrecisionSize(precision), value, precision);
}

char *NumberText::WriteGeneral(double value, int precision, char *out) {
	return fmt::zmij::write_general(out, PrecisionSize(precision), value, precision);
}

#if defined(__x86_64__)
DUCKDB_IFMA_TARGET char *NumberText::Ifma::WriteUnsignedOutOfLine(uint64_t value, char *out) {
	return WriteUnsigned(value, out);
}

DUCKDB_IFMA_TARGET char *NumberText::Ifma::WriteSignedOutOfLine(int64_t value, char *out) {
	return WriteSigned(value, out);
}
#endif

} // namespace duckdb
