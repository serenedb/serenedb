//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/number_text.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/text_form.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/uhugeint.hpp"
#include "zmij-int-inl.h"

#include <bit>
#include <cstring>
#include <type_traits>

#if defined(__x86_64__)
#define DUCKDB_AVX512_FEATURES                                                                                         \
	"avx512f,avx512cd,avx512bw,avx512dq,avx512vl,avx512vbmi,avx512vbmi2,avx512vpopcntdq,vpclmulqdq,pclmul,bmi,bmi2,lzcnt,"  \
	"popcnt"
#define DUCKDB_AVX512_TARGET      __attribute__((target(DUCKDB_AVX512_FEATURES)))
#define DUCKDB_PRAGMA(...)        _Pragma(#__VA_ARGS__)
#define DUCKDB_EXPAND_PRAGMA(...) DUCKDB_PRAGMA(__VA_ARGS__)
#if defined(__clang__)
#define DUCKDB_AVX512_REGION_BEGIN DUCKDB_EXPAND_PRAGMA(clang attribute push(DUCKDB_AVX512_TARGET, apply_to = function))
#define DUCKDB_AVX512_REGION_END   _Pragma("clang attribute pop")
#else
#define DUCKDB_AVX512_REGION_BEGIN _Pragma("GCC push_options") DUCKDB_EXPAND_PRAGMA(GCC target(DUCKDB_AVX512_FEATURES))
#define DUCKDB_AVX512_REGION_END   _Pragma("GCC pop_options")
#endif
#endif

#define DUCKDB_NUMBER_TEXT_SIMD (ZMIJ_USE_SSE4_1 || ZMIJ_USE_NEON)

namespace duckdb {

namespace number_text_digits {

typedef uint8_t Text16 __attribute__((vector_size(16)));

struct WidePowers {
	unsigned __int128 value[39];
};

constexpr WidePowers MakeWidePowers() {
	WidePowers powers {};
	unsigned __int128 power = 1;
	for (int i = 0; i < 39; i++) {
		powers.value[i] = power;
		power *= 10;
	}
	return powers;
}

constexpr WidePowers WIDE_POWERS = MakeWidePowers();

} // namespace number_text_digits

struct NumberText {
	static constexpr idx_t SLACK = 64;
	static constexpr idx_t SHAPE_SAMPLE = 64;
	static constexpr uint64_t POW10[20] = {1ULL,
	                                       10ULL,
	                                       100ULL,
	                                       1000ULL,
	                                       10000ULL,
	                                       100000ULL,
	                                       1000000ULL,
	                                       10000000ULL,
	                                       100000000ULL,
	                                       1000000000ULL,
	                                       10000000000ULL,
	                                       100000000000ULL,
	                                       1000000000000ULL,
	                                       10000000000000ULL,
	                                       100000000000000ULL,
	                                       1000000000000000ULL,
	                                       10000000000000000ULL,
	                                       100000000000000000ULL,
	                                       1000000000000000000ULL,
	                                       10000000000000000000ULL};
	using Text16 = number_text_digits::Text16;
	using Postgres = TextForm::Postgres;
	using DuckDB = TextForm::DuckDB;
	using Json = TextForm::Json;

	static bool HasIfma() {
		return zmij::detail::has_ifma();
	}

	static inline uint32_t Digits(uint64_t value) {
		return static_cast<uint32_t>(zmij::itoa::count_digits(value, zmij::itoa::static_data));
	}

	template <class T>
	static inline uint64_t Magnitude(T value) {
		if constexpr (std::is_signed<T>::value) {
			return value < 0 ? 0 - static_cast<uint64_t>(value) : static_cast<uint64_t>(value);
		} else {
			return static_cast<uint64_t>(value);
		}
	}

	template <class WRITER>
	struct Signed : WRITER {
		static constexpr bool NON_NEGATIVE = false;
		[[gnu::always_inline]] static inline char *WriteSigned(int64_t value, char *out) {
			*out = '-';
			out += value < 0;
			return WRITER::WriteUnsigned(Magnitude(value), out);
		}
	};

	struct PortableWriter {
		static inline char *WriteUnsigned(uint64_t value, char *out) {
			return zmij::itoa::write_branchy(out, value, zmij::itoa::static_data);
		}
		static inline char *WriteUnsignedExact(uint64_t value, uint32_t digits, char *out) {
			return zmij::itoa::write_exact(out, value, digits, zmij::itoa::static_data);
		}
		static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
			char text[17];
			char *end = WriteUnsignedExact(high, 8, text);
			WriteUnsignedExact(low, 8, end);
			Text16 result;
			memcpy(&result, text, 16);
			return result;
		}
		static inline Text16 SixteenDigits(uint64_t value) {
			return SixteenDigits(value / 100000000, value % 100000000);
		}
		static inline Text16 SixteenDigits(uint64_t high, uint64_t low, int &significant) {
			const Text16 text = SixteenDigits(high, low);
			significant = 16;
			while (significant > 0 && text[significant - 1] == '0') {
				significant--;
			}
			return text;
		}
	};
	using Portable = Signed<PortableWriter>;

#if DUCKDB_NUMBER_TEXT_SIMD
	struct SimdDigits {
		static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
			return Text16(zmij::itoa::digits16(high, low, zmij::itoa::static_data));
		}
		static inline Text16 SixteenDigits(uint64_t value) {
			return SixteenDigits(value / 100000000, value % 100000000);
		}
		static inline Text16 SixteenDigits(uint64_t high, uint64_t low, int &significant) {
			const auto text = zmij::itoa::digits16(high, low, zmij::itoa::static_data);
			significant = zmij::itoa::significant16(text);
			return Text16(text);
		}
		static inline char *WriteUnsignedExact(uint64_t value, uint32_t digits, char *out) {
			return zmij::itoa::write_exact(out, value, digits, zmij::itoa::static_data);
		}
	};

	struct TreeWriter : SimdDigits {
		static inline char *WriteUnsigned(uint64_t value, char *out) {
			return zmij::itoa::write_branchy(out, value, zmij::itoa::static_data);
		}
	};
	using Tree = Signed<TreeWriter>;

	struct VaryingWriter : SimdDigits {
		static inline char *WriteUnsigned(uint64_t value, char *out) {
			return zmij::itoa::write_unsigned(out, value);
		}
	};
	using Varying = Signed<VaryingWriter>;

	using Default = Tree;
#else
	using Varying = Portable;
	using Default = Portable;
#endif

#if ZMIJ_USE_IFMA
	struct IfmaDigits {
		ZMIJ_IFMA_TARGET static inline Text16 SixteenDigits(uint64_t high, uint64_t low) {
			return Text16(zmij::itoa::ifma::digits16(high, low));
		}
		ZMIJ_IFMA_TARGET static inline Text16 SixteenDigits(uint64_t value) {
			return SixteenDigits(value / 100000000, value % 100000000);
		}
		ZMIJ_IFMA_TARGET static inline Text16 SixteenDigits(uint64_t high, uint64_t low, int &significant) {
			const __m128i text = zmij::itoa::ifma::digits16(high, low);
			significant = zmij::itoa::ifma::significant16(text);
			return Text16(text);
		}
	};

	struct IfmaWriter : IfmaDigits {
		ZMIJ_IFMA_TARGET static inline char *WriteUnsigned(uint64_t value, char *out) {
			return zmij::itoa::ifma::write(out, value, zmij::itoa::static_data);
		}
		ZMIJ_IFMA_TARGET static inline char *WriteUnsignedExact(uint64_t value, uint32_t, char *out) {
			return zmij::itoa::ifma::write(out, value, zmij::itoa::static_data);
		}
		static char *WriteUnsignedOutOfLine(uint64_t value, char *out);
	};

	struct Ifma : IfmaWriter {
		static constexpr bool NON_NEGATIVE = false;
		ZMIJ_IFMA_TARGET static inline char *WriteSigned(int64_t value, char *out) {
			*out = '-';
			out += value < 0;
			return WriteUnsigned(Magnitude(value), out);
		}
	};

	struct IfmaVaryingWriter : IfmaDigits {
		ZMIJ_IFMA_TARGET static inline char *WriteUnsigned(uint64_t value, char *out) {
			return zmij::itoa::write_unsigned(out, value);
		}
		ZMIJ_IFMA_TARGET static inline char *WriteUnsignedExact(uint64_t value, uint32_t, char *out) {
			return zmij::itoa::ifma::write_varying(out, value, zmij::itoa::static_data);
		}
	};

	struct IfmaVarying : IfmaVaryingWriter {
		static constexpr bool NON_NEGATIVE = false;
		ZMIJ_IFMA_TARGET static inline char *WriteSigned(int64_t value, char *out) {
			*out = '-';
			out += value < 0;
			return WriteUnsigned(Magnitude(value), out);
		}
	};
#endif

	template <class ARCH>
	struct NonNegative : ARCH {
		static constexpr bool NON_NEGATIVE = true;
		[[gnu::always_inline]] static inline char *WriteSigned(int64_t value, char *out) {
			return ARCH::WriteUnsigned(static_cast<uint64_t>(value), out);
		}
	};

	struct IntegerChoice {
		bool varying;
		bool non_negative;

		void Merge(const IntegerChoice &other) {
			varying = varying || other.varying;
			non_negative = non_negative && other.non_negative;
		}
	};

	template <class T, class VALUE>
	static IntegerChoice ChooseIntegers(idx_t count, VALUE &&value) {
		IntegerChoice choice {false, true};
		if constexpr (std::is_signed<T>::value) {
			for (idx_t i = 0; i < count; i++) {
				if (static_cast<T>(value(i)) < 0) {
					choice.non_negative = false;
					break;
				}
			}
		}
		const idx_t sample = MinValue<idx_t>(count, SHAPE_SAMPLE);
		idx_t changes = 0;
		uint32_t previous = 0;
		uint32_t widest = 0;
		for (idx_t i = 0; i < sample; i++) {
			const uint32_t digits = Digits(Magnitude(static_cast<T>(value(i))));
			changes += i > 0 && digits != previous;
			previous = digits;
			widest = MaxValue(widest, digits);
		}
		choice.varying = changes * 16 > sample && widest > 4;
		return choice;
	}

	template <class T, class FN>
	static auto WithIntegers(const IntegerChoice &choice, FN &&fn) {
		if constexpr (std::is_signed<T>::value) {
			if (choice.non_negative) {
				return WithWriter<true>(choice.varying, fn);
			}
		}
		return WithWriter<false>(choice.varying, fn);
	}

	static char *WriteUnsigned(uint64_t value, char *out);
	static char *WriteSigned(int64_t value, char *out);
	static char *WriteUnsigned(uhugeint_t value, char *out);
	static char *WriteSigned(hugeint_t value, char *out);

	template <class T>
	static char *WriteDecimal(T value, uint8_t width, uint8_t scale, char *out);

	struct Wide {
		uint64_t upper;
		uint64_t lower;
	};

	static inline Wide Magnitude(hugeint_t value) {
		const auto upper = static_cast<uint64_t>(value.upper);
		if (value.upper < 0) {
			return {~upper + (value.lower == 0), 0 - value.lower};
		}
		return {upper, value.lower};
	}

	static inline uint32_t Digits(Wide value) {
		if (value.upper == 0) {
			return Digits(value.lower);
		}
		const auto bits = static_cast<uint32_t>(128 - std::countl_zero(value.upper));
		const uint32_t estimate = (bits * 1233) >> 12;
		const unsigned __int128 wide = static_cast<unsigned __int128>(value.upper) << 64 | value.lower;
		return estimate + (wide >= number_text_digits::WIDE_POWERS.value[estimate]);
	}

	struct DecimalPieces {
		uint64_t top;
		uint64_t middle;
		uint64_t low;
	};

	static constexpr uint64_t FIVE_TO_16 = 152587890625ULL;

	static inline uint64_t DivideByFiveTo16(uint64_t upper, uint64_t lower, uint64_t &remainder) {
#if defined(__x86_64__)
		uint64_t quotient;
		__asm__("divq %4" : "=a"(quotient), "=d"(remainder) : "a"(lower), "d"(upper), "rm"(FIVE_TO_16));
		return quotient;
#else
		const unsigned __int128 wide = static_cast<unsigned __int128>(upper) << 64 | lower;
		remainder = static_cast<uint64_t>(wide % FIVE_TO_16);
		return static_cast<uint64_t>(wide / FIVE_TO_16);
#endif
	}

	static inline DecimalPieces SplitDecimal(Wide value) {
		const uint64_t shifted_upper = value.upper >> 16;
		const uint64_t shifted_lower = value.upper << 48 | value.lower >> 16;
		uint64_t low;
		const uint64_t quotient = DivideByFiveTo16(shifted_upper % FIVE_TO_16, shifted_lower, low);
		const uint64_t rest = (shifted_upper / FIVE_TO_16) << 48 | quotient >> 16;
		const uint64_t top = rest / FIVE_TO_16;
		return {top, (rest - top * FIVE_TO_16) << 16 | (quotient & 0xFFFF), low << 16 | (value.lower & 0xFFFF)};
	}

	template <class ARCH>
	[[gnu::always_inline]] static inline void StoreSixteen(uint64_t value, char *out) {
		const Text16 text = ARCH::SixteenDigits(value);
		memcpy(out, &text, 16);
	}

	[[gnu::always_inline]] static inline char *WriteUnsignedWide(Wide value, char *out) {
		return zmij::itoa::write_unsigned(out, static_cast<unsigned __int128>(value.upper) << 64 | value.lower);
	}

	template <class T>
	static inline uint32_t DecimalSize(T value, uint8_t scale) {
		const uint32_t negative = value < 0;
		const uint32_t digits = Digits(Magnitude(value));
		if (scale == 0) {
			return negative + digits;
		}
		return negative + MaxValue<uint32_t>(digits, uint32_t(scale) + 1) + 1;
	}

	template <class ARCH>
	[[gnu::always_inline]] static inline char *WriteDecimalMagnitude(uint64_t magnitude, uint8_t scale, char *out) {
		if (scale == 0) {
			return ARCH::WriteUnsignedExact(magnitude, Digits(magnitude), out);
		}
		const uint64_t power = POW10[scale];
		const uint64_t integer = magnitude / power;
		out = ARCH::WriteUnsignedExact(integer, Digits(integer), out);
		char *end = ARCH::WriteUnsignedExact(power + magnitude % power, uint32_t(scale) + 1, out);
		*out = '.';
		return end;
	}

	template <class ARCH>
	[[gnu::always_inline]] static inline char *WriteDecimalMagnitude(Wide magnitude, uint8_t scale, char *out) {
		if (magnitude.upper == 0 && scale < 19) {
			return WriteDecimalMagnitude<ARCH>(magnitude.lower, scale, out);
		}
		if (scale == 0) {
			return WriteUnsignedWide(magnitude, out);
		}
		const DecimalPieces pieces = SplitDecimal(magnitude);
		char text[48];
		StoreSixteen<ARCH>(pieces.top, text);
		StoreSixteen<ARCH>(pieces.middle, text + 16);
		StoreSixteen<ARCH>(pieces.low, text + 32);
		const uint32_t digits = MaxValue<uint32_t>(Digits(magnitude), uint32_t(scale) + 1);
		const uint32_t integer = digits - scale;
		const char *start = text + 48 - digits;
		memcpy(out, start, integer);
		out[integer] = '.';
		memcpy(out + integer + 1, start + integer, scale);
		return out + digits + 1;
	}

	template <class ARCH, class T>
	[[gnu::always_inline]] static inline char *WriteDecimalWith(T value, uint8_t scale, char *out) {
		*out = '-';
		out += value < 0;
		return WriteDecimalMagnitude<ARCH>(Magnitude(value), scale, out);
	}

	template <class FORM, class T>
	static char *WriteFloat(T value, char *out);

	static constexpr idx_t FixedSize(int precision) {
		return 330 + static_cast<idx_t>(precision);
	}
	static constexpr idx_t PrecisionSize(int precision) {
		return SLACK + static_cast<idx_t>(precision);
	}
	static char *WriteFixed(double value, int precision, char *out);
	static char *WriteScientific(double value, int precision, char *out);
	static char *WriteGeneral(double value, int precision, char *out);

private:
	template <bool NON_NEGATIVE, class ARCH>
	using Policy = typename std::conditional<NON_NEGATIVE, NonNegative<ARCH>, ARCH>::type;

#if ZMIJ_USE_IFMA
	template <class ARCH, class FN>
	ZMIJ_IFMA_TARGET static auto CallIfma(FN &fn) {
		return fn(ARCH {});
	}
#endif

	template <bool NON_NEGATIVE, class FN>
	static auto WithWriter(bool varying, FN &fn) {
#if ZMIJ_USE_IFMA
		if (HasIfma()) {
			return varying ? CallIfma<Policy<NON_NEGATIVE, IfmaVarying>>(fn) : CallIfma<Policy<NON_NEGATIVE, Ifma>>(fn);
		}
#endif
		return varying ? fn(Policy<NON_NEGATIVE, Varying> {}) : fn(Policy<NON_NEGATIVE, Default> {});
	}
};

template <>
char *NumberText::WriteFloat<NumberText::Postgres, double>(double value, char *out);
template <>
char *NumberText::WriteFloat<NumberText::Postgres, float>(float value, char *out);
template <>
char *NumberText::WriteFloat<NumberText::DuckDB, double>(double value, char *out);
template <>
char *NumberText::WriteFloat<NumberText::DuckDB, float>(float value, char *out);
template <>
char *NumberText::WriteFloat<NumberText::Json, double>(double value, char *out);

} // namespace duckdb
