//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bitpacking.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/utils/bitpack.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

namespace duckdb {
namespace bitpacking {

template <bool FRAME, class T, uint32_t LANES, uint32_t COUNT>
IRS_FORCE_INLINE void StoreLanes(const irs::simd::Vec<T, LANES> &lanes, T *IRS_RESTRICT out, T frame) {
	irs::simd::Vec<T, LANES> values = lanes;
	if constexpr (FRAME) {
		values += frame;
	}
	std::memcpy(out, &values, COUNT * sizeof(T));
}

constexpr idx_t StepsTouched(idx_t bytes, idx_t step) {
	return (bytes + step - 1) / step;
}

template <uint32_t VECTORS>
inline constexpr int UNROLLED = VECTORS < 4 ? 4 / VECTORS : 1;

template <uint32_t WIDTH, class T, bool FRAME, irs::bitpack::Reads READS, uint32_t VALUES>
IRS_FORCE_INLINE void UnpackStep(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, T frame) {
	irs::bitpack::UnpackStep<WIDTH, T, READS, VALUES>(in, [&]<uint32_t FIRST>(const auto &lanes) IRS_FORCE_INLINE {
		constexpr uint32_t LANES = sizeof(lanes) / sizeof(T);
		StoreLanes<FRAME, T, LANES, std::min(LANES, VALUES - FIRST)>(lanes, out + FIRST, frame);
	});
}

template <uint32_t WIDTH, class T, bool FRAME>
IRS_FORCE_INLINE void UnpackWindows(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, idx_t from, idx_t count,
                                    T frame) {
	constexpr uint32_t WINDOW = irs::bitpack::kWindow;
	for (idx_t i = from / WINDOW; i < count / WINDOW; i++) {
		UnpackStep<WIDTH, T, FRAME, irs::bitpack::Reads::kOwn, WINDOW>(in + i * WIDTH, out + i * WINDOW, frame);
	}
}

template <class F>
IRS_FORCE_INLINE void WithFrame(bool frame, F &&unpack) {
	if (frame) {
		unpack.template operator()<true>();
	} else {
		unpack.template operator()<false>();
	}
}

template <uint32_t WIDTH, class T>
void UnpackBuffer(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, idx_t count, T frame) {
	namespace bp = irs::bitpack;
	if constexpr (WIDTH == 0) {
		std::fill_n(out, count, frame);
	} else if constexpr (WIDTH == 8 * sizeof(T)) {
		std::memcpy(out, in, count * sizeof(T));
		if (frame) {
			for (idx_t i = 0; i < count; i++) {
				out[i] = static_cast<T>(out[i] + frame);
			}
		}
	} else {
		constexpr idx_t VALUES = bp::kGroup;
		constexpr idx_t BYTES = VALUES * WIDTH / 8;
		constexpr auto REACH = bp::ReachOf<WIDTH, T, bp::Reads::kAround>();
		constexpr idx_t FRONT = StepsTouched(REACH.before, BYTES);
		constexpr idx_t BACK = StepsTouched(REACH.past, BYTES);
		const idx_t groups = count / VALUES;
		const idx_t around = groups - std::min(groups, BACK);
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			const auto unpack = [&]<bp::Reads READS>(idx_t i) IRS_FORCE_INLINE {
				UnpackStep<WIDTH, T, FRAME, READS, VALUES>(in + i * BYTES, out + i * VALUES, frame);
			};
			idx_t i = 0;
			if constexpr (FRONT != 0) {
				for (; i < std::min(groups, FRONT); i++) {
					unpack.template operator()<bp::Reads::kOwn>(i);
				}
			}
#pragma clang loop unroll_count(UNROLLED<bp::kGroup / bp::kLaneCount<T>>)
			for (; i < around; i++) {
				unpack.template operator()<bp::Reads::kAround>(i);
			}
			if constexpr (BACK != 0) {
				for (; i < groups; i++) {
					unpack.template operator()<bp::Reads::kOwn>(i);
				}
			}
			UnpackWindows<WIDTH, T, FRAME>(in, out, groups * VALUES, count, frame);
		});
	}
}

template <uint32_t WIDTH, class T>
void UnpackGroup(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out) {
	constexpr uint32_t VALUES = irs::bitpack::kGroup;
	if constexpr (WIDTH == 0) {
		std::fill_n(out, VALUES, T(0));
	} else if constexpr (WIDTH == 8 * sizeof(T)) {
		__builtin_memcpy_inline(out, in, VALUES * sizeof(T));
	} else {
		UnpackStep<WIDTH, T, false, irs::bitpack::Reads::kOwn, VALUES>(in, out, T(0));
	}
}

template <uint32_t WIDTH, class T>
void PackBuffer(const T *IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, idx_t count) {
	namespace bp = irs::bitpack;
	if constexpr (WIDTH == 8 * sizeof(T)) {
		std::memcpy(out, in, count * sizeof(T));
	} else if constexpr (WIDTH != 0) {
		constexpr idx_t VALUES = bp::kGroup;
		constexpr idx_t BYTES = VALUES * WIDTH / 8;
		constexpr idx_t BACK = StepsTouched(bp::kPackPast<WIDTH>, BYTES);
		const idx_t groups = count / VALUES;
		idx_t i = 0;
#pragma clang loop unroll_count(UNROLLED<bp::kGroup / bp::kPackValues<WIDTH>>)
		for (; i < groups - std::min(groups, BACK); i++) {
			bp::PackGroup<WIDTH, T, false>(in + i * VALUES, out + i * BYTES);
		}
		if constexpr (BACK != 0) {
			for (; i < groups; i++) {
				bp::PackGroup<WIDTH, T, true>(in + i * VALUES, out + i * BYTES);
			}
		}
	}
}

#if defined(__x86_64__)
template <uint32_t WIDTH, class T, bool FRAME, bool OWN, uint32_t VALUES>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 void UnpackStepWide(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out,
                                                             T frame) {
	using Lanes = irs::bitpack::WideLanes<T>;
	irs::bitpack::UnpackWideStep<WIDTH, T, VALUES, OWN>(
	    in, [&]<uint32_t FIRST>(const Lanes &lanes) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
		    constexpr uint32_t LANES = sizeof(lanes) / sizeof(T);
		    StoreLanes<FRAME, T, LANES, std::min(LANES, VALUES - FIRST)>(lanes, out + FIRST, frame);
	    });
}

template <uint32_t WIDTH, class T>
IRS_TARGET_AVX512_VBMI2 void UnpackGroupWide(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out) {
	UnpackStepWide<WIDTH, T, false, true, irs::bitpack::kGroup>(in, out, T(0));
}

template <uint32_t WIDTH, class T>
IRS_TARGET_AVX512_VBMI2 void UnpackBufferWide(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, idx_t count,
                                              T frame) {
	namespace bp = irs::bitpack;
	constexpr uint32_t VALUES = bp::kWideStep<T>;
	constexpr idx_t BYTES = VALUES * WIDTH / 8;
	constexpr idx_t EXACT = StepsTouched(bp::kWidePast<WIDTH, T, VALUES>, BYTES);
	const idx_t steps = count / VALUES;
	const auto unpack = [&]<bool FRAME>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
		idx_t i = 0;
#pragma clang loop unroll_count(UNROLLED<bp::kWideStep<T> / bp::kLaneCount<T, bp::kWideBytes>>)
		for (; i < steps - std::min(steps, EXACT); i++) {
			UnpackStepWide<WIDTH, T, FRAME, false, VALUES>(in + i * BYTES, out + i * VALUES, frame);
		}
		if constexpr (EXACT != 0) {
			for (; i < steps; i++) {
				UnpackStepWide<WIDTH, T, FRAME, true, VALUES>(in + i * BYTES, out + i * VALUES, frame);
			}
		}
		idx_t done = steps * VALUES;
		if constexpr (VALUES > bp::kGroup) {
			if (count - done >= bp::kGroup) {
				UnpackStepWide<WIDTH, T, FRAME, true, bp::kGroup>(in + steps * BYTES, out + done, frame);
				done += bp::kGroup;
			}
		}
		UnpackWindows<WIDTH, T, FRAME>(in, out, done, count, frame);
	};
	if (frame != 0) {
		unpack.template operator()<true>();
	} else {
		unpack.template operator()<false>();
	}
}

template <uint32_t WIDTH, class T>
IRS_TARGET_AVX512_VBMI2 void PackBufferWide(const T *IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, idx_t count) {
	namespace bp = irs::bitpack;
	constexpr uint32_t LANES = bp::kPackWideValues<WIDTH>;
	constexpr uint32_t VALUES = std::max(bp::kGroup, LANES);
	constexpr idx_t BYTES = VALUES * WIDTH / 8;
	const idx_t steps = count / VALUES;
#pragma clang loop unroll_count(UNROLLED<std::max(1U, bp::kGroup / bp::kPackWideValues<WIDTH>)>)
	for (idx_t i = 0; i < steps; i++) {
		[&]<uint32_t... V>(std::integer_sequence<uint32_t, V...>) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
			(bp::PackWideStep<WIDTH, T>(in + i * VALUES + V * LANES, out + i * BYTES + V * LANES * WIDTH / 8), ...);
		}(std::make_integer_sequence<uint32_t, VALUES / LANES> {});
	}
	if constexpr (VALUES > bp::kGroup) {
		if (count % VALUES != 0) {
			bp::PackGroup<WIDTH, T, true>(in + steps * VALUES, out + steps * BYTES);
		}
	}
}
#endif

template <class T>
struct Kernels {
	void (*unpack)(const_data_ptr_t, T *, idx_t, T);
	void (*unpack_group)(const_data_ptr_t, T *);
	void (*pack)(const T *, data_ptr_t, idx_t);
};

template <class T, bool AVX512, uint32_t WIDTH>
consteval Kernels<T> KernelsOf() {
#if defined(__x86_64__)
	if constexpr (AVX512 && 0 < WIDTH && WIDTH < 8 * sizeof(T)) {
		return {&UnpackBufferWide<WIDTH, T>, &UnpackGroupWide<WIDTH, T>, &PackBufferWide<WIDTH, T>};
	}
#endif
	return {&UnpackBuffer<WIDTH, T>, &UnpackGroup<WIDTH, T>, &PackBuffer<WIDTH, T>};
}

template <class T, bool AVX512>
inline constexpr auto KERNELS_OF = []<uint32_t... WIDTH>(std::integer_sequence<uint32_t, WIDTH...>) {
	return std::array<Kernels<T>, sizeof...(WIDTH)> {KernelsOf<T, AVX512, WIDTH>()...};
}(std::make_integer_sequence<uint32_t, 8 * sizeof(T) + 1> {});

template <class T>
inline const Kernels<T> *const KERNELS =
    irs::HasAvx512Vbmi2() ? KERNELS_OF<T, true>.data() : KERNELS_OF<T, false>.data();

template <class T>
void CheckWidth(uint32_t width) {
	static_assert(std::is_integral_v<T> && !std::is_same_v<T, bool>, "Unsupported type for bitpacking");
	if (width > 8 * sizeof(T)) {
		throw InternalException("Invalid bit width for bitpacking");
	}
}

template <class T>
void Pack(const T *IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, uint32_t width, idx_t count) {
	using U = std::make_unsigned_t<T>;
	CheckWidth<T>(width);
	D_ASSERT(count % irs::bitpack::kGroup == 0);
	KERNELS<U>[width].pack(reinterpret_cast<const U *>(in), out, count);
}

template <class T>
void Unpack(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, uint32_t width, idx_t count, T frame) {
	using U = std::make_unsigned_t<T>;
	CheckWidth<T>(width);
	D_ASSERT(count % irs::bitpack::kWindow == 0);
	KERNELS<U>[width].unpack(in, reinterpret_cast<U *>(out), count, static_cast<U>(frame));
}

template <class T>
void UnpackOneGroup(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, uint32_t width) {
	using U = std::make_unsigned_t<T>;
	CheckWidth<T>(width);
	KERNELS<U>[width].unpack_group(in, reinterpret_cast<U *>(out));
}

template <class T>
void UnpackValues(const_data_ptr_t IRS_RESTRICT in, uint32_t bit, T *IRS_RESTRICT out, idx_t count, uint32_t width,
                  T frame = 0) {
	static_assert(std::is_unsigned_v<T>);
	CheckWidth<T>(width);
	if (width == 0) {
		std::fill_n(out, count, frame);
		return;
	}
	const idx_t bytes = (bit + count * width + 7) / 8;
	const uint64_t mask = width == 64 ? ~uint64_t(0) : (uint64_t(1) << width) - 1;
	idx_t head = 0;
	for (; head < count && (bit + head * width) % 8 != 0; head++) {
		const idx_t first = (bit + head * width) / 8;
		const uint32_t shift = (bit + head * width) % 8;
		uint64_t low = 0;
		std::memcpy(&low, in + first, std::min<idx_t>(sizeof(low), bytes - first));
		uint64_t value = low >> shift;
		if (shift + width > 64) {
			value |= uint64_t(in[first + sizeof(low)]) << (64 - shift);
		}
		out[head] = static_cast<T>((value & mask) + frame);
	}
	constexpr idx_t STEP = irs::bitpack::kWindow;
	const auto *from = in + (bit + head * width) / 8;
	const auto kernel = KERNELS<T>[width].unpack;
	const idx_t tail = (count - head) % STEP;
	const idx_t body = count - head - tail;
	kernel(from, out + head, body, frame);
	if (tail != 0) {
		uint8_t packed[STEP * sizeof(T)] = {};
		T values[STEP];
		std::memcpy(packed, from + body * width / 8, (tail * width + 7) / 8);
		kernel(packed, values, STEP, frame);
		std::memcpy(out + head + body, values, tail * sizeof(T));
	}
}

} // namespace bitpacking

using bitpacking_width_t = uint8_t;

class BitpackingPrimitives {
public:
	static constexpr const idx_t BITPACKING_ALGORITHM_GROUP_SIZE = 32;
	static constexpr const idx_t BITPACKING_HEADER_SIZE = sizeof(uint64_t);
	static constexpr const bool BYTE_ALIGNED = false;

	// To ensure enough data is available, use GetRequiredSize() to determine the correct size for dst buffer
	template <class T, bool ASSUME_INPUT_ALIGNED = false>
	inline static void PackBuffer(data_ptr_t dst, T *src, idx_t count, bitpacking_width_t width) {
		idx_t misaligned_count = 0;
		if constexpr (ASSUME_INPUT_ALIGNED) {
			D_ASSERT(count % BITPACKING_ALGORITHM_GROUP_SIZE == 0);
		} else {
			misaligned_count = count % BITPACKING_ALGORITHM_GROUP_SIZE;
			count -= misaligned_count;
		}
		bitpacking::Pack<T>(src, dst, width, count);

		// The input is not aligned to BITPACKING_ALGORITHM_GROUP_SIZE.
		// Copy the unaligned count into a zero-initialized temporary group, and pack it.
		if (misaligned_count) {
			T tmp_buffer[BITPACKING_ALGORITHM_GROUP_SIZE] = {0};
			memcpy(tmp_buffer, src + count, misaligned_count * sizeof(T));
			PackBuffer<T, true>(dst + (count * width) / 8, tmp_buffer, BITPACKING_ALGORITHM_GROUP_SIZE, width);
		}
	}

	template <class T>
	inline static void UnPackBufferWithFrame(data_ptr_t dst, const_data_ptr_t src, idx_t count,
	                                         bitpacking_width_t width, T frame) {
		bitpacking::Unpack<T>(src, reinterpret_cast<T *>(dst), width, RoundUpToAlgorithmGroupSize(count), frame);
	}

	template <class T>
	inline static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src, idx_t count, bitpacking_width_t width,
	                                bool skip_sign_extension = false) {
		UnPackBufferWithFrame<T>(dst, src, count, width, T(0));
		if (NeedsSignExtension<T>(width, skip_sign_extension)) {
			SignExtend<T>(dst, width, RoundUpToAlgorithmGroupSize(count));
		}
	}

	// Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
	template <class T>
	inline static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src, bitpacking_width_t width,
	                               bool skip_sign_extension = false) {
		bitpacking::UnpackOneGroup<T>(src, reinterpret_cast<T *>(dst), width);
		if (NeedsSignExtension<T>(width, skip_sign_extension)) {
			SignExtend<T>(dst, width, BITPACKING_ALGORITHM_GROUP_SIZE);
		}
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T value) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(value, value);
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T *values, idx_t count) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(values, count);
	}

	// Calculates the minimum required number of bits per value that can store all values,
	// given a predetermined minimum and maximum value of the buffer
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T minimum, T maximum) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(minimum, maximum);
	}

	inline static idx_t GetRequiredSize(idx_t count, bitpacking_width_t width) {
		count = RoundUpToAlgorithmGroupSize(count);
		return ((count * width) / 8);
	}

	template <class T>
	inline static T RoundUpToAlgorithmGroupSize(T num_to_round) {
		int remainder = num_to_round % BITPACKING_ALGORITHM_GROUP_SIZE;
		if (remainder == 0) {
			return num_to_round;
		}

		return num_to_round + BITPACKING_ALGORITHM_GROUP_SIZE - NumericCast<idx_t>(remainder);
	}

private:
	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T *values, idx_t count) {
		T min_value = values[0];
		T max_value = values[0];

		for (idx_t i = 1; i < count; i++) {
			if (values[i] > max_value) {
				max_value = values[i];
			}

			if (is_signed) {
				if (values[i] < min_value) {
					min_value = values[i];
				}
			}
		}

		return FindMinimumBitWidth<T, is_signed, round_to_next_byte>(min_value, max_value);
	}

	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T min_value, T max_value) {
		bitpacking_width_t bitwidth;
		T value;

		if (is_signed) {
			if (min_value == NumericLimits<T>::Minimum()) {
				// handle special case of the minimal value, as it cannot be negated like all other values.
				return sizeof(T) * 8;
			} else {
				value = MaxValue((T)-min_value, max_value);
			}
		} else {
			value = max_value;
		}

		if (value == 0) {
			return 0;
		}

		if (is_signed) {
			bitwidth = 1;
		} else {
			bitwidth = 0;
		}

		while (value) {
			bitwidth++;
			value >>= 1;
		}

		bitwidth = GetEffectiveWidth<T>(bitwidth);

		// Assert results are correct
#ifdef DEBUG
		if (bitwidth < sizeof(T) * 8 && bitwidth != 0) {
			if (is_signed) {
				D_ASSERT(max_value <= (T(1) << (bitwidth - 1)) - 1);
				// D_ASSERT(min_value >= (T(-1) * ((T(1) << (bitwidth - 1)) - 1) - 1));
			} else {
				D_ASSERT(max_value <= (T(1) << (bitwidth)) - 1);
			}
		}
#endif
		if (round_to_next_byte) {
			return (bitwidth / 8 + (bitwidth % 8 != 0)) * 8;
		}
		return bitwidth;
	}

	template <class T>
	static constexpr bool NeedsSignExtension(bitpacking_width_t width, bool skip_sign_extension) {
		return NumericLimits<T>::IsSigned() && !skip_sign_extension && width > 0 && width < sizeof(T) * 8;
	}

	// Sign bit extension
	template <class T, class T_U = typename MakeUnsigned<T>::type>
	static void SignExtend(data_ptr_t dst, bitpacking_width_t width, idx_t count) {
		T const mask = UnsafeNumericCast<T>(T_U(1) << (width - 1));
		for (idx_t i = 0; i < count; ++i) {
			T value = Load<T>(dst + i * sizeof(T));
			value = UnsafeNumericCast<T>(T_U(value) & ((T_U(1) << width) - T_U(1)));
			T result = (value ^ mask) - mask;
			Store(result, dst + i * sizeof(T));
		}
	}

	// Prevent compression at widths that are ineffective
	template <class T>
	static bitpacking_width_t GetEffectiveWidth(bitpacking_width_t width) {
		bitpacking_width_t bits_of_type = sizeof(T) * 8;
		bitpacking_width_t type_size = sizeof(T);
		if (width + type_size > bits_of_type) {
			return bits_of_type;
		}
		return width;
	}
};

} // namespace duckdb
