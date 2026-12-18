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
#include "iresearch/utils/dispatch.hpp"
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

inline constexpr uint32_t BITPACKING_GROUP_SIZE = 32;
inline constexpr uint32_t GROUP_WINDOWS = BITPACKING_GROUP_SIZE / irs::bitpack::kWindow;

template <bool FRAME, class T, class V>
IRS_FORCE_INLINE void StoreLanes(V v, T *IRS_RESTRICT out, T frame) {
	constexpr size_t COUNT = sizeof(V) / sizeof(v[0]);
	auto values = __builtin_convertvector(v, irs::simd::Vec<T, COUNT>);
	if constexpr (FRAME) {
		values += frame;
	}
	irs::simd::Store(out, values);
}

template <class DECODE>
IRS_FORCE_INLINE void WithFrame(bool frame, DECODE &&decode) {
	if (frame) {
		decode.template operator()<true>();
	} else {
		decode.template operator()<false>();
	}
}

template <uint32_t STRIDE, uint32_t READS, uint32_t BEFORE, class BODY>
IRS_FORCE_INLINE void ForEachWindow(const_data_ptr_t IRS_RESTRICT in, idx_t windows, BODY &&body) {
	constexpr idx_t UNSAFE = (READS + STRIDE - 1) / STRIDE - 1;
	const idx_t safe = windows > UNSAFE ? windows - UNSAFE : 0;
	for (idx_t i = 0; i < safe; i++) {
		body.template operator()<false>(in + i * STRIDE, i);
	}
	if constexpr (UNSAFE != 0) {
		if (safe * STRIDE >= BEFORE) {
			for (idx_t i = safe; i < windows; i++) {
				body.template operator()<true>(in + i * STRIDE, i);
			}
		} else if (safe != windows) {
			uint8_t tail[UNSAFE * STRIDE + READS] = {};
			if (windows - safe == UNSAFE) {
				__builtin_memcpy_inline(tail, in + safe * STRIDE, UNSAFE * STRIDE);
			} else {
				std::memcpy(tail, in + safe * STRIDE, (windows - safe) * STRIDE);
			}
			for (idx_t i = safe; i < windows; i++) {
				body.template operator()<false>(tail + (i - safe) * STRIDE, i);
			}
		}
	}
}

template <uint32_t WIDTH, class T>
IRS_FORCE_INLINE void UnpackWindowExact(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, T frame) {
	[&]<uint32_t... K>(std::integer_sequence<uint32_t, K...>) IRS_FORCE_INLINE {
		((out[K] = static_cast<T>(static_cast<T>(irs::bitpack::ExtractWindowValue<WIDTH, K>(in)) + frame)), ...);
	}(std::make_integer_sequence<uint32_t, irs::bitpack::kWindow> {});
}

template <uint32_t WIDTH, class T>
inline constexpr bool SUB_BYTES =
    irs::bitpack::kSubBytes<WIDTH> && (sizeof(T) == sizeof(uint8_t) || (sizeof(T) == sizeof(uint16_t) && WIDTH != 2));

template <uint32_t WIDTH>
inline constexpr bool WIDE_LANES_FIT =
    irs::bitpack::kLanesFit<WIDTH, uint64_t> && irs::bitpack::kLanesFit<WIDTH, uint64_t, irs::bitpack::kWindow / 2>;

template <uint32_t WIDTH, class T>
void UnpackBuffer(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, idx_t groups, T frame) {
	namespace bp = irs::bitpack;
	constexpr uint32_t window = bp::kWindow;
	const idx_t windows = groups * GROUP_WINDOWS;
	if constexpr (WIDTH == 0) {
		std::fill_n(out, windows * window, frame);
	} else if constexpr (WIDTH == 8 * sizeof(T)) {
		std::memcpy(out, in, windows * window * sizeof(T));
		if (frame) {
			for (idx_t i = 0; i < windows * window; i++) {
				out[i] = static_cast<T>(out[i] + frame);
			}
		}
	} else if constexpr (SUB_BYTES<WIDTH, T>) {
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			for (idx_t g = 0; g < groups; g++) {
				StoreLanes<FRAME>(bp::UnpackSubBytes<WIDTH>(in + g * BITPACKING_GROUP_SIZE * WIDTH / 8),
				                  out + g * BITPACKING_GROUP_SIZE, frame);
			}
		});
	} else if constexpr (sizeof(T) <= sizeof(uint16_t)) {
		constexpr uint32_t count = bp::kLaneCount<uint16_t>;
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			ForEachWindow<count * WIDTH / 8, bp::kLanesReads<WIDTH, uint16_t>, bp::kLanesTailBefore<WIDTH, uint16_t>>(
			    in, windows * window / count, [&]<bool TAIL>(const_data_ptr_t lanes, idx_t i) IRS_FORCE_INLINE {
				    StoreLanes<FRAME>(bp::UnpackLanes<WIDTH, uint16_t, 0, TAIL>(lanes), out + i * count, frame);
			    });
		});
	} else if constexpr (WIDTH <= bp::kMaxWindowBits) {
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			ForEachWindow<WIDTH, bp::kWindowReads<WIDTH>, bp::kWindowTailBefore<WIDTH>>(
			    in, windows, [&]<bool TAIL>(const_data_ptr_t lanes, idx_t i) IRS_FORCE_INLINE {
				    StoreLanes<FRAME>(bp::UnpackWindow<WIDTH, TAIL>(lanes), out + i * window, frame);
			    });
		});
	} else if constexpr (WIDE_LANES_FIT<WIDTH>) {
		constexpr uint32_t half = window / 2;
		constexpr uint32_t reads = std::max(bp::kLanesReads<WIDTH, uint64_t>, bp::kLanesReads<WIDTH, uint64_t, half>);
		constexpr uint32_t before =
		    std::max(bp::kLanesTailBefore<WIDTH, uint64_t>, bp::kLanesTailBefore<WIDTH, uint64_t, half>);
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			ForEachWindow<WIDTH, reads, before>(
			    in, windows, [&]<bool TAIL>(const_data_ptr_t lanes, idx_t i) IRS_FORCE_INLINE {
				    StoreLanes<FRAME>(bp::UnpackLanes<WIDTH, uint64_t, 0, TAIL>(lanes), out + i * window, frame);
				    StoreLanes<FRAME>(bp::UnpackLanes<WIDTH, uint64_t, half, TAIL>(lanes), out + i * window + half,
				                      frame);
			    });
		});
	} else {
		constexpr uint32_t half = window / 2;
		WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
			ForEachWindow<WIDTH, bp::kWordsReads<WIDTH>, 0>(
			    in, windows, [&]<bool TAIL>(const_data_ptr_t words, idx_t i) IRS_FORCE_INLINE {
				    if constexpr (TAIL) {
					    UnpackWindowExact<WIDTH>(words, out + i * window, frame);
				    } else {
					    StoreLanes<FRAME>(bp::UnpackWords<WIDTH, 0>(words), out + i * window, frame);
					    StoreLanes<FRAME>(bp::UnpackWords<WIDTH, half>(words), out + i * window + half, frame);
				    }
			    });
		});
	}
}

#if defined(__x86_64__)
template <uint32_t WIDTH>
void UnpackBufferPdep(const_data_ptr_t IRS_RESTRICT in, uint8_t *IRS_RESTRICT out, idx_t groups, uint8_t frame) {
	constexpr idx_t READS = sizeof(uint64_t);
	constexpr idx_t UNSAFE = (READS + WIDTH - 1) / WIDTH - 1;
	const idx_t windows = groups * GROUP_WINDOWS;
	const idx_t safe = windows > UNSAFE ? windows - UNSAFE : 0;
	for (idx_t i = 0; i < safe; i++) {
		const auto values = irs::bitpack::DepositByteWindow<WIDTH>(in + i * WIDTH);
		std::memcpy(out + i * irs::bitpack::kWindow, &values, sizeof(values));
	}
	for (idx_t i = safe; i < windows; i++) {
		uint8_t tail[READS] = {};
		std::memcpy(tail, in + i * WIDTH, WIDTH);
		const auto values = irs::bitpack::DepositByteWindow<WIDTH>(tail);
		std::memcpy(out + i * irs::bitpack::kWindow, &values, sizeof(values));
	}
	if (frame != 0) {
		for (idx_t i = 0; i < windows * irs::bitpack::kWindow; i++) {
			out[i] = static_cast<uint8_t>(out[i] + frame);
		}
	}
}

template <uint32_t WIDTH, class T>
using WideLane = std::conditional_t<
    (WIDTH < 8), uint8_t,
    std::conditional_t<(sizeof(T) == sizeof(uint16_t) || (sizeof(T) == sizeof(uint64_t) && WIDTH < 16)), uint16_t,
                       std::conditional_t<(WIDTH < 32), uint32_t, uint64_t>>>;

template <uint32_t VALUES, bool FRAME, class V, class T>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 void StoreWide(const V &lanes, T *IRS_RESTRICT out, T frame) {
	constexpr uint32_t PART = std::min<uint32_t>(VALUES, irs::bitpack::kWideBytes / sizeof(T));
	const auto store = [&]<uint32_t P>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
		const auto part = [&]<uint32_t... J>(std::integer_sequence<uint32_t, J...>)
		                      IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
			                      return __builtin_shufflevector(lanes, lanes, (P * PART + J)...);
		                      }(std::make_integer_sequence<uint32_t, PART> {});
		auto values = __builtin_convertvector(part, irs::simd::Vec<T, PART>);
		if constexpr (FRAME) {
			values += frame;
		}
		irs::simd::Store(out + P * PART, values);
	};
	[&]<uint32_t... P>(std::integer_sequence<uint32_t, P...>) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
		(store.template operator()<P>(), ...);
	}(std::make_integer_sequence<uint32_t, VALUES / PART> {});
}

template <uint32_t WIDTH, class T>
IRS_TARGET_AVX512_VBMI2 void UnpackBufferWide(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, idx_t groups,
                                              T frame) {
	using L = WideLane<WIDTH, T>;
	constexpr uint32_t COUNT = irs::bitpack::kLaneCount<L, irs::bitpack::kWideBytes>;
	constexpr uint32_t STEP = COUNT * WIDTH / 8;
	const idx_t values = groups * BITPACKING_GROUP_SIZE;
	const idx_t steps = values / COUNT;
	const auto decode = [&]<bool FRAME>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
		for (idx_t i = 0; i < steps; i++) {
			StoreWide<COUNT, FRAME>(irs::bitpack::UnpackWideLanes<WIDTH, L>(in + i * STEP), out + i * COUNT, frame);
		}
		if constexpr (COUNT > BITPACKING_GROUP_SIZE) {
			if (values % COUNT != 0) {
				StoreWide<BITPACKING_GROUP_SIZE, FRAME>(
				    irs::bitpack::UnpackWideLanes<WIDTH, L, BITPACKING_GROUP_SIZE>(in + steps * STEP),
				    out + steps * COUNT, frame);
			}
		}
	};
	if (frame != 0) {
		decode.template operator()<true>();
	} else {
		decode.template operator()<false>();
	}
}
#endif

enum class UnpackLevel : uint8_t { BASELINE, PDEP, AVX512 };

template <class T>
using UnpackKernel = void (*)(const_data_ptr_t, T *, idx_t, T);

template <class T, UnpackLevel LEVEL, uint32_t WIDTH>
consteval UnpackKernel<T> UnpackKernelOf() {
#if defined(__x86_64__)
	constexpr bool PACKED = 0 < WIDTH && WIDTH < 8 * sizeof(T);
	if constexpr (LEVEL == UnpackLevel::AVX512 && PACKED && WIDTH != irs::bitpack::kMaxWindowBits) {
		return &UnpackBufferWide<WIDTH, T>;
	} else if constexpr (LEVEL == UnpackLevel::PDEP && PACKED && std::is_same_v<T, uint8_t> &&
	                     !irs::bitpack::kSubBytes<WIDTH>) {
		return &UnpackBufferPdep<WIDTH>;
	}
#endif
	return &UnpackBuffer<WIDTH, T>;
}

template <class T, UnpackLevel LEVEL>
inline constexpr auto UNPACK_KERNELS_OF = []<uint32_t... WIDTH>(std::integer_sequence<uint32_t, WIDTH...>) {
	return std::array<UnpackKernel<T>, sizeof...(WIDTH)> {UnpackKernelOf<T, LEVEL, WIDTH>()...};
}(std::make_integer_sequence<uint32_t, 8 * sizeof(T) + 1> {});

template <class T>
inline const UnpackKernel<T> *const UNPACK_KERNELS =
    irs::HasAvx512Vbmi2() ? UNPACK_KERNELS_OF<T, UnpackLevel::AVX512>.data()
    : irs::HasFastPdep()  ? UNPACK_KERNELS_OF<T, UnpackLevel::PDEP>.data()
                          : UNPACK_KERNELS_OF<T, UnpackLevel::BASELINE>.data();

template <uint32_t WIDTH, class T>
void PackBuffer(const T *IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, idx_t groups) {
	if constexpr (WIDTH == 8 * sizeof(T)) {
		std::memcpy(out, in, groups * BITPACKING_GROUP_SIZE * sizeof(T));
	} else if constexpr (WIDTH != 0) {
		constexpr idx_t UNSAFE = (irs::bitpack::kPackWindowWrites<WIDTH> + WIDTH - 1) / WIDTH - 1;
		const idx_t windows = groups * GROUP_WINDOWS;
		const idx_t safe = windows > UNSAFE ? windows - UNSAFE : 0;
		idx_t i = 0;
		for (; i < safe; i++) {
			irs::bitpack::PackWindow<WIDTH, T, false>(in + i * irs::bitpack::kWindow, out + i * WIDTH);
		}
		for (; i < windows; i++) {
			irs::bitpack::PackWindow<WIDTH>(in + i * irs::bitpack::kWindow, out + i * WIDTH);
		}
	}
}

template <class T>
void CheckWidth(uint32_t width) {
	static_assert(std::is_integral_v<T> && !std::is_same_v<T, bool>, "Unsupported type for bitpacking");
	if (width > 8 * sizeof(T)) {
		throw InternalException("Invalid bit width for bitpacking");
	}
}

template <class T>
void Pack(const T *IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, uint32_t width, idx_t groups) {
	using U = std::make_unsigned_t<T>;
	CheckWidth<T>(width);
	irs::Resolve<irs::ByteAxis<8 * sizeof(T) + 1>>(width, [&]<uint32_t WIDTH>() IRS_FORCE_INLINE {
		PackBuffer<WIDTH>(reinterpret_cast<const U *>(in), out, groups);
	});
}

template <class T>
void Unpack(const_data_ptr_t IRS_RESTRICT in, T *IRS_RESTRICT out, uint32_t width, idx_t groups, T frame) {
	using U = std::make_unsigned_t<T>;
	CheckWidth<T>(width);
	UNPACK_KERNELS<U>[width](in, reinterpret_cast<U *>(out), groups, static_cast<U>(frame));
}

template <class T>
void UnpackValues(const_data_ptr_t IRS_RESTRICT in, uint32_t bit, T *IRS_RESTRICT out, idx_t count, uint32_t width) {
	static_assert(std::is_unsigned_v<T>);
	CheckWidth<T>(width);
	if (width == 0) {
		std::fill_n(out, count, T(0));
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
		out[head] = static_cast<T>(value & mask);
	}
	const auto *from = in + (bit + head * width) / 8;
	const auto kernel = UNPACK_KERNELS<T>[width];
	const idx_t groups = (count - head) / BITPACKING_GROUP_SIZE;
	kernel(from, out + head, groups, T(0));
	const idx_t tail = (count - head) % BITPACKING_GROUP_SIZE;
	if (tail != 0) {
		const idx_t group_bytes = BITPACKING_GROUP_SIZE * width / 8;
		const idx_t tail_bytes = (tail * width + 7) / 8;
		uint8_t packed[BITPACKING_GROUP_SIZE * sizeof(T)];
		T values[BITPACKING_GROUP_SIZE];
		std::memcpy(packed, from + groups * group_bytes, tail_bytes);
		std::memset(packed + tail_bytes, 0, group_bytes - tail_bytes);
		kernel(packed, values, 1, T(0));
		std::memcpy(out + head + groups * BITPACKING_GROUP_SIZE, values, tail * sizeof(T));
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
		bitpacking::Pack<T>(src, dst, width, count / BITPACKING_ALGORITHM_GROUP_SIZE);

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
		bitpacking::Unpack<T>(src, reinterpret_cast<T *>(dst), width,
		                      RoundUpToAlgorithmGroupSize(count) / BITPACKING_ALGORITHM_GROUP_SIZE, frame);
	}

	template <class T>
	inline static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src, idx_t count, bitpacking_width_t width,
	                                bool skip_sign_extension = false) {
		UnPackBufferWithFrame<T>(dst, src, count, width, T(0));
		if (NumericLimits<T>::IsSigned() && !skip_sign_extension && width > 0 && width < sizeof(T) * 8) {
			SignExtend<T>(dst, width, RoundUpToAlgorithmGroupSize(count));
		}
	}

	// Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
	template <class T>
	inline static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src, bitpacking_width_t width,
	                               bool skip_sign_extension = false) {
		UnPackBuffer<T>(dst, src, BITPACKING_ALGORITHM_GROUP_SIZE, width, skip_sign_extension);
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
