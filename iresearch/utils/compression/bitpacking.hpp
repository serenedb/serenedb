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

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpack.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {
namespace bitpacking {

template<typename T>
struct Kernels {
  void (*unpack)(const_data_ptr_t, T*, idx_t, T);
  void (*unpack_group)(const_data_ptr_t, T*);
  void (*pack)(const T*, data_ptr_t, idx_t);
};

template<typename T>
[[gnu::visibility("hidden")]] extern const Kernels<T>* const KERNELS;

extern template const Kernels<uint8_t>* const KERNELS<uint8_t>;
extern template const Kernels<uint16_t>* const KERNELS<uint16_t>;
extern template const Kernels<uint32_t>* const KERNELS<uint32_t>;
extern template const Kernels<uint64_t>* const KERNELS<uint64_t>;

template<typename T>
void CheckWidth(uint32_t width) {
  static_assert(std::is_integral_v<T> && !std::is_same_v<T, bool>,
                "Unsupported type for bitpacking");
  if (width > 8 * sizeof(T)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Invalid bit width for bitpacking"));
  }
}

template<typename T>
void Pack(const T* IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out, uint32_t width,
          idx_t count) {
  using U = std::make_unsigned_t<T>;
  CheckWidth<T>(width);
  D_ASSERT(count % irs::bitpack::kGroup == 0);
  KERNELS<U>[width].pack(reinterpret_cast<const U*>(in), out, count);
}

template<typename T>
void Unpack(const_data_ptr_t IRS_RESTRICT in, T* IRS_RESTRICT out,
            uint32_t width, idx_t count, T frame) {
  using U = std::make_unsigned_t<T>;
  CheckWidth<T>(width);
  D_ASSERT(count % irs::bitpack::kWindow == 0);
  KERNELS<U>[width].unpack(in, reinterpret_cast<U*>(out), count,
                           static_cast<U>(frame));
}

template<typename T>
void UnpackOneGroup(const_data_ptr_t IRS_RESTRICT in, T* IRS_RESTRICT out,
                    uint32_t width) {
  using U = std::make_unsigned_t<T>;
  CheckWidth<T>(width);
  KERNELS<U>[width].unpack_group(in, reinterpret_cast<U*>(out));
}

template<typename T>
void UnpackValues(const_data_ptr_t IRS_RESTRICT in, uint32_t bit,
                  T* IRS_RESTRICT out, idx_t count, uint32_t width) {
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
  constexpr idx_t STEP = irs::bitpack::kWindow;
  const auto* from = in + (bit + head * width) / 8;
  const auto kernel = KERNELS<T>[width].unpack;
  const idx_t tail = (count - head) % STEP;
  const idx_t body = count - head - tail;
  kernel(from, out + head, body, T(0));
  if (tail != 0) {
    uint8_t packed[STEP * sizeof(T)] = {};
    T values[STEP];
    std::memcpy(packed, from + body * width / 8, (tail * width + 7) / 8);
    kernel(packed, values, STEP, T(0));
    std::memcpy(out + head + body, values, tail * sizeof(T));
  }
}

}  // namespace bitpacking

using bitpacking_width_t = uint8_t;

class BitpackingPrimitives {
 public:
  static constexpr const idx_t BITPACKING_ALGORITHM_GROUP_SIZE = 32;
  static constexpr const idx_t BITPACKING_HEADER_SIZE = sizeof(uint64_t);
  static constexpr const bool BYTE_ALIGNED = false;

  // To ensure enough data is available, use GetRequiredSize() to determine the
  // correct size for dst buffer
  template<typename T, bool ASSUME_INPUT_ALIGNED = false>
  inline static void PackBuffer(data_ptr_t dst, T* src, idx_t count,
                                bitpacking_width_t width) {
    idx_t misaligned_count = 0;
    if constexpr (ASSUME_INPUT_ALIGNED) {
      D_ASSERT(count % BITPACKING_ALGORITHM_GROUP_SIZE == 0);
    } else {
      misaligned_count = count % BITPACKING_ALGORITHM_GROUP_SIZE;
      count -= misaligned_count;
    }
    bitpacking::Pack<T>(src, dst, width, count);

    // The input is not aligned to BITPACKING_ALGORITHM_GROUP_SIZE.
    // Copy the unaligned count into a zero-initialized temporary group, and
    // pack it.
    if (misaligned_count) {
      T tmp_buffer[BITPACKING_ALGORITHM_GROUP_SIZE] = {0};
      memcpy(tmp_buffer, src + count, misaligned_count * sizeof(T));
      PackBuffer<T, true>(dst + (count * width) / 8, tmp_buffer,
                          BITPACKING_ALGORITHM_GROUP_SIZE, width);
    }
  }

  template<typename T>
  inline static void UnPackBufferWithFrame(data_ptr_t dst, const_data_ptr_t src,
                                           idx_t count,
                                           bitpacking_width_t width, T frame) {
    bitpacking::Unpack<T>(src, reinterpret_cast<T*>(dst), width,
                          RoundUpToAlgorithmGroupSize(count), frame);
  }

  template<typename T>
  inline static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src,
                                  idx_t count, bitpacking_width_t width,
                                  bool skip_sign_extension = false) {
    UnPackBufferWithFrame<T>(dst, src, count, width, T(0));
    if (NeedsSignExtension<T>(width, skip_sign_extension)) {
      SignExtend<T>(dst, width, RoundUpToAlgorithmGroupSize(count));
    }
  }

  // Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
  template<typename T>
  inline static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src,
                                 bitpacking_width_t width,
                                 bool skip_sign_extension = false) {
    bitpacking::UnpackOneGroup<T>(src, reinterpret_cast<T*>(dst), width);
    if (NeedsSignExtension<T>(width, skip_sign_extension)) {
      SignExtend<T>(dst, width, BITPACKING_ALGORITHM_GROUP_SIZE);
    }
  }

  // Calculates the minimum required number of bits per value that can store all
  // values
  template<typename T, bool is_signed = NumericLimits<T>::IsSigned()>
  inline static bitpacking_width_t MinimumBitWidth(T value) {
    return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(value, value);
  }

  // Calculates the minimum required number of bits per value that can store all
  // values
  template<typename T, bool is_signed = NumericLimits<T>::IsSigned()>
  inline static bitpacking_width_t MinimumBitWidth(T* values, idx_t count) {
    return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(values, count);
  }

  // Calculates the minimum required number of bits per value that can store all
  // values, given a predetermined minimum and maximum value of the buffer
  template<typename T, bool is_signed = NumericLimits<T>::IsSigned()>
  inline static bitpacking_width_t MinimumBitWidth(T minimum, T maximum) {
    return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(minimum, maximum);
  }

  inline static idx_t GetRequiredSize(idx_t count, bitpacking_width_t width) {
    count = RoundUpToAlgorithmGroupSize(count);
    return ((count * width) / 8);
  }

  template<typename T>
  inline static T RoundUpToAlgorithmGroupSize(T num_to_round) {
    int remainder = num_to_round % BITPACKING_ALGORITHM_GROUP_SIZE;
    if (remainder == 0) {
      return num_to_round;
    }

    return num_to_round + BITPACKING_ALGORITHM_GROUP_SIZE -
           NumericCast<idx_t>(remainder);
  }

 private:
  template<typename T, bool is_signed, bool round_to_next_byte = false>
  static bitpacking_width_t FindMinimumBitWidth(T* values, idx_t count) {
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

    return FindMinimumBitWidth<T, is_signed, round_to_next_byte>(min_value,
                                                                 max_value);
  }

  template<typename T, bool is_signed, bool round_to_next_byte = false>
  static bitpacking_width_t FindMinimumBitWidth(T min_value, T max_value) {
    bitpacking_width_t bitwidth;
    T value;

    if (is_signed) {
      if (min_value == NumericLimits<T>::Minimum()) {
        // handle special case of the minimal value, as it cannot be negated
        // like all other values.
        return sizeof(T) * 8;
      } else {
        value = std::max((T)-min_value, max_value);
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

  template<typename T>
  static constexpr bool NeedsSignExtension(bitpacking_width_t width,
                                           bool skip_sign_extension) {
    return NumericLimits<T>::IsSigned() && !skip_sign_extension && width > 0 &&
           width < sizeof(T) * 8;
  }

  // Sign bit extension
  template<typename T, typename T_U = typename MakeUnsigned<T>::type>
  static void SignExtend(data_ptr_t dst, bitpacking_width_t width,
                         idx_t count) {
    const T mask = UnsafeNumericCast<T>(T_U(1) << (width - 1));
    for (idx_t i = 0; i < count; ++i) {
      T value = Load<T>(dst + i * sizeof(T));
      value = UnsafeNumericCast<T>(T_U(value) & ((T_U(1) << width) - T_U(1)));
      T result = (value ^ mask) - mask;
      Store(result, dst + i * sizeof(T));
    }
  }

  // Prevent compression at widths that are ineffective
  template<typename T>
  static bitpacking_width_t GetEffectiveWidth(bitpacking_width_t width) {
    bitpacking_width_t bits_of_type = sizeof(T) * 8;
    bitpacking_width_t type_size = sizeof(T);
    if (width + type_size > bits_of_type) {
      return bits_of_type;
    }
    return width;
  }
};

}  // namespace duckdb
