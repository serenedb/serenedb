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
#include <bit>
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
                  T* IRS_RESTRICT out, idx_t count, uint32_t width,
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
  const auto* from = in + (bit + head * width) / 8;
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

}  // namespace bitpacking

using bitpacking_width_t = uint8_t;

class BitpackingPrimitives {
 public:
  static constexpr const idx_t BITPACKING_ALGORITHM_GROUP_SIZE = 32;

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
  static void UnPackBufferWithFrame(data_ptr_t dst, const_data_ptr_t src,
                                    idx_t count, bitpacking_width_t width,
                                    T frame) {
    bitpacking::Unpack<T>(src, reinterpret_cast<T*>(dst), width,
                          RoundUpToAlgorithmGroupSize(count), frame);
  }

  template<typename T>
  static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src, idx_t count,
                           bitpacking_width_t width) {
    UnPackBufferWithFrame<T>(dst, src, count, width, T(0));
  }

  // Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
  template<typename T>
  static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src,
                          bitpacking_width_t width) {
    bitpacking::UnpackOneGroup<T>(src, reinterpret_cast<T*>(dst), width);
  }

  // Calculates the minimum required number of bits per value that can store all
  // values, the full width where a smaller one is ineffective
  template<typename T>
  static bitpacking_width_t MinimumBitWidth(T maximum) {
    static_assert(std::is_unsigned_v<T>);
    constexpr bitpacking_width_t BITS = 8 * sizeof(T);
    const auto width = static_cast<bitpacking_width_t>(std::bit_width(maximum));
    return width + sizeof(T) > BITS ? BITS : width;
  }

  template<typename T>
  static bitpacking_width_t MinimumBitWidth(const T* values, idx_t count) {
    T bits = 0;
    for (idx_t i = 0; i < count; i++) {
      bits |= values[i];
    }
    return MinimumBitWidth(bits);
  }

  static idx_t GetRequiredSize(idx_t count, bitpacking_width_t width) {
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
};

}  // namespace duckdb
