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

#include <bit>

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! Generic radix partitioning functions
struct RadixPartitioning {
 public:
  //! 4096 partitions ought to be enough to go out-of-core properly
  static constexpr const idx_t MAX_RADIX_BITS = 12;

  //! The number of partitions for a given number of radix bits
  static constexpr idx_t NumberOfPartitions(idx_t radix_bits) {
    return idx_t(1) << radix_bits;
  }

  static idx_t RadixBits(idx_t n) { return std::bit_width(n); }

  //! Inverse of NumberOfPartitions, given a number of partitions, get the
  //! number of radix bits
  static idx_t RadixBitsOfPowerOfTwo(idx_t n_partitions) {
    D_ASSERT(std::has_single_bit(n_partitions));
    return RadixBits(n_partitions) - 1;
  }

  //! Radix bits begin after uint16_t because these bits are used as salt in the
  //! aggregate HT
  static constexpr idx_t Shift(idx_t radix_bits) {
    return (sizeof(hash_t) - sizeof(uint16_t)) * 8 - radix_bits;
  }

  //! Mask of the radix bits of the hash
  static constexpr hash_t Mask(idx_t radix_bits) {
    return (hash_t(1 << radix_bits) - 1) << Shift(radix_bits);
  }

  //! Apply the radix mask to a hash and return the partition index
  static inline idx_t ApplyMask(const hash_t hash, idx_t radix_bits) {
    D_ASSERT(radix_bits <= MAX_RADIX_BITS);
    const auto result = (hash & Mask(radix_bits)) >> Shift(radix_bits);
    D_ASSERT(result < NumberOfPartitions(radix_bits));
    return result;
  }
};

}  // namespace duckdb
