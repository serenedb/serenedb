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

#include "iresearch/utils/hash/checksum.hpp"

#include "iresearch/utils/helper.hpp"

namespace duckdb {

hash_t Checksum(uint64_t x) { return x * UINT64_C(0xbf58476d1ce4e5b9); }

// MIT License
// Copyright (c) 2018-2021 Martin Ankerl
// https://github.com/martinus/robin-hood-hashing/blob/3.11.5/LICENSE
hash_t ChecksumRemainder(const void* ptr, size_t len) noexcept {
  static constexpr uint64_t M = UINT64_C(0xc6a4a7935bd1e995);
  static constexpr uint64_t SEED = UINT64_C(0xe17a1465);
  static constexpr unsigned int R = 47;

  const auto* const data64 = static_cast<const uint64_t*>(ptr);
  uint64_t h = SEED ^ (len * M);

  const size_t n_blocks = len / 8;
  for (size_t i = 0; i < n_blocks; ++i) {
    auto k = Load<uint64_t>(reinterpret_cast<const_data_ptr_t>(data64 + i));

    k *= M;
    k ^= k >> R;
    k *= M;

    h ^= k;
    h *= M;
  }

  const auto* const data8 = reinterpret_cast<const uint8_t*>(data64 + n_blocks);
  switch (len & 7U) {
    case 7:
      h ^= static_cast<uint64_t>(data8[6]) << 48U;
      [[fallthrough]];
    case 6:
      h ^= static_cast<uint64_t>(data8[5]) << 40U;
      [[fallthrough]];
    case 5:
      h ^= static_cast<uint64_t>(data8[4]) << 32U;
      [[fallthrough]];
    case 4:
      h ^= static_cast<uint64_t>(data8[3]) << 24U;
      [[fallthrough]];
    case 3:
      h ^= static_cast<uint64_t>(data8[2]) << 16U;
      [[fallthrough]];
    case 2:
      h ^= static_cast<uint64_t>(data8[1]) << 8U;
      [[fallthrough]];
    case 1:
      h ^= static_cast<uint64_t>(data8[0]);
      h *= M;
      [[fallthrough]];
    default:
      break;
  }
  h ^= h >> R;
  h *= M;
  h ^= h >> R;
  return static_cast<hash_t>(h);
}

uint64_t Checksum(const uint8_t* buffer, size_t size) {
  uint64_t result = 5381;
  size_t i;
  // for efficiency, we first checksum uint64_t values
  for (i = 0; i < size / 8; i++) {
    result ^= Checksum(Load<uint64_t>(buffer + i * 8));
  }
  if (size > i * 8) {
    // the remaining 0-7 bytes we hash using a string hash
    result ^= ChecksumRemainder(buffer + i * 8, size - i * 8);
  }
  return result;
}

}  // namespace duckdb
