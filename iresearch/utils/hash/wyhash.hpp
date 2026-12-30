////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Author Wang Yi <godspeed_china@yeah.net>, released into the public domain
///
/// Released under The Unlicense, the text of which is in
/// resources/licenses/wyhash/LICENSE
///
/// Main repository https://github.com/wangyi-fudan/wyhash
/// Contributors Reini Urban, Dietrich Epp, Joshua Haberman, Tommy Ettinger,
/// Daniel Lemire, Otmar Ertl, cocowalla, leo-yuriev, Diego Barrios Romero,
/// paulie-g, dumblob, Yann Collet, ivte-ms, hyb, James Z.M. Gao, easyaspi314
/// (Devin), TheOneric
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>

#include <cstddef>
#include <cstdint>

namespace sdb::utils {

//! wyhash final version 4.2 with its default secret: the same hash on every
//! machine and in every process
inline uint64_t WyHash(const void* data, size_t size, uint64_t seed) {
  static constexpr uint64_t kSecret[4] = {
    0x2d358dccaa6c78a5ull,
    0x8bb84b93962eacc9ull,
    0x4b33a62ed433d4a3ull,
    0x4d5a2da51de1aa47ull,
  };
  const auto mix = [](uint64_t lhs, uint64_t rhs) {
    const auto product = static_cast<__uint128_t>(lhs) * rhs;
    return static_cast<uint64_t>(product) ^
           static_cast<uint64_t>(product >> 64);
  };
  const auto load64 = absl::little_endian::Load64;
  const auto load32 = [](const uint8_t* from) -> uint64_t {
    return absl::little_endian::Load32(from);
  };
  const auto* p = static_cast<const uint8_t*>(data);
  seed ^= mix(seed ^ kSecret[0], kSecret[1]);
  uint64_t first = 0;
  uint64_t second = 0;
  if (size <= 16) [[likely]] {
    if (size >= 4) [[likely]] {
      const auto step = (size >> 3) << 2;
      first = load32(p) << 32 | load32(p + step);
      second = load32(p + size - 4) << 32 | load32(p + size - 4 - step);
    } else if (size > 0) [[likely]] {
      first = uint64_t{p[0]} << 16 | uint64_t{p[size >> 1]} << 8 | p[size - 1];
    }
  } else {
    auto left = size;
    if (left >= 48) [[unlikely]] {
      auto seed1 = seed;
      auto seed2 = seed;
      do {
        seed = mix(load64(p) ^ kSecret[1], load64(p + 8) ^ seed);
        seed1 = mix(load64(p + 16) ^ kSecret[2], load64(p + 24) ^ seed1);
        seed2 = mix(load64(p + 32) ^ kSecret[3], load64(p + 40) ^ seed2);
        p += 48;
        left -= 48;
      } while (left >= 48);
      seed ^= seed1 ^ seed2;
    }
    while (left > 16) {
      seed = mix(load64(p) ^ kSecret[1], load64(p + 8) ^ seed);
      p += 16;
      left -= 16;
    }
    first = load64(p + left - 16);
    second = load64(p + left - 8);
  }
  const auto product =
    static_cast<__uint128_t>(first ^ kSecret[1]) * (second ^ seed);
  return mix(static_cast<uint64_t>(product) ^ kSecret[0] ^ size,
             static_cast<uint64_t>(product >> 64) ^ kSecret[1]);
}

}  // namespace sdb::utils
