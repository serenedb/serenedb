////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/common/read_within_page.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/crypto_hash.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

#if defined(__x86_64__)

#include <immintrin.h>

#define IRS_PRAGMA(...) _Pragma(#__VA_ARGS__)
#define IRS_EXPAND_PRAGMA(...) IRS_PRAGMA(__VA_ARGS__)
IRS_EXPAND_PRAGMA(clang attribute push(IRS_TARGET_AVX512, apply_to = function))

#include "iresearch/utils/multi_buffer_hash.hpp"

namespace irs::multi_buffer {
namespace {

struct Avx512Ops {
  using Vec = __m512i;
  static constexpr size_t kLanes = 16;

  IRS_FORCE_INLINE static Vec Add(Vec a, Vec b) {
    return _mm512_add_epi32(a, b);
  }
  IRS_FORCE_INLINE static Vec Set1(uint32_t value) {
    return _mm512_set1_epi32(static_cast<int>(value));
  }
  IRS_FORCE_INLINE static void Store(uint32_t* out, Vec value) {
    _mm512_storeu_si512(out, value);
  }
  template<int kBits>
  IRS_FORCE_INLINE static Vec Rotl(Vec x) {
    return _mm512_rol_epi32(x, kBits);
  }
  IRS_FORCE_INLINE static Vec Xor(Vec a, Vec b) {
    return _mm512_xor_si512(a, b);
  }
  IRS_FORCE_INLINE static Vec Xor3(Vec a, Vec b, Vec c) {
    return _mm512_ternarylogic_epi32(a, b, c, 0x96);
  }
  IRS_FORCE_INLINE static Vec F(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0xca);
  }
  IRS_FORCE_INLINE static Vec G(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0xe4);
  }
  IRS_FORCE_INLINE static Vec H(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0x96);
  }
  IRS_FORCE_INLINE static Vec I(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0x39);
  }
  IRS_FORCE_INLINE static Vec Choose(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0xca);
  }
  IRS_FORCE_INLINE static Vec Parity(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0x96);
  }
  IRS_FORCE_INLINE static Vec Majority(Vec b, Vec c, Vec d) {
    return _mm512_ternarylogic_epi32(b, c, d, 0xe8);
  }

  IRS_FORCE_INLINE static void GatherLittleEndian(const uint8_t* const* blocks,
                                                  Vec* words) {
    std::array<Vec, kLanes> r{};
    for (size_t lane = 0; lane < kLanes; ++lane) {
      r[lane] = _mm512_loadu_si512(blocks[lane]);
    }
    std::array<Vec, kLanes> t{};
    for (size_t i = 0; i < kLanes; i += 2) {
      t[i] = _mm512_unpacklo_epi32(r[i], r[i + 1]);
      t[i + 1] = _mm512_unpackhi_epi32(r[i], r[i + 1]);
    }
    std::array<Vec, kLanes> u{};
    for (size_t i = 0; i < kLanes; i += 4) {
      u[i] = _mm512_unpacklo_epi64(t[i], t[i + 2]);
      u[i + 1] = _mm512_unpackhi_epi64(t[i], t[i + 2]);
      u[i + 2] = _mm512_unpacklo_epi64(t[i + 1], t[i + 3]);
      u[i + 3] = _mm512_unpackhi_epi64(t[i + 1], t[i + 3]);
    }
    std::array<Vec, kLanes> v{};
    for (size_t i = 0; i < 4; ++i) {
      v[2 * i] = _mm512_shuffle_i32x4(u[i], u[i + 4], 0x44);
      v[2 * i + 1] = _mm512_shuffle_i32x4(u[i], u[i + 4], 0xee);
      v[2 * i + 8] = _mm512_shuffle_i32x4(u[i + 8], u[i + 12], 0x44);
      v[2 * i + 9] = _mm512_shuffle_i32x4(u[i + 8], u[i + 12], 0xee);
    }
    for (size_t i = 0; i < 4; ++i) {
      words[i] = _mm512_shuffle_i32x4(v[2 * i], v[2 * i + 8], 0x88);
      words[i + 4] = _mm512_shuffle_i32x4(v[2 * i], v[2 * i + 8], 0xdd);
      words[i + 8] = _mm512_shuffle_i32x4(v[2 * i + 1], v[2 * i + 9], 0x88);
      words[i + 12] = _mm512_shuffle_i32x4(v[2 * i + 1], v[2 * i + 9], 0xdd);
    }
  }

  IRS_FORCE_INLINE static void GatherBigEndian(const uint8_t* const* blocks,
                                               Vec* words) {
    GatherLittleEndian(blocks, words);
    const Vec swap =
      _mm512_set4_epi32(0x0c0d0e0f, 0x08090a0b, 0x04050607, 0x00010203);
    for (size_t i = 0; i < 16; ++i) {
      words[i] = _mm512_shuffle_epi8(words[i], swap);
    }
  }
};

}  // namespace

void Md5Avx512(std::span<const std::string_view> messages,
               std::span<Digest<Md5::kDigestSize>> digests) {
  Lanes<Avx512Ops, Md5Kernel<Avx512Ops>>::Hash(messages, digests);
}

void Sha1Avx512(std::span<const std::string_view> messages,
                std::span<Digest<Sha1::kDigestSize>> digests) {
  Lanes<Avx512Ops, Sha1Kernel<Avx512Ops>>::Hash(messages, digests);
}

}  // namespace irs::multi_buffer

_Pragma("clang attribute pop")

#endif
