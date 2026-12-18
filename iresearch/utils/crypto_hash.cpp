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

#include "iresearch/utils/crypto_hash.hpp"

#include <absl/base/internal/endian.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/multi_buffer_hash.hpp"

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace irs {
namespace {

void InitOpenSsl() noexcept {
  [[maybe_unused]] static const bool kInitialized =
    OPENSSL_init_crypto(OPENSSL_INIT_ADD_ALL_DIGESTS, nullptr) == 1;
}

template<size_t Size>
Digest<Size> Hmac(const EVP_MD* md, std::span<const uint8_t> key,
                  std::string_view message) noexcept {
  Digest<Size> digest{};
  HMAC(md, key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(message.data()), message.size(),
       digest.data(), nullptr);
  return digest;
}

template<typename Hash>
void HashEachRow(std::span<const std::string_view> messages,
                 std::span<Digest<Hash::kDigestSize>> digests) noexcept {
  for (size_t i = 0; i < messages.size(); ++i) {
    Hash hash;
    hash.Update(messages[i]);
    digests[i] = hash.Finish();
  }
}

#if defined(__AVX2__)

struct Avx2Ops {
  using Vec = __m256i;
  static constexpr size_t kLanes = 8;

  IRS_FORCE_INLINE static Vec Add(Vec a, Vec b) {
    return _mm256_add_epi32(a, b);
  }
  IRS_FORCE_INLINE static Vec Set1(uint32_t value) {
    return _mm256_set1_epi32(static_cast<int>(value));
  }
  IRS_FORCE_INLINE static void Store(uint32_t* out, Vec value) {
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out), value);
  }
  template<int kBits>
  IRS_FORCE_INLINE static Vec Rotl(Vec x) {
    return _mm256_or_si256(_mm256_slli_epi32(x, kBits),
                           _mm256_srli_epi32(x, 32 - kBits));
  }
  IRS_FORCE_INLINE static Vec F(Vec b, Vec c, Vec d) {
    return _mm256_xor_si256(d, _mm256_and_si256(b, _mm256_xor_si256(c, d)));
  }
  IRS_FORCE_INLINE static Vec G(Vec b, Vec c, Vec d) {
    return _mm256_xor_si256(c, _mm256_and_si256(d, _mm256_xor_si256(b, c)));
  }
  IRS_FORCE_INLINE static Vec H(Vec b, Vec c, Vec d) {
    return _mm256_xor_si256(b, _mm256_xor_si256(c, d));
  }
  IRS_FORCE_INLINE static Vec I(Vec b, Vec c, Vec d) {
    return _mm256_xor_si256(
      c, _mm256_or_si256(b, _mm256_xor_si256(d, _mm256_set1_epi32(-1))));
  }

  IRS_FORCE_INLINE static void GatherLittleEndian(const uint8_t* const* blocks,
                                                  Vec* words) {
    for (size_t half = 0; half < 2; ++half) {
      const size_t offset = half * 32;
      std::array<Vec, kLanes> rows{};
      for (size_t lane = 0; lane < kLanes; ++lane) {
        rows[lane] = _mm256_loadu_si256(
          reinterpret_cast<const __m256i*>(blocks[lane] + offset));
      }
      const Vec t0 = _mm256_unpacklo_epi32(rows[0], rows[1]);
      const Vec t1 = _mm256_unpackhi_epi32(rows[0], rows[1]);
      const Vec t2 = _mm256_unpacklo_epi32(rows[2], rows[3]);
      const Vec t3 = _mm256_unpackhi_epi32(rows[2], rows[3]);
      const Vec t4 = _mm256_unpacklo_epi32(rows[4], rows[5]);
      const Vec t5 = _mm256_unpackhi_epi32(rows[4], rows[5]);
      const Vec t6 = _mm256_unpacklo_epi32(rows[6], rows[7]);
      const Vec t7 = _mm256_unpackhi_epi32(rows[6], rows[7]);
      const Vec u0 = _mm256_unpacklo_epi64(t0, t2);
      const Vec u1 = _mm256_unpackhi_epi64(t0, t2);
      const Vec u2 = _mm256_unpacklo_epi64(t1, t3);
      const Vec u3 = _mm256_unpackhi_epi64(t1, t3);
      const Vec u4 = _mm256_unpacklo_epi64(t4, t6);
      const Vec u5 = _mm256_unpackhi_epi64(t4, t6);
      const Vec u6 = _mm256_unpacklo_epi64(t5, t7);
      const Vec u7 = _mm256_unpackhi_epi64(t5, t7);
      Vec* out = words + half * 8;
      out[0] = _mm256_permute2x128_si256(u0, u4, 0x20);
      out[4] = _mm256_permute2x128_si256(u0, u4, 0x31);
      out[1] = _mm256_permute2x128_si256(u1, u5, 0x20);
      out[5] = _mm256_permute2x128_si256(u1, u5, 0x31);
      out[2] = _mm256_permute2x128_si256(u2, u6, 0x20);
      out[6] = _mm256_permute2x128_si256(u2, u6, 0x31);
      out[3] = _mm256_permute2x128_si256(u3, u7, 0x20);
      out[7] = _mm256_permute2x128_si256(u3, u7, 0x31);
    }
  }
};

using BaselineMd5 =
  multi_buffer::Lanes<Avx2Ops, multi_buffer::Md5Kernel<Avx2Ops>>;

#elif defined(__aarch64__) && defined(__ARM_NEON)

struct NeonOps {
  using Vec = uint32x4_t;
  static constexpr size_t kLanes = 4;

  IRS_FORCE_INLINE static Vec Add(Vec a, Vec b) { return vaddq_u32(a, b); }
  IRS_FORCE_INLINE static Vec Set1(uint32_t value) {
    return vdupq_n_u32(value);
  }
  IRS_FORCE_INLINE static void Store(uint32_t* out, Vec value) {
    vst1q_u32(out, value);
  }
  template<int kBits>
  IRS_FORCE_INLINE static Vec Rotl(Vec x) {
    return vorrq_u32(vshlq_n_u32(x, kBits), vshrq_n_u32(x, 32 - kBits));
  }
  IRS_FORCE_INLINE static Vec F(Vec b, Vec c, Vec d) {
    return veorq_u32(d, vandq_u32(b, veorq_u32(c, d)));
  }
  IRS_FORCE_INLINE static Vec G(Vec b, Vec c, Vec d) {
    return veorq_u32(c, vandq_u32(d, veorq_u32(b, c)));
  }
  IRS_FORCE_INLINE static Vec H(Vec b, Vec c, Vec d) {
    return veorq_u32(b, veorq_u32(c, d));
  }
  IRS_FORCE_INLINE static Vec I(Vec b, Vec c, Vec d) {
    return veorq_u32(c, vorrq_u32(b, vmvnq_u32(d)));
  }

  IRS_FORCE_INLINE static void GatherLittleEndian(const uint8_t* const* blocks,
                                                  Vec* words) {
    for (size_t word = 0; word < 16; ++word) {
      const size_t offset = word * sizeof(uint32_t);
      const std::array<uint32_t, kLanes> values = {
        absl::little_endian::Load32(blocks[0] + offset),
        absl::little_endian::Load32(blocks[1] + offset),
        absl::little_endian::Load32(blocks[2] + offset),
        absl::little_endian::Load32(blocks[3] + offset),
      };
      words[word] = vld1q_u32(values.data());
    }
  }
};

using BaselineMd5 =
  multi_buffer::Lanes<NeonOps, multi_buffer::Md5Kernel<NeonOps>>;

#endif

}  // namespace

void multi_buffer::Md5Baseline(std::span<const std::string_view> messages,
                               std::span<Digest<Md5::kDigestSize>> digests) {
#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
  BaselineMd5::Hash(messages, digests);
#else
  HashEachRow<Md5>(messages, digests);
#endif
}

Md5::Md5() noexcept { MD5_Init(&_context); }

void Md5::Update(std::span<const std::byte> data) noexcept {
  MD5_Update(&_context, data.data(), data.size());
}

Digest<Md5::kDigestSize> Md5::Finish() noexcept {
  Digest<kDigestSize> digest{};
  MD5_Final(digest.data(), &_context);
  return digest;
}

void Md5::HashEach(std::span<const std::string_view> messages,
                   std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
#if defined(__x86_64__)
  if (HasAvx512()) {
    multi_buffer::Md5Avx512(messages, digests);
    return;
  }
#endif
  multi_buffer::Md5Baseline(messages, digests);
}

Sha1::Sha1() noexcept {
  InitOpenSsl();
  SHA1_Init(&_context);
}

void Sha1::Update(std::span<const std::byte> data) noexcept {
  SHA1_Update(&_context, data.data(), data.size());
}

Digest<Sha1::kDigestSize> Sha1::Finish() noexcept {
  Digest<kDigestSize> digest{};
  SHA1_Final(digest.data(), &_context);
  return digest;
}

void Sha1::HashEach(std::span<const std::string_view> messages,
                    std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
#if defined(__x86_64__)
  if (HasAvx512()) {
    multi_buffer::Sha1Avx512(messages, digests);
    return;
  }
#endif
  HashEachRow<Sha1>(messages, digests);
}

Sha256::Sha256() noexcept {
  InitOpenSsl();
  SHA256_Init(&_context);
}

void Sha256::Update(std::span<const std::byte> data) noexcept {
  SHA256_Update(&_context, data.data(), data.size());
}

Digest<Sha256::kDigestSize> Sha256::Finish() noexcept {
  Digest<kDigestSize> digest{};
  SHA256_Final(digest.data(), &_context);
  return digest;
}

void Sha256::HashEach(std::span<const std::string_view> messages,
                      std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
  HashEachRow<Sha256>(messages, digests);
}

Sha224::Sha224() noexcept {
  InitOpenSsl();
  SHA224_Init(&_context);
}

void Sha224::Update(std::span<const std::byte> data) noexcept {
  SHA224_Update(&_context, data.data(), data.size());
}

Digest<Sha224::kDigestSize> Sha224::Finish() noexcept {
  Digest<kDigestSize> digest{};
  SHA224_Final(digest.data(), &_context);
  return digest;
}

Sha384::Sha384() noexcept {
  InitOpenSsl();
  SHA384_Init(&_context);
}

void Sha384::Update(std::span<const std::byte> data) noexcept {
  SHA384_Update(&_context, data.data(), data.size());
}

Digest<Sha384::kDigestSize> Sha384::Finish() noexcept {
  Digest<kDigestSize> digest{};
  SHA384_Final(digest.data(), &_context);
  return digest;
}

Sha512::Sha512() noexcept {
  InitOpenSsl();
  SHA512_Init(&_context);
}

void Sha512::Update(std::span<const std::byte> data) noexcept {
  SHA512_Update(&_context, data.data(), data.size());
}

Digest<Sha512::kDigestSize> Sha512::Finish() noexcept {
  Digest<kDigestSize> digest{};
  SHA512_Final(digest.data(), &_context);
  return digest;
}

Digest<Md5::kDigestSize> HmacMd5(std::span<const uint8_t> key,
                                 std::string_view message) {
  return Hmac<Md5::kDigestSize>(EVP_md5(), key, message);
}

Digest<Sha256::kDigestSize> HmacSha256(std::span<const uint8_t> key,
                                       std::string_view message) {
  return Hmac<Sha256::kDigestSize>(EVP_sha256(), key, message);
}

}  // namespace irs
