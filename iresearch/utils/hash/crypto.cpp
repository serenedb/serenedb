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

#include "iresearch/utils/hash/crypto.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <openssl/crypto.h>
#include <openssl/err.h>

#include <cstring>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/hash/multi_buffer.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs {
namespace {

void InitOpenSsl() noexcept {
  [[maybe_unused]] static const bool kInitialized =
    OPENSSL_init_crypto(OPENSSL_INIT_ADD_ALL_DIGESTS, nullptr) == 1;
}

template<typename Hash>
Digest<Hash::kDigestSize> Hmac(std::span<const uint8_t> key,
                               std::string_view message) noexcept {
  constexpr size_t kBlockSize = 64;
  std::array<uint8_t, kBlockSize> pad{};
  if (key.size() > kBlockSize) {
    Hash hash;
    hash.Update(std::as_bytes(key));
    hash.Finish(
      std::span<uint8_t, Hash::kDigestSize>{pad.data(), Hash::kDigestSize});
  } else {
    absl::c_copy(key, pad.begin());
  }
  for (auto& byte : pad) {
    byte ^= 0x36;
  }
  Hash inner;
  inner.Update(std::as_bytes(std::span{pad}));
  inner.Update(message);
  const auto inner_digest = inner.Finish();
  for (auto& byte : pad) {
    byte ^= 0x36 ^ 0x5c;
  }
  Hash outer;
  outer.Update(std::as_bytes(std::span{pad}));
  outer.Update(std::as_bytes(std::span{inner_digest}));
  return outer.Finish();
}

template<typename Hash>
void HashEachRow(std::span<const std::string_view> messages,
                 std::span<Digest<Hash::kDigestSize>> digests) noexcept {
  for (size_t i = 0; i < messages.size(); ++i) {
    Hash hash;
    hash.Update(messages[i]);
    hash.Finish(digests[i]);
  }
}

#if defined(__x86_64__)

IRS_TARGET_AVX512 void Md5Avx512(std::span<const std::string_view> messages,
                                 std::span<Digest<Md5::kDigestSize>> digests) {
  multi_buffer::Lanes<multi_buffer::Md5Kernel<16>>::Hash(messages, digests);
}

IRS_TARGET_AVX512 void Sha1Avx512(
  std::span<const std::string_view> messages,
  std::span<Digest<Sha1::kDigestSize>> digests) {
  multi_buffer::Lanes<multi_buffer::Sha1Kernel<16>>::Hash(messages, digests);
}

IRS_TARGET_AVX512 void Sha256Avx512(
  std::span<const std::string_view> messages,
  std::span<Digest<Sha256::kDigestSize>> digests) {
  multi_buffer::Lanes<multi_buffer::Sha256Kernel<16>>::Hash(messages, digests);
}

#endif

}  // namespace

std::string LastOpenSslError() {
  const auto code = ERR_get_error();
  ERR_clear_error();
  if (const auto* reason = ERR_reason_error_string(code)) {
    return reason;
  }
  if (ERR_SYSTEM_ERROR(code)) {
    return std::strerror(ERR_GET_REASON(code));
  }
  return absl::StrCat("SSL error code ", code);
}

void multi_buffer::Md5Baseline(std::span<const std::string_view> messages,
                               std::span<Digest<Md5::kDigestSize>> digests) {
#if defined(__AVX2__)
  Lanes<Md5Kernel<8>>::Hash(messages, digests);
#elif defined(__aarch64__) && defined(__ARM_NEON)
  Lanes<Md5Kernel<4>>::Hash(messages, digests);
#else
  HashEachRow<Md5>(messages, digests);
#endif
}

int InitSha1(SHA_CTX* context) noexcept {
  InitOpenSsl();
  return SHA1_Init(context);
}

int InitSha224(SHA256_CTX* context) noexcept {
  InitOpenSsl();
  return SHA224_Init(context);
}

int InitSha256(SHA256_CTX* context) noexcept {
  InitOpenSsl();
  return SHA256_Init(context);
}

int InitSha384(SHA512_CTX* context) noexcept {
  InitOpenSsl();
  return SHA384_Init(context);
}

int InitSha512(SHA512_CTX* context) noexcept {
  InitOpenSsl();
  return SHA512_Init(context);
}

template<>
void Md5::HashEach(std::span<const std::string_view> messages,
                   std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
#if defined(__x86_64__)
  if (HasAvx512()) {
    Md5Avx512(messages, digests);
    return;
  }
#endif
  multi_buffer::Md5Baseline(messages, digests);
}

template<>
void Sha1::HashEach(std::span<const std::string_view> messages,
                    std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
#if defined(__x86_64__)
  if (HasAvx512()) {
    Sha1Avx512(messages, digests);
    return;
  }
#endif
  HashEachRow<Sha1>(messages, digests);
}

template<>
void Sha256::HashEach(std::span<const std::string_view> messages,
                      std::span<Digest<kDigestSize>> digests) noexcept {
  SDB_ASSERT(messages.size() == digests.size());
#if defined(__x86_64__)
  if (HasAvx512()) {
    Sha256Avx512(messages, digests);
    return;
  }
#endif
  HashEachRow<Sha256>(messages, digests);
}

Digest<Md5::kDigestSize> HmacMd5(std::span<const uint8_t> key,
                                 std::string_view message) {
  return Hmac<Md5>(key, message);
}

Digest<Sha256::kDigestSize> HmacSha256(std::span<const uint8_t> key,
                                       std::string_view message) {
  return Hmac<Sha256>(key, message);
}

}  // namespace irs
