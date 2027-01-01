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

#pragma once

#include <absl/strings/escaping.h>
#include <openssl/md5.h>
#include <openssl/sha.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace irs {

template<size_t Size>
using Digest = std::array<uint8_t, Size>;

template<size_t Size>
std::array<char, 2 * Size> ToHex(const Digest<Size>& digest) noexcept {
  std::array<char, 2 * Size> hex;
  absl::BytesToHexStringInternal(digest.data(), hex.data(), Size);
  return hex;
}

std::string LastOpenSslError();

inline std::string_view AsChars(std::span<const uint8_t> bytes) noexcept {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

inline std::span<const uint8_t> AsBytes(std::string_view chars) noexcept {
  return {reinterpret_cast<const uint8_t*>(chars.data()), chars.size()};
}

template<typename Context, size_t Size, int (*kInit)(Context*),
         int (*kUpdate)(Context*, const void*, size_t),
         int (*kFinal)(unsigned char*, Context*)>
class OpenSslHash {
 public:
  static constexpr size_t kDigestSize = Size;

  OpenSslHash() noexcept { kInit(&_context); }

  void Update(std::span<const std::byte> data) noexcept {
    kUpdate(&_context, data.data(), data.size());
  }
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  void Finish(std::span<uint8_t, kDigestSize> digest) noexcept {
    kFinal(digest.data(), &_context);
  }
  Digest<kDigestSize> Finish() noexcept {
    Digest<kDigestSize> digest;
    Finish(digest);
    return digest;
  }

  static void HashEach(std::span<const std::string_view> messages,
                       std::span<Digest<kDigestSize>> digests) noexcept {
    HashEachRow(messages, digests);
  }

  static void HashEachRow(std::span<const std::string_view> messages,
                          std::span<Digest<kDigestSize>> digests) noexcept {
    for (size_t i = 0; i < messages.size(); ++i) {
      OpenSslHash hash;
      hash.Update(messages[i]);
      hash.Finish(digests[i]);
    }
  }

 private:
  Context _context;
};

int InitSha1(SHA_CTX* context) noexcept;
int InitSha224(SHA256_CTX* context) noexcept;
int InitSha256(SHA256_CTX* context) noexcept;
int InitSha384(SHA512_CTX* context) noexcept;
int InitSha512(SHA512_CTX* context) noexcept;

using Md5 =
  OpenSslHash<MD5_CTX, MD5_DIGEST_LENGTH, &MD5_Init, &MD5_Update, &MD5_Final>;
using Sha1 =
  OpenSslHash<SHA_CTX, SHA_DIGEST_LENGTH, &InitSha1, &SHA1_Update, &SHA1_Final>;
using Sha224 = OpenSslHash<SHA256_CTX, SHA224_DIGEST_LENGTH, &InitSha224,
                           &SHA224_Update, &SHA224_Final>;
using Sha256 = OpenSslHash<SHA256_CTX, SHA256_DIGEST_LENGTH, &InitSha256,
                           &SHA256_Update, &SHA256_Final>;
using Sha384 = OpenSslHash<SHA512_CTX, SHA384_DIGEST_LENGTH, &InitSha384,
                           &SHA384_Update, &SHA384_Final>;
using Sha512 = OpenSslHash<SHA512_CTX, SHA512_DIGEST_LENGTH, &InitSha512,
                           &SHA512_Update, &SHA512_Final>;

template<>
void Md5::HashEach(std::span<const std::string_view> messages,
                   std::span<Digest<kDigestSize>> digests) noexcept;
template<>
void Sha1::HashEach(std::span<const std::string_view> messages,
                    std::span<Digest<kDigestSize>> digests) noexcept;
template<>
void Sha256::HashEach(std::span<const std::string_view> messages,
                      std::span<Digest<kDigestSize>> digests) noexcept;

Digest<Md5::kDigestSize> HmacMd5(std::span<const uint8_t> key,
                                 std::string_view message);
Digest<Sha256::kDigestSize> HmacSha256(std::span<const uint8_t> key,
                                       std::string_view message);

}  // namespace irs
