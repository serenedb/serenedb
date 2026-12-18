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
#include <string_view>

namespace irs {

template<size_t Size>
using Digest = std::array<uint8_t, Size>;

template<size_t Size>
std::array<char, 2 * Size> ToHex(const Digest<Size>& digest) noexcept {
  std::array<char, 2 * Size> hex{};
  absl::BytesToHexStringInternal(digest.data(), hex.data(), Size);
  return hex;
}

class Md5 {
 public:
  static constexpr size_t kDigestSize = MD5_DIGEST_LENGTH;

  Md5() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

  static void HashEach(std::span<const std::string_view> messages,
                       std::span<Digest<kDigestSize>> digests) noexcept;

 private:
  MD5_CTX _context;
};

class Sha1 {
 public:
  static constexpr size_t kDigestSize = SHA_DIGEST_LENGTH;

  Sha1() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

  static void HashEach(std::span<const std::string_view> messages,
                       std::span<Digest<kDigestSize>> digests) noexcept;

 private:
  SHA_CTX _context;
};

class Sha256 {
 public:
  static constexpr size_t kDigestSize = SHA256_DIGEST_LENGTH;

  Sha256() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

  static void HashEach(std::span<const std::string_view> messages,
                       std::span<Digest<kDigestSize>> digests) noexcept;

 private:
  SHA256_CTX _context;
};

class Sha224 {
 public:
  static constexpr size_t kDigestSize = SHA224_DIGEST_LENGTH;

  Sha224() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

 private:
  SHA256_CTX _context;
};

class Sha384 {
 public:
  static constexpr size_t kDigestSize = SHA384_DIGEST_LENGTH;

  Sha384() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

 private:
  SHA512_CTX _context;
};

class Sha512 {
 public:
  static constexpr size_t kDigestSize = SHA512_DIGEST_LENGTH;

  Sha512() noexcept;

  void Update(std::span<const std::byte> data) noexcept;
  void Update(std::string_view data) noexcept {
    Update(std::as_bytes(std::span{data}));
  }

  Digest<kDigestSize> Finish() noexcept;

 private:
  SHA512_CTX _context;
};

Digest<Md5::kDigestSize> HmacMd5(std::span<const uint8_t> key,
                                 std::string_view message);
Digest<Sha256::kDigestSize> HmacSha256(std::span<const uint8_t> key,
                                       std::string_view message);

}  // namespace irs
