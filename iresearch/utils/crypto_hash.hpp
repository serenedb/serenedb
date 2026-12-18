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

#include <openssl/types.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>

namespace irs {

class CryptoHash {
 public:
  enum class Algorithm : uint8_t { Md5, Sha1, Sha256 };

  explicit CryptoHash(Algorithm algorithm);

  void Update(std::span<const std::byte> data);
  void Update(std::string_view data) { Update(std::as_bytes(std::span{data})); }

  std::span<const uint8_t> Finish();
  std::string FinishHex();

 private:
  struct ContextDeleter {
    void operator()(EVP_MD_CTX* context) const noexcept;
  };

  std::unique_ptr<EVP_MD_CTX, ContextDeleter> _context;
  std::array<uint8_t, 32> _digest{};
};

}  // namespace irs
