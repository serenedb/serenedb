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

#include <absl/strings/escaping.h>
#include <openssl/evp.h>

#include <array>
#include <iresearch/utils/crypto_hash.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

namespace irs {
namespace {

const EVP_MD* DigestOf(CryptoHash::Algorithm algorithm) {
  static const std::array<const EVP_MD*, 3> kDigests{
    EVP_MD_fetch(nullptr, "MD5", nullptr),
    EVP_MD_fetch(nullptr, "SHA1", nullptr),
    EVP_MD_fetch(nullptr, "SHA256", nullptr),
  };
  return kDigests[std::to_underlying(algorithm)];
}

}  // namespace

void CryptoHash::ContextDeleter::operator()(
  EVP_MD_CTX* context) const noexcept {
  EVP_MD_CTX_free(context);
}

CryptoHash::CryptoHash(Algorithm algorithm) : _context{EVP_MD_CTX_new()} {
  const bool initialized =
    _context &&
    EVP_DigestInit_ex2(_context.get(), DigestOf(algorithm), nullptr) == 1;
  SDB_ENSURE(initialized);
}

void CryptoHash::Update(std::span<const std::byte> data) {
  EVP_DigestUpdate(_context.get(), data.data(), data.size());
}

std::span<const uint8_t> CryptoHash::Finish() {
  unsigned int size = 0;
  EVP_DigestFinal_ex(_context.get(), _digest.data(), &size);
  EVP_DigestInit_ex2(_context.get(), nullptr, nullptr);
  return {_digest.data(), size};
}

std::string CryptoHash::FinishHex() {
  const auto digest = Finish();
  return absl::BytesToHexString(
    {reinterpret_cast<const char*>(digest.data()), digest.size()});
}

}  // namespace irs
