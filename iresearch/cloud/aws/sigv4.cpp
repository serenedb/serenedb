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

#include "iresearch/cloud/aws/sigv4.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

#include <algorithm>
#include <iresearch/common/string_util.hpp>
#include <memory>

namespace irs::aws {
namespace {

using Digest = std::array<uint8_t, 32>;

Digest Hmac(std::span<const uint8_t> key, std::string_view message) {
  Digest out;
  unsigned int size = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(message.data()), message.size(),
       out.data(), &size);
  return out;
}

void AppendHex(std::string& out, std::span<const uint8_t> bytes) {
  static constexpr char kDigits[] = "0123456789abcdef";
  for (const auto byte : bytes) {
    out += kDigits[byte >> 4];
    out += kDigits[byte & 15];
  }
}

void AppendValue(std::string& out, std::string_view value) {
  value = absl::StripAsciiWhitespace(value);
  bool space = false;
  for (const char c : value) {
    if (c == ' ' || c == '\t') {
      space = true;
      continue;
    }
    if (space) {
      out += ' ';
      space = false;
    }
    out += c;
  }
}

void AppendLower(std::string& out, std::string_view name) {
  for (const char c : name) {
    out += absl::ascii_tolower(static_cast<unsigned char>(c));
  }
}

std::array<char, 16> FormatDatetime(absl::Time now) {
  const auto civil = absl::ToCivilSecond(now, absl::UTCTimeZone());
  std::array<char, 17> text;
  absl::SNPrintF(text.data(), text.size(), "%04d%02d%02dT%02d%02d%02dZ",
                 static_cast<int>(civil.year()), civil.month(), civil.day(),
                 civil.hour(), civil.minute(), civil.second());
  std::array<char, 16> result;
  std::copy_n(text.data(), result.size(), result.data());
  return result;
}

Digest DeriveKey(std::string_view secret, std::string_view date,
                 std::string_view region, std::string_view service) {
  const auto seed = absl::StrCat("AWS4", secret);
  const auto* bytes = reinterpret_cast<const uint8_t*>(seed.data());
  auto key = Hmac({bytes, seed.size()}, date);
  key = Hmac(key, region);
  key = Hmac(key, service);
  return Hmac(key, "aws4_request");
}

}  // namespace

std::array<uint8_t, 32> SigningKeys::Get(std::string_view secret,
                                         std::string_view date,
                                         std::string_view region,
                                         std::string_view service) {
  const auto scope = absl::StrCat(date, "/", region, "/", service, "/", secret);
  {
    absl::ReaderMutexLock lock{&_mutex};
    if (_scope == scope) {
      return _key;
    }
  }
  const auto key = DeriveKey(secret, date, region, service);
  absl::MutexLock lock{&_mutex};
  _scope = scope;
  _key = key;
  return key;
}

Signature Sign(const Credentials& credentials, const SignInput& input,
               absl::Time now, SigningKeys* keys) {
  Signature result{.datetime = FormatDatetime(now)};
  const auto datetime = result.Datetime();
  const auto date = datetime.substr(0, 8);
  const auto payload_hash =
    input.payload_hash.empty() ? kEmptyPayloadHash : input.payload_hash;

  absl::InlinedVector<http::Header, 16> signed_headers;
  signed_headers.reserve(input.headers.size() + 4);
  signed_headers.push_back({"host", input.host});
  signed_headers.push_back({"x-amz-content-sha256", payload_hash});
  signed_headers.push_back({"x-amz-date", datetime});
  if (!credentials.session_token.empty()) {
    signed_headers.push_back(
      {"x-amz-security-token", credentials.session_token});
  }
  for (const auto& header : input.headers) {
    signed_headers.push_back(header);
  }
  absl::c_sort(signed_headers,
               [](const http::Header& lhs, const http::Header& rhs) {
                 return std::lexicographical_compare(
                   lhs.name.begin(), lhs.name.end(), rhs.name.begin(),
                   rhs.name.end(), [](unsigned char a, unsigned char b) {
                     return absl::ascii_tolower(a) < absl::ascii_tolower(b);
                   });
               });

  std::string names;
  std::string canonical;
  canonical.reserve(512);
  absl::StrAppend(&canonical, input.method, "\n",
                  input.path.empty() ? "/" : input.path, "\n", input.query,
                  "\n");
  for (const auto& header : signed_headers) {
    if (!names.empty()) {
      names += ';';
    }
    AppendLower(names, header.name);
    AppendLower(canonical, header.name);
    canonical += ':';
    AppendValue(canonical, header.value);
    canonical += '\n';
  }
  absl::StrAppend(&canonical, "\n", names, "\n", payload_hash);

  Digest canonical_hash;
  SHA256(reinterpret_cast<const unsigned char*>(canonical.data()),
         canonical.size(), canonical_hash.data());
  std::string to_sign;
  to_sign.reserve(160);
  absl::StrAppend(&to_sign, "AWS4-HMAC-SHA256\n", datetime, "\n", date, "/",
                  input.region, "/", input.service, "/aws4_request\n");
  AppendHex(to_sign, canonical_hash);

  const auto key = keys ? keys->Get(credentials.secret_access_key, date,
                                    input.region, input.service)
                        : DeriveKey(credentials.secret_access_key, date,
                                    input.region, input.service);
  const auto signature = Hmac(key, to_sign);
  auto& authorization = result.authorization;
  authorization.reserve(200 + names.size());
  absl::StrAppend(&authorization,
                  "AWS4-HMAC-SHA256 Credential=", credentials.access_key_id,
                  "/", date, "/", input.region, "/", input.service,
                  "/aws4_request, SignedHeaders=", names, ", Signature=");
  AppendHex(authorization, signature);
  return result;
}

std::string PayloadHash(std::span<const std::span<const char>> body) {
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
    EVP_MD_CTX_new(), &EVP_MD_CTX_free};
  EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr);
  for (const auto& piece : body) {
    EVP_DigestUpdate(context.get(), piece.data(), piece.size());
  }
  Digest digest;
  unsigned int size = 0;
  EVP_DigestFinal_ex(context.get(), digest.data(), &size);
  std::string result;
  result.reserve(64);
  AppendHex(result, digest);
  return result;
}

void AppendUriEncoded(std::string& out, std::string_view value,
                      bool encode_slash) {
  const auto size =
    duckdb::StringUtil::URLEncodeSize(value.data(), value.size(), encode_slash);
  const auto offset = out.size();
  out.resize(offset + size);
  duckdb::StringUtil::URLEncodeBuffer(value.data(), value.size(),
                                      out.data() + offset, encode_slash);
}

}  // namespace irs::aws
