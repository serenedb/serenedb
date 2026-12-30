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

#include "server/remote/cloud/token.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

#include <memory>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/json/object.hpp"

namespace irs::cloud {
namespace {

std::string SignRs256(std::string_view private_key_pem,
                      std::string_view message) {
  ERR_clear_error();
  std::unique_ptr<BIO, decltype(&BIO_free)> bio{
    BIO_new_mem_buf(private_key_pem.data(),
                    static_cast<int>(private_key_pem.size())),
    &BIO_free,
  };
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{
    PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr),
    &EVP_PKEY_free,
  };
  if (!key) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Could not parse the private key (",
                            LastOpenSslError(),
                            "); expected a PEM private key"));
  }
  if (EVP_PKEY_base_id(key.get()) != EVP_PKEY_RSA) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The private key is not an RSA key"));
  }
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
    EVP_MD_CTX_new(), &EVP_MD_CTX_free};
  const auto* data = reinterpret_cast<const unsigned char*>(message.data());
  size_t size = 0;
  if (!context ||
      EVP_DigestSignInit(context.get(), nullptr, EVP_sha256(), nullptr,
                         key.get()) != 1 ||
      EVP_DigestSign(context.get(), nullptr, &size, data, message.size()) !=
        1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Could not sign a JWT (", LastOpenSslError(), ")"));
  }
  std::string signature;
  signature.resize_and_overwrite(size, [](char*, size_t n) { return n; });
  if (EVP_DigestSign(context.get(),
                     reinterpret_cast<unsigned char*>(signature.data()), &size,
                     data, message.size()) != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Could not sign a JWT (", LastOpenSslError(), ")"));
  }
  signature.resize(size);
  return signature;
}

}  // namespace

http::Options TokenOptions(const http::Options& base) {
  http::Options options;
  options.timeout =
    std::min<std::chrono::milliseconds>(base.timeout, std::chrono::seconds{30});
  options.connect_timeout = base.connect_timeout;
  options.retries = base.retries;
  options.retry_wait = base.retry_wait;
  options.retry_backoff = base.retry_backoff;
  options.verify = base.verify;
  options.ca_file = base.ca_file;
  options.proxy = base.proxy;
  options.user_agent = base.user_agent;
  return options;
}

int ErrcodeForRefusal(const http::Response& response) {
  return response.status == 0 ? ERRCODE_CONNECTION_FAILURE
                              : ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION;
}

Token ParseToken(const http::Response& response, std::string_view source,
                 std::string_view token_field) {
  if (response.status != 200) {
    THROW_SQL_ERROR(ERR_CODE(ErrcodeForRefusal(response)),
                    ERR_MSG("Could not get a token from ", source, ": ",
                            response.status == 0
                              ? response.error
                              : absl::StrCat("HTTP ", response.status, " ",
                                             response.body.substr(0, 500))));
  }
  auto json = Json::Parse(response.body);
  if (!json) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("Could not get a token from ", source, ": invalid JSON"));
  }
  Token token{.value = std::string{json->Text(token_field)}};
  if (token.value.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("Could not get a token from ", source, ": no ", token_field));
  }
  const auto now = UnixNow();
  if (auto lifetime = json->Integer("expires_in")) {
    token.expiration = now + *lifetime;
  } else if (auto until = json->Integer("expires_on")) {
    token.expiration = *until;
  } else if (auto until = ParseTime(json->Text("expires_on"))) {
    token.expiration = *until;
  } else {
    token.expiration = now + 3600;
  }
  return token;
}

http::Response Post(const http::Options& options, std::string_view url,
                    std::string_view content_type, std::string_view body,
                    std::span<const http::Header> headers) {
  std::vector<http::Header> all{headers.begin(), headers.end()};
  all.push_back({"Content-Type", content_type});
  return http::Fetch({.method = http::Method::Post, .url = url, .headers = all},
                     body, options);
}

http::Response Get(const http::Options& options, std::string_view url,
                   std::span<const http::Header> headers) {
  return http::Fetch({.url = url, .headers = headers}, options);
}

std::string SignedJwt(std::string_view header, std::string_view claims,
                      std::string_view private_key_pem) {
  auto jwt = absl::StrCat(absl::WebSafeBase64Escape(header), ".",
                          absl::WebSafeBase64Escape(claims));
  absl::StrAppend(&jwt, ".",
                  absl::WebSafeBase64Escape(SignRs256(private_key_pem, jwt)));
  return jwt;
}

}  // namespace irs::cloud
