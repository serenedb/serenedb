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

#include <openssl/ssl.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace sdb::network::pg {

struct PeerCertificate {
  bool verified = false;
  std::string cn;
  std::string dn;
};

PeerCertificate ReadPeerCertificate(SSL* ssl);

bool VerifiesClientCertificates(SSL* ssl);

struct SslStatus {
  std::string_view version;
  std::string_view cipher;
  int32_t bits = 0;
  std::string client_dn;
  std::string client_serial;
  std::string issuer_dn;
};

struct X509Free {
  void operator()(X509* certificate) const noexcept { X509_free(certificate); }
};

struct SslFacts {
  const char* version = nullptr;
  const SSL_CIPHER* cipher = nullptr;
  std::unique_ptr<X509, X509Free> certificate;
};

SslFacts CaptureSslFacts(SSL* ssl);

SslStatus ReadSslStatus(const SslFacts& facts);

}  // namespace sdb::network::pg
