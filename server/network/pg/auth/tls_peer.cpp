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

#include "server/network/pg/auth/tls_peer.hpp"

#include <absl/cleanup/cleanup.h>
#include <openssl/bio.h>
#include <openssl/bn.h>
#include <openssl/x509.h>

namespace sdb::network::pg {
namespace {

std::string BioText(BIO* bio) {
  char* data = nullptr;
  const long size = BIO_get_mem_data(bio, &data);
  return size > 0 ? std::string{data, static_cast<size_t>(size)}
                  : std::string{};
}

std::string NameText(X509_NAME* name) {
  BIO* bio = BIO_new(BIO_s_mem());
  if (!bio) {
    return {};
  }
  absl::Cleanup release = [&] { BIO_free(bio); };
  for (int i = 0, count = X509_NAME_entry_count(name); i < count; ++i) {
    X509_NAME_ENTRY* entry = X509_NAME_get_entry(name, i);
    const int nid = OBJ_obj2nid(X509_NAME_ENTRY_get_object(entry));
    const char* field = OBJ_nid2sn(nid);
    if (!field) {
      field = OBJ_nid2ln(nid);
    }
    if (!field) {
      continue;
    }
    BIO_puts(bio, "/");
    BIO_puts(bio, field);
    BIO_puts(bio, "=");
    ASN1_STRING_print_ex(bio, X509_NAME_ENTRY_get_data(entry),
                         (ASN1_STRFLGS_RFC2253 & ~ASN1_STRFLGS_ESC_MSB) |
                           ASN1_STRFLGS_UTF8_CONVERT);
  }
  return BioText(bio);
}

}  // namespace

PeerCertificate ReadPeerCertificate(SSL* ssl) {
  X509* cert = SSL_get0_peer_certificate(ssl);
  if (!cert || SSL_get_verify_result(ssl) != X509_V_OK) {
    return {};
  }
  X509_NAME* subject = X509_get_subject_name(cert);
  PeerCertificate peer;
  const int length =
    X509_NAME_get_text_by_NID(subject, NID_commonName, nullptr, 0);
  if (length >= 0) {
    peer.cn.resize(static_cast<size_t>(length) + 1);
    X509_NAME_get_text_by_NID(subject, NID_commonName, peer.cn.data(),
                              length + 1);
    peer.cn.resize(static_cast<size_t>(length));
  }
  BIO* bio = BIO_new(BIO_s_mem());
  if (!bio) {
    return {};
  }
  absl::Cleanup release = [&] { BIO_free(bio); };
  if (X509_NAME_print_ex(bio, subject, 0, XN_FLAG_RFC2253) < 0) {
    return {};
  }
  peer.dn = BioText(bio);
  if (peer.cn.contains('\0') || peer.dn.contains('\0')) {
    return {};
  }
  peer.verified = true;
  return peer;
}

bool VerifiesClientCertificates(SSL* ssl) {
  return (SSL_get_verify_mode(ssl) & SSL_VERIFY_PEER) != 0;
}

SslFacts CaptureSslFacts(SSL* ssl) {
  return {.version = SSL_get_version(ssl),
          .cipher = SSL_get_current_cipher(ssl),
          .certificate{SSL_get1_peer_certificate(ssl)}};
}

SslStatus ReadSslStatus(const SslFacts& facts) {
  SslStatus status{.version = facts.version ? facts.version : "",
                   .cipher = SSL_CIPHER_get_name(facts.cipher),
                   .bits = SSL_CIPHER_get_bits(facts.cipher, nullptr)};
  X509* cert = facts.certificate.get();
  if (!cert) {
    return status;
  }
  status.client_dn = NameText(X509_get_subject_name(cert));
  status.issuer_dn = NameText(X509_get_issuer_name(cert));
  BIGNUM* serial = ASN1_INTEGER_to_BN(X509_get_serialNumber(cert), nullptr);
  absl::Cleanup release = [&] { BN_free(serial); };
  if (char* decimal = serial ? BN_bn2dec(serial) : nullptr) {
    status.client_serial = decimal;
    OPENSSL_free(decimal);
  }
  return status;
}

}  // namespace sdb::network::pg
