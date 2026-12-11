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

#include "network/tls_context.h"

#include <absl/strings/str_cat.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <stdexcept>

namespace sdb::network {
namespace {

std::string LastSslError() {
  char reason[256];
  ERR_error_string_n(ERR_get_error(), reason, sizeof(reason));
  ERR_clear_error();
  return reason;
}

// ALPN selection callback. The server's supported protocols in preference
// order, in ALPN wire format (1-byte length prefix per protocol). When an H2
// codec lands, prepend "\x02h2"; for pg direct-SSL, add "\x0apostgresql".
int AlpnSelect(SSL* /*ssl*/, const unsigned char** out, unsigned char* outlen,
               const unsigned char* in, unsigned int inlen, void* /*arg*/) {
  static constexpr unsigned char kProtocols[] = {8,   'h', 't', 't', 'p',
                                                 '/', '1', '.', '1'};
  unsigned char* selected = nullptr;
  if (SSL_select_next_proto(&selected, outlen, kProtocols, sizeof(kProtocols),
                            in, inlen) != OPENSSL_NPN_NEGOTIATED) {
    // No protocol in common: proceed without ALPN (the client falls back to
    // its default, e.g. HTTP/1.1).
    return SSL_TLSEXT_ERR_NOACK;
  }
  *out = selected;
  return SSL_TLSEXT_ERR_OK;
}

}  // namespace

SslContext BuildServerTlsContext(const TlsOptions& options) {
  SslContext context{SSL_CTX_new(TLS_server_method())};
  if (!context) {
    throw std::runtime_error{
      absl::StrCat("could not create a TLS context: ", LastSslError())};
  }
  auto* native = context.get();
  SSL_CTX_set_options(native, SSL_OP_ALL | SSL_OP_SINGLE_DH_USE);
  const int min_version = options.min_version == TlsMinVersion::Tls13
                            ? TLS1_3_VERSION
                            : TLS1_2_VERSION;
  SSL_CTX_set_min_proto_version(native, min_version);
  SSL_CTX_set_max_proto_version(native, TLS1_3_VERSION);
  // Server picks the cipher; kill renegotiation (DoS) and compression (CRIME).
  SSL_CTX_set_options(native, SSL_OP_CIPHER_SERVER_PREFERENCE |
                                SSL_OP_NO_RENEGOTIATION |
                                SSL_OP_NO_COMPRESSION);
  // TLS 1.2 cipher list + key-exchange groups come from --tls_ciphers /
  // --tls_groups (their defaults carry the values). TLS 1.3 suites are fixed by
  // OpenSSL and always on.
  SSL_CTX_set_cipher_list(native, options.ciphers.c_str());
  SSL_CTX_set1_groups_list(native, options.groups.c_str());

  if (SSL_CTX_use_certificate_chain_file(native, options.cert_file.c_str()) !=
      1) {
    throw std::runtime_error{
      absl::StrCat("could not load certificate file \"", options.cert_file,
                   "\": ", LastSslError())};
  }
  if (SSL_CTX_use_PrivateKey_file(native, options.key_file.c_str(),
                                  SSL_FILETYPE_PEM) != 1) {
    throw std::runtime_error{
      absl::StrCat("could not load private key file \"", options.key_file,
                   "\": ", LastSslError())};
  }
  if (!options.ca_file.empty()) {
    if (SSL_CTX_load_verify_locations(native, options.ca_file.c_str(),
                                      nullptr) != 1) {
      throw std::runtime_error{
        absl::StrCat("could not load root certificate file \"",
                     options.ca_file, "\": ", LastSslError())};
    }
    SSL_CTX_set_verify(native,
                       SSL_VERIFY_PEER | (options.require_client_cert
                                            ? SSL_VERIFY_FAIL_IF_NO_PEER_CERT
                                            : 0),
                       nullptr);
  } else {
    SSL_CTX_set_verify(native, SSL_VERIFY_NONE, nullptr);
  }

  SSL_CTX_set_alpn_select_cb(native, AlpnSelect, nullptr);
  return context;
}

asio_ns::ssl::context BuildClientTlsContext(const TlsClientOptions& options) {
  asio_ns::ssl::context ctx{asio_ns::ssl::context::tls_client};
  auto* native = ctx.native_handle();
  SSL_CTX_set_min_proto_version(native, TLS1_2_VERSION);
  SSL_CTX_set_options(native, SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION);
  if (!options.key_password.empty()) {
    ctx.set_password_callback(
      [password = options.key_password](
        std::size_t, asio_ns::ssl::context::password_purpose) {
        return password;
      });
  }
  if (!options.cert_file.empty()) {
    ctx.use_certificate_chain_file(options.cert_file);
    ctx.use_private_key_file(
      options.key_file.empty() ? options.cert_file : options.key_file,
      asio_ns::ssl::context::pem);
  }
  if (!options.verify_peer) {
    ctx.set_verify_mode(asio_ns::ssl::verify_none);
    return ctx;
  }
  if (options.root_cert.empty() || options.root_cert == "system") {
    ctx.set_default_verify_paths();
  } else {
    ctx.load_verify_file(options.root_cert);
  }
  if (!options.crl_file.empty() || !options.crl_dir.empty()) {
    auto* store = SSL_CTX_get_cert_store(native);
    if (X509_STORE_load_locations(
          store, options.crl_file.empty() ? nullptr : options.crl_file.c_str(),
          options.crl_dir.empty() ? nullptr : options.crl_dir.c_str()) == 1) {
      X509_STORE_set_flags(store,
                           X509_V_FLAG_CRL_CHECK | X509_V_FLAG_CRL_CHECK_ALL);
    }
  }
  ctx.set_verify_mode(asio_ns::ssl::verify_peer);
  return ctx;
}

}  // namespace sdb::network
