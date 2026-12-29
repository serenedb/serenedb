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

#include "server/network/tls_context.hpp"

#include <absl/base/no_destructor.h>
#include <absl/strings/str_cat.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <array>
#include <exception>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::network {
namespace {

struct Listeners {
  absl::Mutex mutex;
  irs::containers::FlatHashSet<ListenerTls*> all ABSL_GUARDED_BY(mutex);

  static Listeners& Get() {
    static absl::NoDestructor<Listeners> listeners;
    return *listeners;
  }
};

std::string LastSslError() {
  char reason[256];
  ERR_error_string_n(ERR_get_error(), reason, sizeof(reason));
  ERR_clear_error();
  return reason;
}

constexpr std::array<std::string_view, 2> kAlpnProtocols{
  "\x08http/1.1",
  "\x0apostgresql",
};

constexpr std::string_view kSessionContext = "serenedb";

constexpr long kLibpqReadSize = 8192;

int AlpnSelect(SSL* /*ssl*/, const unsigned char** out, unsigned char* outlen,
               const unsigned char* in, unsigned int inlen, void* arg) {
  const auto& protocols = *static_cast<const std::string_view*>(arg);
  unsigned char* selected = nullptr;
  if (SSL_select_next_proto(
        &selected, outlen,
        reinterpret_cast<const unsigned char*>(protocols.data()),
        static_cast<unsigned int>(protocols.size()), in,
        inlen) != OPENSSL_NPN_NEGOTIATED) {
    return SSL_TLSEXT_ERR_ALERT_FATAL;
  }
  *out = selected;
  return SSL_TLSEXT_ERR_OK;
}

}  // namespace

SslContext BuildServerTlsContext(const TlsOptions& options) {
  SslContext context{SSL_CTX_new(TLS_server_method())};
  if (!context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("could not create SSL context: ", LastSslError()));
  }
  auto* native = context.get();
  SSL_CTX_set_session_id_context(
    native, reinterpret_cast<const unsigned char*>(kSessionContext.data()),
    kSessionContext.size());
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
  if (options.alpn == AlpnProtocol::Postgresql) {
    SSL_CTX_set_options(native, SSL_OP_NO_TICKET);
    SSL_CTX_set_num_tickets(native, 0);
    SSL_CTX_set_session_cache_mode(native, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_max_send_fragment(native, kLibpqReadSize);
  }
  // TLS 1.2 cipher list + key-exchange groups come from --tls_ciphers /
  // --tls_groups (their defaults carry the values). TLS 1.3 suites are fixed by
  // OpenSSL and always on.
  SSL_CTX_set_cipher_list(native, options.ciphers.c_str());
  SSL_CTX_set1_groups_list(native, options.groups.c_str());

  if (SSL_CTX_use_certificate_chain_file(native, options.cert_file.c_str()) !=
      1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("could not load server certificate file \"",
                            options.cert_file, "\": ", LastSslError()));
  }
  if (SSL_CTX_use_PrivateKey_file(native, options.key_file.c_str(),
                                  SSL_FILETYPE_PEM) != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("could not load private key file \"",
                            options.key_file, "\": ", LastSslError()));
  }
  if (!options.ca_file.empty()) {
    if (SSL_CTX_load_verify_locations(native, options.ca_file.c_str(),
                                      nullptr) != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                      ERR_MSG("could not load root certificate file \"",
                              options.ca_file, "\": ", LastSslError()));
    }
    SSL_CTX_set_verify(
      native,
      SSL_VERIFY_PEER |
        (options.require_client_cert ? SSL_VERIFY_FAIL_IF_NO_PEER_CERT : 0),
      nullptr);
  } else {
    SSL_CTX_set_verify(native, SSL_VERIFY_NONE, nullptr);
  }

  SSL_CTX_set_alpn_select_cb(
    native, AlpnSelect,
    const_cast<std::string_view*>(
      &kAlpnProtocols[std::to_underlying(options.alpn)]));
  return context;
}

ListenerTls::ListenerTls(TlsOptions options)
  : _options{std::move(options)}, _context{BuildServerTlsContext(_options)} {
  auto& listeners = Listeners::Get();
  absl::MutexLock lock{&listeners.mutex};
  listeners.all.insert(this);
}

ListenerTls::~ListenerTls() {
  auto& listeners = Listeners::Get();
  absl::MutexLock lock{&listeners.mutex};
  listeners.all.erase(this);
}

SslContext ListenerTls::Current() const {
  absl::ReaderMutexLock lock{&_mutex};
  SSL_CTX_up_ref(_context.get());
  return SslContext{_context.get()};
}

std::string ListenerTls::Reload() {
  SslContext context;
  try {
    context = BuildServerTlsContext(_options);
  } catch (const std::exception& exception) {
    return irs::pg::ToSqlError(exception).errmsg;
  }
  absl::MutexLock lock{&_mutex};
  _context.swap(context);
  return {};
}

std::vector<std::string> ReloadListenerTls() {
  std::vector<std::string> errors;
  auto& listeners = Listeners::Get();
  absl::MutexLock lock{&listeners.mutex};
  for (auto* listener : listeners.all) {
    if (auto error = listener->Reload(); !error.empty()) {
      errors.push_back(
        absl::StrCat("SSL configuration was not reloaded: ", error));
    }
  }
  return errors;
}

}  // namespace sdb::network
