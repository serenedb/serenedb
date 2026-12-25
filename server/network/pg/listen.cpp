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

#include "network/pg/listen.h"

#include <absl/flags/flag.h>
#include <absl/strings/str_cat.h>
#include <sys/un.h>

#include <algorithm>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <memory>
#include <string>

#include "network/listen_protocol.h"
#include "network/pg/pg_wire_session.h"

ABSL_FLAG(uint64_t, pg_max_message_bytes, sdb::network::kDefaultMaxMessageBytes,
          "Maximum size of a single pg-wire message (statement text / bound "
          "parameter value). Bulk data should use COPY, which streams.");

namespace sdb::network {
namespace {

SslMode ParseSslMode(std::string_view value, std::string_view url) {
  if (value == "disable") {
    return SslMode::Disable;
  }
  if (value == "allow") {
    return SslMode::Allow;
  }
  if (value == "prefer") {
    return SslMode::Prefer;
  }
  if (value == "require") {
    return SslMode::Require;
  }
  if (value == "verify-ca") {
    return SslMode::VerifyCa;
  }
  if (value == "verify-full") {
    return SslMode::VerifyFull;
  }
  SDB_FATAL(GENERAL, "invalid sslmode in endpoint '", url, "': '", value, "'");
}

std::shared_ptr<const ListenOptions> ParsePg(
  const ListenSpec& spec, std::span<const ListenParam> params) {
  auto options = std::make_shared<PgListenOptions>();
  const bool is_unix = spec.transport == ListenTransport::Unix;
  for (const auto& [key, value] : params) {
    if (key == "sslmode") {
      if (is_unix) {
        SDB_FATAL(GENERAL, "'sslmode' is not valid on a unix endpoint '",
                  spec.url, "' (unix sockets never use TLS)");
      }
      options->sslmode = ParseSslMode(value, spec.url);
    } else if (key == "port") {
      if (!is_unix) {
        SDB_FATAL(GENERAL,
                  "'port' query is only for a unix pg socket (tcp uses "
                  "host:port) in endpoint '",
                  spec.url, "'");
      }
      const auto port = ParseUintParam(value, key, spec.url);
      if (port == 0 || port > std::numeric_limits<uint16_t>::max()) {
        SDB_FATAL(GENERAL, "invalid port '", value, "' in endpoint '", spec.url,
                  "': expected 1..65535");
      }
      options->unix_port = static_cast<uint16_t>(port);
    } else {
      SDB_FATAL(GENERAL, "unknown parameter '", key, "' in endpoint '",
                spec.url, "'");
    }
  }
  return options;
}

class PgListener final : public AcceptorBase {
 public:
  PgListener(const ListenContext& context, const ListenSpec& spec) {
    _deps.credentials = context.credentials;
    _deps.cancel = &context.cancel;
    _deps.max_message_bytes = static_cast<uint32_t>(std::min<uint64_t>(
      absl::GetFlag(FLAGS_pg_max_message_bytes), 0xFFFFFFFFull));
    _deps.active = &context.active;
    _deps.sessions = &context.sessions;
    _deps.max_connections =
      spec.max_connections.value_or(context.max_connections);
    _deps.auth_timeout = AuthTimeout();
    _deps.proxy = spec.proxy;
    _deps.proxy_from = spec.proxy_from;
    if (spec.transport == ListenTransport::Unix) {
      ListenOnUnix(context, spec);
    } else {
      ListenOnTcp(context, spec);
    }
  }

  void Start() final { _acceptor->Start(); }

  void Stop() noexcept final { _acceptor->Stop(); }

 private:
  void ListenOnUnix(const ListenContext& context, const ListenSpec& spec) {
    const auto& options = PgOptions(spec);
    std::string path = spec.unix_path;
    if (options.unix_port) {
      absl::StrAppend(&path, "/.s.PGSQL.", *options.unix_port);
    }
    const auto name = absl::StrCat(spec.unix_abstract ? "@" : "", path);
    constexpr auto kMaxNameSize = sizeof(sockaddr_un::sun_path) - 1;
    if (name.size() > kMaxNameSize) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
        ERR_MSG("unix socket path '", name, "' in endpoint '", spec.url,
                "' is too long (maximum ", kMaxNameSize, " bytes)"));
    }
    _deps.allow_cleartext_without_tls = true;
    _acceptor = std::make_shared<Acceptor<pg::PgWireSession, true>>(
      context.pool,
      asio_ns::local::stream_protocol::endpoint{
        spec.unix_abstract ? std::string(1, '\0') + path : path},
      _deps, MakeAcceptorOptions(spec));
    SDB_INFO(STARTUP, "listening on ", spec.url, " (unix:", name, ")");
  }

  void ListenOnTcp(const ListenContext& context, const ListenSpec& spec) {
    const auto sslmode = PgOptions(spec).sslmode;
    if (sslmode != SslMode::Disable) {
      _tls = MakeTls(context, spec,
                     {
                       .alpn = AlpnProtocol::Postgresql,
                       .required = RequireTls(sslmode),
                       .client_cert = RequireClientCert(sslmode),
                     });
    }
    _deps.tls = _tls.get();
    _deps.require_tls = RequireTls(sslmode) && _tls;
    _acceptor = std::make_shared<Acceptor<pg::PgWireSession>>(
      context.pool, spec.endpoint, _deps, MakeAcceptorOptions(spec));
    LogListening(spec, static_cast<bool>(_tls));
  }

  std::unique_ptr<ListenerTls> _tls;
  pg::PgServerContext _deps;
  std::shared_ptr<AcceptorBase> _acceptor;
};

std::unique_ptr<AcceptorBase> ListenPg(const ListenContext& context,
                                       const ListenSpec& spec) {
  return std::make_unique<PgListener>(context, spec);
}

SDB_LISTEN_PROTOCOL kPostgres{"postgres", &ParsePg, &ListenPg};
SDB_LISTEN_PROTOCOL kPostgresql{"postgresql", &ParsePg, &ListenPg};

}  // namespace

const PgListenOptions& PgOptions(const ListenSpec& spec) {
  return irs::utils::downCast<PgListenOptions>(*spec.options);
}

bool RequireTls(SslMode mode) {
  return mode == SslMode::Require || mode == SslMode::VerifyCa ||
         mode == SslMode::VerifyFull;
}

bool RequireClientCert(SslMode mode) {
  return mode == SslMode::VerifyCa || mode == SslMode::VerifyFull;
}

}  // namespace sdb::network
