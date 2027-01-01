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

#include "server/network/http/listen.hpp"

#include <absl/algorithm/container.h>
#include <absl/flags/flag.h>
#include <absl/strings/str_join.h>
#include <absl/time/time.h>

#include <chrono>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/system/timeout.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/transactions.hpp"
#include "server/network/http/auth.hpp"
#include "server/network/http/router.hpp"
#include "server/network/http/routes.hpp"
#include "server/network/http/session.hpp"
#include "server/network/listen_protocol.hpp"

ABSL_FLAG(std::string, http_cors_origins, "",
          "CORS allow-origin list for the HTTP/ES API: comma-separated origins "
          "or '*' (empty disables CORS). Echoes a listed Origin with "
          "credentials allowed, answers '*' without them, and answers "
          "preflight OPTIONS.");

ABSL_FLAG(
  absl::Duration, idle_session_timeout, absl::Seconds(75),
  "Close a session idle (between requests) longer than this. Drives the "
  "HTTP keep-alive idle timeout.");

ABSL_FLAG(absl::Duration, http_body_timeout, absl::Seconds(30),
          "Max time to read one HTTP request body.");

namespace sdb::network {
namespace {

void SetTimeouts() {
  static constexpr std::chrono::milliseconds kOff{0};
  if (const auto timeout = AuthTimeout(); timeout > kOff) {
    gHttpHeaderTimeout = timeout;
  }
  if (const auto timeout =
        irs::BoundedTimeout(absl::GetFlag(FLAGS_idle_session_timeout));
      timeout > kOff) {
    gHttpKeepAliveTimeout = timeout;
  }
  if (const auto timeout =
        irs::BoundedTimeout(absl::GetFlag(FLAGS_http_body_timeout));
      timeout > kOff) {
    gHttpBodyTimeout = timeout;
  }
}

std::shared_ptr<const ListenOptions> Parse(const ListenSpec& spec,
                                           std::span<const ListenParam> params,
                                           bool https) {
  const std::string_view url = spec.url;
  auto options = std::make_shared<HttpListenOptions>();
  options->https = https;
  std::string_view alone;
  for (const auto& [key, value] : params) {
    if (key == "api") {
      const auto* api = irs::Registry<http::Api>::Find(value);
      if (!api) {
        SDB_FATAL(GENERAL, "unknown api '", value, "' in endpoint '", url,
                  "' (known: ",
                  absl::StrJoin(irs::Registry<http::Api>::Names(), ", "), ")");
      }
      if (api->own_listener || !api->login) {
        alone = value;
      }
      if (!absl::c_linear_search(options->apis, api)) {
        options->apis.push_back(api);
      }
    } else if (key == "db") {
      options->database = irs::url::Decoded(value);
      if (options->database.empty()) {
        SDB_FATAL(GENERAL, "empty 'db' in endpoint '", url, "'");
      }
    } else if (key == "schema") {
      options->schema = irs::url::Decoded(value);
      if (options->schema.empty()) {
        SDB_FATAL(GENERAL, "empty 'schema' in endpoint '", url, "'");
      }
    } else if (key == "anonymous_role") {
      options->anonymous_role = irs::url::Decoded(value);
      if (options->anonymous_role.empty()) {
        SDB_FATAL(GENERAL, "empty 'anonymous_role' in endpoint '", url, "'");
      }
    } else if (key == "create_schema") {
      options->create_schema = ParseBoolParam(value, key, url);
    } else if (key == "sslmode") {
      SDB_FATAL(GENERAL, "'sslmode' is not valid on an http endpoint '", url,
                "' (http TLS is the scheme: use https://)");
    } else {
      SDB_FATAL(GENERAL, "unknown parameter '", key, "' in endpoint '", url,
                "'");
    }
  }
  if (!https && (!spec.cert.empty() || !spec.key.empty() || !spec.ca.empty())) {
    SDB_FATAL(GENERAL,
              "TLS material is not valid on a plaintext http endpoint '", url,
              "' (use https://)");
  }
  if (options->apis.empty()) {
    SDB_FATAL(GENERAL, "http endpoint '", url,
              "' requires ?api= (e.g. ?api=es); there is no default api");
  }
  if (!alone.empty() && options->apis.size() > 1) {
    SDB_FATAL(GENERAL, "api '", alone, "' in endpoint '", url,
              "' needs a listener of its own: serve the other apis on "
              "another endpoint");
  }
  return options;
}

std::shared_ptr<const ListenOptions> ParseHttp(
  const ListenSpec& spec, std::span<const ListenParam> params) {
  return Parse(spec, params, false);
}

std::shared_ptr<const ListenOptions> ParseHttps(
  const ListenSpec& spec, std::span<const ListenParam> params) {
  return Parse(spec, params, true);
}

class HttpListener final : public AcceptorBase {
 public:
  HttpListener(const ListenContext& context, const ListenSpec& spec)
    : _tls{HttpOptions(spec).https ? MakeTls(context, spec, {.required = true})
                                   : nullptr},
      _cors_origins{absl::GetFlag(FLAGS_http_cors_origins)},
      _deps{.router = _router} {
    const auto& options = HttpOptions(spec);
    http::AddRoutes(_router, options.apis);
    _deps.tls = _tls.get();
    _deps.active = &context.active;
    _deps.max_connections =
      spec.max_connections.value_or(context.max_connections);
    _deps.max_body_bytes = http::MaxBodyBytes(options.apis);
    _deps.login = absl::c_all_of(
      options.apis, [](const http::Api* api) { return api->login; });
    _deps.run_as = absl::c_any_of(
      options.apis, [](const http::Api* api) { return api->run_as; });
    _deps.cancel = &context.cancel;
    _deps.sessions = &context.sessions;
    _deps.cors_origins = _cors_origins;
    _deps.database = options.database;
    _deps.schema = options.schema;
    _deps.anonymous_role = options.anonymous_role;
    _deps.proxy = spec.proxy;
    _deps.proxy_from = spec.proxy_from;
    _deps.auth_timeout = AuthTimeout();
    _acceptor = std::make_shared<Acceptor<HttpSession>>(
      context.pool, spec.endpoint, _deps, MakeAcceptorOptions(spec));
    LogListening(spec, static_cast<bool>(_tls));
  }

  void Start() final { _acceptor->Start(); }

  void Stop() noexcept final { _acceptor->Stop(); }

 private:
  HttpRouter _router;
  std::unique_ptr<ListenerTls> _tls;
  std::string _cors_origins;
  HttpServerContext _deps;
  std::shared_ptr<AcceptorBase> _acceptor;
};

std::unique_ptr<AcceptorBase> ListenHttp(const ListenContext& context,
                                         const ListenSpec& spec) {
  const auto& options = HttpOptions(spec);
  const std::string_view database = options.database.empty()
                                      ? irs::StaticStrings::kDefaultDatabase
                                      : std::string_view{options.database};
  for (const auto* api : options.apis) {
    if (api->start) {
      api->start(spec);
    }
  }
  if (catalog::FindDatabase(*catalog::Transactions::Get().Published(),
                            database) == 0) {
    SDB_FATAL(GENERAL, "endpoint '", spec.url, "': database '", database,
              "' does not exist");
  }
  SetTimeouts();
  return std::make_unique<HttpListener>(context, spec);
}

SDB_LISTEN_PROTOCOL kHttp{"http", &ParseHttp, &ListenHttp};
SDB_LISTEN_PROTOCOL kHttps{"https", &ParseHttps, &ListenHttp};

}  // namespace

const HttpListenOptions& HttpOptions(const ListenSpec& spec) {
  return irs::utils::downCast<HttpListenOptions>(*spec.options);
}

}  // namespace sdb::network
