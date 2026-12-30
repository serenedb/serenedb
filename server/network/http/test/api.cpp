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

#include "server/network/http/api.hpp"

#include <array>
#include <memory>

#include "server/network/http/common.hpp"
#include "server/network/http/test/handlers.hpp"

namespace sdb::network::http::test {
namespace {

using irs::http::Method;

template<Endpoint E>
std::unique_ptr<HttpHandler> Handler() {
  return Make(E);
}

constexpr auto kRoutes = std::to_array<Route>({
  {Method::Post, "/test/echo", Handler<Endpoint::Echo>},
  {Method::Get, "/test/ping", Handler<Endpoint::Ping>},
  {Method::Get, "/test/bytes", Handler<Endpoint::Bytes>},
  {Method::Post, "/test/fuzz", Handler<Endpoint::Fuzz>},
  {Method::Get, "/test/status", Handler<Endpoint::Status>},
  {Method::Get, "/test/session_user", Handler<Endpoint::SessionUser>},
  {Method::Get, "/test/system_user", Handler<Endpoint::SystemUser>},
  {Method::Get, "/test/is_superuser", Handler<Endpoint::IsSuperuser>},
  {Method::Post, "/test/copy", Handler<Endpoint::Copy>, SessionScope::Request},
});

SDB_HTTP_API kTest{"test", kRoutes, kEsMaxBodyBytes};

constexpr auto kOpenRoutes = std::to_array<Route>({
  {Method::Get, "/test/ping", Handler<Endpoint::Ping>},
  {Method::Get, "/test/session_user", Handler<Endpoint::SessionUser>},
});

SDB_HTTP_API kOpen{"test-open", Api{.routes = kOpenRoutes, .login = false}};

}  // namespace
}  // namespace sdb::network::http::test
