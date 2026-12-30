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
#include "server/network/http/mcp/handlers.hpp"

namespace sdb::network::http::mcp {
namespace {

using irs::http::Method;

template<Endpoint E>
std::unique_ptr<HttpHandler> Handler() {
  return Make(E);
}

constexpr auto kRoutes = std::to_array<Route>({
  {Method::Post, "/mcp", Handler<Endpoint::Rpc>},
  {Method::Get, "/mcp", Handler<Endpoint::MethodNotAllowed>},
  {Method::Delete, "/mcp", Handler<Endpoint::MethodNotAllowed>},
  {Method::Put, "/mcp", Handler<Endpoint::MethodNotAllowed>},
  {Method::Head, "/mcp", Handler<Endpoint::MethodNotAllowed>},
});

SDB_HTTP_API kMcp{"mcp", kRoutes, kMcpMaxBodyBytes};

}  // namespace
}  // namespace sdb::network::http::mcp
