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
#include "server/network/http/es/handlers.hpp"

namespace sdb::network::http::es {
namespace {

using irs::http::Method;

template<Endpoint E>
std::unique_ptr<HttpHandler> Handler() {
  return Make(E);
}

constexpr auto kRoutes = std::to_array<Route>({
  {Method::Get, "/", Handler<Endpoint::Root>},
  {Method::Head, "/", Handler<Endpoint::Root>},
  {Method::Get, "/_cluster/health", Handler<Endpoint::Health>},
  {Method::Get, "/_cat/indices", Handler<Endpoint::CatIndices>},
  {Method::Get, "/_cat/count", Handler<Endpoint::CatCount>},
  {Method::Get, "/_security/_authenticate", Handler<Endpoint::Authenticate>},
  {Method::Post, "/_bulk", Handler<Endpoint::Bulk>},
  {Method::Put, "/_bulk", Handler<Endpoint::Bulk>},
  {Method::Get, "/_nodes/stats", Handler<Endpoint::NodesStats>},
  {Method::Get, "/_nodes/stats/:metric", Handler<Endpoint::NodesStats>},
  {Method::Put, "/_cluster/settings", Handler<Endpoint::ClusterSettings>},
  {Method::Get, "/_cluster/settings", Handler<Endpoint::ClusterSettings>},
  {Method::Get, "/_cluster/health/:index", Handler<Endpoint::Health>},
  {Method::Get, "/_stats", Handler<Endpoint::IndexStats>},
  {Method::Get, "/:index/_stats", Handler<Endpoint::IndexStats>},
  {Method::Get, "/:index/_stats/:metric", Handler<Endpoint::IndexStats>},
  {Method::Post, "/_forcemerge", Handler<Endpoint::ForceMerge>},
  {Method::Post, "/:index/_forcemerge", Handler<Endpoint::ForceMerge>},
  {Method::Post, "/_refresh", Handler<Endpoint::Refresh>},
  {Method::Get, "/_refresh", Handler<Endpoint::Refresh>},
  {Method::Put, "/:index", Handler<Endpoint::CreateIndex>},
  {Method::Delete, "/:index", Handler<Endpoint::DeleteIndex>},
  {Method::Head, "/:index", Handler<Endpoint::IndexExists>},
  {Method::Get, "/:index", Handler<Endpoint::IndexInfo>},
  {Method::Get, "/:index/_mapping", Handler<Endpoint::Mapping>},
  {Method::Post, "/:index/_bulk", Handler<Endpoint::Bulk>},
  {Method::Put, "/:index/_bulk", Handler<Endpoint::Bulk>},
  {Method::Post, "/:index/_doc", Handler<Endpoint::Doc>},
  {Method::Post, "/:index/_doc/:id", Handler<Endpoint::Doc>},
  {Method::Put, "/:index/_doc/:id", Handler<Endpoint::Doc>},
  {Method::Get, "/:index/_doc/:id", Handler<Endpoint::GetDoc>},
  {Method::Head, "/:index/_doc/:id", Handler<Endpoint::ExistsDoc>},
  {Method::Get, "/:index/_source/:id", Handler<Endpoint::GetSource>},
  {Method::Get, "/_mget", Handler<Endpoint::Mget>},
  {Method::Post, "/_mget", Handler<Endpoint::Mget>},
  {Method::Get, "/:index/_mget", Handler<Endpoint::Mget>},
  {Method::Post, "/:index/_mget", Handler<Endpoint::Mget>},
  {Method::Post, "/:index/_refresh", Handler<Endpoint::Refresh>},
  {Method::Get, "/:index/_refresh", Handler<Endpoint::Refresh>},
  {Method::Get, "/:index/_count", Handler<Endpoint::Count>},
  {Method::Post, "/:index/_count", Handler<Endpoint::Count>},
  {Method::Get, "/:index/_explain/:id", Handler<Endpoint::Explain>},
  {Method::Post, "/:index/_explain/:id", Handler<Endpoint::Explain>},
  {Method::Get, "/:index/_search", Handler<Endpoint::Search>},
  {Method::Post, "/:index/_search", Handler<Endpoint::Search>},
  {Method::Get, "/_search/scroll", Handler<Endpoint::Scroll>},
  {Method::Post, "/_search/scroll", Handler<Endpoint::Scroll>},
  {Method::Delete, "/_search/scroll", Handler<Endpoint::ClearScroll>},
});

SDB_HTTP_API kEs{"es", Api{.routes = kRoutes,
                           .max_body_bytes = kEsMaxBodyBytes,
                           .own_listener = true,
                           .run_as = true}};

}  // namespace
}  // namespace sdb::network::http::es
