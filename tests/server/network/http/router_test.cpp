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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <yaclib/async/future.hpp>
#include <yaclib/async/make.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/make.hpp>

#include "server/network/http/router.hpp"
#include "server/network/http/routes.hpp"

using namespace sdb;
using namespace sdb::network;

namespace {

// Identifiable handler: these tests assert which route Match() selects and what
// params it captures, not handler execution, so Handle is an unused stub.
class NamedHandler final : public HttpHandler {
 public:
  explicit NamedHandler(std::string name) : name{std::move(name)} {}

  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter&) override {
    return yaclib::MakeTask();
  }

  std::string name;
};

const NamedHandler* MatchRoute(HttpRouter& router, irs::http::Method method,
                               std::string_view target, HttpRequest& request,
                               RouteScratch& scratch) {
  request = HttpRequest{};
  request.method = method;
  request.target = target;
  return static_cast<const NamedHandler*>(
    router.Match(request, scratch).handler);
}

const http::Api* Api(std::string_view name) {
  return irs::Registry<http::Api>::Find(name);
}

std::unique_ptr<HttpHandler> MakeRegisteredHandler() {
  return std::make_unique<NamedHandler>("registered");
}

constexpr std::array kRegisteredRoutes{
  http::Route{irs::http::Method::Get, "/_registered/:item",
              MakeRegisteredHandler},
  http::Route{irs::http::Method::Post, "/_registered/:item",
              MakeRegisteredHandler, SessionScope::Request},
};

SDB_HTTP_API kRouterTestApi{"router-test", kRegisteredRoutes, uint64_t{7}};

}  // namespace

TEST(NetworkRouter, LiteralWildcardAndGroups) {
  HttpRouter router;
  router.Add(irs::http::Method::Get, "/_cluster/health",
             std::make_unique<NamedHandler>("health"));
  router.Add(irs::http::Method::Get, "/:index/_search",
             std::make_unique<NamedHandler>("search"));
  router.Add(irs::http::Method::Post, "/:index/_doc/:id",
             std::make_unique<NamedHandler>("doc"));
  router.Build();

  HttpRequest request;
  RouteScratch scratch;

  const auto* health = MatchRoute(router, irs::http::Method::Get,
                                  "/_cluster/health", request, scratch);
  ASSERT_NE(health, nullptr);
  EXPECT_EQ(health->name, "health");

  const auto* search = MatchRoute(router, irs::http::Method::Get,
                                  "/my-index/_search?q=x", request, scratch);
  ASSERT_NE(search, nullptr);
  EXPECT_EQ(search->name, "search");
  EXPECT_EQ(request.Param("index"), "my-index");

  const auto* doc = MatchRoute(router, irs::http::Method::Post,
                               "/books/_doc/42", request, scratch);
  ASSERT_NE(doc, nullptr);
  EXPECT_EQ(doc->name, "doc");
  EXPECT_EQ(request.Param("index"), "books");
  EXPECT_EQ(request.Param("id"), "42");
}

TEST(NetworkRouter, LiteralRoutesWinOverParams) {
  HttpRouter router;
  router.Add(irs::http::Method::Put, "/:index",
             std::make_unique<NamedHandler>("put"));
  router.Add(irs::http::Method::Put, "/_bulk",
             std::make_unique<NamedHandler>("put bulk"));
  router.Add(irs::http::Method::Post, "/_bulk",
             std::make_unique<NamedHandler>("bulk"));
  router.Add(irs::http::Method::Post, "/:index/_doc",
             std::make_unique<NamedHandler>("doc"));
  router.Build();

  HttpRequest request;
  RouteScratch scratch;
  const auto* put_bulk =
    MatchRoute(router, irs::http::Method::Put, "/_bulk", request, scratch);
  ASSERT_NE(put_bulk, nullptr);
  EXPECT_EQ(put_bulk->name, "put bulk");

  const auto* bulk =
    MatchRoute(router, irs::http::Method::Post, "/_bulk", request, scratch);
  ASSERT_NE(bulk, nullptr);
  EXPECT_EQ(bulk->name, "bulk");

  // No literal claims it, so a param captures it -- the handler decides
  // whether the name is legal rather than the router answering 404.
  const auto* put =
    MatchRoute(router, irs::http::Method::Put, "/_leading", request, scratch);
  ASSERT_NE(put, nullptr);
  EXPECT_EQ(put->name, "put");
  EXPECT_EQ(request.Param("index"), "_leading");

  const auto* doc =
    MatchRoute(router, irs::http::Method::Post, "/_odd/_doc", request, scratch);
  ASSERT_NE(doc, nullptr);
  EXPECT_EQ(doc->name, "doc");
  EXPECT_EQ(request.Param("index"), "_odd");
}

TEST(NetworkRouter, MethodAndPathMismatch) {
  HttpRouter router;
  router.Add(irs::http::Method::Get, "/:index/_search",
             std::make_unique<NamedHandler>("search"));
  router.Build();

  HttpRequest request;
  RouteScratch scratch;
  EXPECT_EQ(MatchRoute(router, irs::http::Method::Post, "/my-index/_search",
                       request, scratch),
            nullptr);
  EXPECT_EQ(MatchRoute(router, irs::http::Method::Get, "/my-index/_count",
                       request, scratch),
            nullptr);
}

TEST(NetworkRouter, LiteralPrefixFallsBackToParams) {
  HttpRouter router;
  router.Add(irs::http::Method::Get, "/_cluster/health",
             std::make_unique<NamedHandler>("health"));
  router.Add(irs::http::Method::Get, "/:index/_search",
             std::make_unique<NamedHandler>("search"));
  router.Add(irs::http::Method::Get, "/",
             std::make_unique<NamedHandler>("root"));
  router.Build();

  HttpRequest request;
  RouteScratch scratch;
  const auto* search = MatchRoute(router, irs::http::Method::Get,
                                  "/_cluster/_search", request, scratch);
  ASSERT_NE(search, nullptr);
  EXPECT_EQ(search->name, "search");
  EXPECT_EQ(request.Param("index"), "_cluster");
  const auto* root =
    MatchRoute(router, irs::http::Method::Get, "/", request, scratch);
  ASSERT_NE(root, nullptr);
  EXPECT_EQ(root->name, "root");
  for (const std::string_view target :
       {"", "_cluster/health", "/_cluster/health/", "//_search",
        "/_cluster//health", "/a/b/_search"}) {
    EXPECT_EQ(
      MatchRoute(router, irs::http::Method::Get, target, request, scratch),
      nullptr)
      << target;
    EXPECT_TRUE(request.params.empty()) << target;
  }
}

TEST(NetworkRouter, ParamsAndQueryArePercentDecoded) {
  HttpRouter router;
  router.Add(irs::http::Method::Get, "/:index/_doc/:id",
             std::make_unique<NamedHandler>("doc"));
  router.Build();

  HttpRequest request;
  RouteScratch scratch;
  ASSERT_NE(MatchRoute(router, irs::http::Method::Get,
                       "/logs%2A/_doc/a%2Fb+c%zz%4?q=x+y%21&empty=&flag"
                       "&%6Bey=v%3D1#fragment",
                       request, scratch),
            nullptr);
  EXPECT_EQ(request.Param("index"), "logs*");
  EXPECT_EQ(request.Param("id"), "a/b+c%zz%4");
  EXPECT_EQ(request.Query("q"), "x y!");
  EXPECT_EQ(request.Query("empty"), "");
  EXPECT_EQ(request.Query("flag"), "");
  EXPECT_EQ(request.Query("key"), "v=1");
  EXPECT_EQ(request.query.size(), 4u);

  ASSERT_NE(MatchRoute(router, irs::http::Method::Get, "/plain/_doc/1", request,
                       scratch),
            nullptr);
  EXPECT_EQ(request.Param("index").data(), request.target.data() + 1);
  EXPECT_TRUE(request.query.empty());
}

TEST(NetworkRouter, RouteTableIsFilteredByApi) {
  for (const auto name : irs::Registry<http::Api>::Names()) {
    for (const auto& route : Api(name)->routes) {
      HttpRouter router;
      router.Add(route.method, route.pattern, route.make());
      router.Build();
    }
  }

  HttpRouter otel;
  const std::array otel_only{Api("otel")};
  http::AddRoutes(otel, otel_only);
  HttpRequest request;
  RouteScratch scratch;
  request.method = irs::http::Method::Post;
  request.target = "/v1/logs";
  EXPECT_NE(otel.Match(request, scratch).handler, nullptr);
  request.target = "/mcp";
  EXPECT_EQ(otel.Match(request, scratch).handler, nullptr);
  request.target = "/_bulk";
  EXPECT_EQ(otel.Match(request, scratch).handler, nullptr);

  HttpRouter both;
  const std::array otel_and_mcp{Api("otel"), Api("mcp")};
  http::AddRoutes(both, otel_and_mcp);
  request.target = "/mcp";
  EXPECT_NE(both.Match(request, scratch).handler, nullptr);
  request.target = "/v1/traces";
  EXPECT_NE(both.Match(request, scratch).handler, nullptr);
  request.method = irs::http::Method::Put;
  request.target = "/my-index";
  EXPECT_EQ(both.Match(request, scratch).handler, nullptr);
}

TEST(NetworkRouter, RoutesKeepTheirSessionScope) {
  HttpRouter router;
  http::AddRoutes(router, std::array{Api("router-test")});
  HttpRequest request;
  RouteScratch scratch;
  request.method = irs::http::Method::Get;
  request.target = "/_registered/apples";
  const auto get = router.Match(request, scratch);
  ASSERT_NE(get.handler, nullptr);
  EXPECT_EQ(get.session, SessionScope::Connection);
  request.method = irs::http::Method::Post;
  const auto post = router.Match(request, scratch);
  ASSERT_NE(post.handler, nullptr);
  EXPECT_EQ(post.session, SessionScope::Request);
  request.method = irs::http::Method::Put;
  EXPECT_EQ(router.Match(request, scratch).handler, nullptr);
}

TEST(NetworkRouter, RegisteredApiServesItsRoutes) {
  const auto* api = Api("router-test");
  ASSERT_TRUE(api);
  EXPECT_FALSE(Api("router-test-missing"));
  EXPECT_TRUE(
    absl::c_linear_search(irs::Registry<http::Api>::Names(), "router-test"));
  EXPECT_EQ(http::MaxBodyBytes(std::array{api}), 7u);
  EXPECT_EQ(http::MaxBodyBytes(std::array{api, Api("mcp")}), uint64_t{4} << 20);

  HttpRouter router;
  http::AddRoutes(router, std::array{api});
  HttpRequest request;
  RouteScratch scratch;
  const auto* handler = MatchRoute(router, irs::http::Method::Get,
                                   "/_registered/apples", request, scratch);
  ASSERT_NE(handler, nullptr);
  EXPECT_EQ(handler->name, "registered");
  EXPECT_EQ(request.Param("item"), "apples");
  EXPECT_EQ(
    MatchRoute(router, irs::http::Method::Get, "/mcp", request, scratch),
    nullptr);
}

TEST(NetworkRouter, BodyLimitIsTheLargestOfTheApis) {
  EXPECT_EQ(http::MaxBodyBytes(std::array{Api("es")}), uint64_t{100} << 20);
  EXPECT_EQ(http::MaxBodyBytes(std::array{Api("otel")}), uint64_t{100} << 20);
  EXPECT_EQ(http::MaxBodyBytes(std::array{Api("mcp")}), uint64_t{4} << 20);
  EXPECT_EQ(http::MaxBodyBytes(std::array{Api("otel"), Api("mcp")}),
            uint64_t{100} << 20);
  EXPECT_EQ(http::MaxBodyBytes(std::array{Api("mcp"), Api("test")}),
            uint64_t{100} << 20);
}
