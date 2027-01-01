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

#include <ada.h>

#include <array>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/network/http/ada_re2_provider.hpp"
#include "server/network/http/handler.hpp"

namespace sdb::network {

struct RouteTarget {
  HttpHandler* handler = nullptr;
  SessionScope session = SessionScope::Connection;
};

struct RouteScratch {
  std::vector<HttpParam> params;
  std::vector<HttpParam> query;
  std::string decoded;
};

class HttpRouter {
 public:
  void Add(irs::http::Method method, std::string_view pattern,
           std::unique_ptr<HttpHandler> handler,
           SessionScope session = SessionScope::Connection);

  void Build();

  RouteTarget Match(HttpRequest& request, RouteScratch& scratch) const;

 private:
  struct Routes {
    std::vector<std::string_view> patterns;
    std::vector<RouteTarget> targets;
    ada::url_pattern_list<AdaRe2Provider> list;
  };

  std::array<Routes, magic_enum::enum_count<irs::http::Method>()> _methods;
  std::vector<std::unique_ptr<HttpHandler>> _handlers;
};

}  // namespace sdb::network
