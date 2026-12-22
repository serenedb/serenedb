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

#include "network/http/router.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_split.h>
#include <simdutf.h>

#include <algorithm>
#include <iresearch/icu/text/text_utf8.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <string>
#include <string_view>
#include <utility>

namespace sdb::network {
namespace {

std::string_view Decode(std::string_view raw, bool plus_is_space,
                        std::string& decoded) {
  const size_t percent = raw.find('%');
  const bool plus = plus_is_space && raw.contains('+');
  if (percent == std::string_view::npos && !plus) {
    return raw;
  }
  std::string value{raw};
  if (plus) {
    absl::c_replace(value, '+', ' ');
  }
  if (percent != std::string_view::npos) {
    value = ada::unicode::percent_decode(value, percent);
  }
  const size_t begin = decoded.size();
  if (simdutf::validate_utf8(value.data(), value.size())) {
    decoded.append(value);
  } else {
    std::vector<uint32_t> characters;
    duckdb::text::DecodeUtf8(value, characters);
    duckdb::text::AppendUtf8(characters.data(), characters.size(), decoded);
  }
  return std::string_view{decoded}.substr(begin);
}

}  // namespace

void HttpRouter::Add(HttpMethod method, std::string_view pattern,
                     std::unique_ptr<HttpHandler> handler,
                     SessionScope session) {
  SDB_ASSERT(pattern.starts_with('/') &&
               pattern.find_first_of("(){}*?+") == std::string_view::npos,
             "HTTP route pattern must be '/'-separated literal and ':name' "
             "segments: '",
             pattern, "'");
  auto& routes = _methods[static_cast<size_t>(method)];
  if (absl::c_linear_search(routes.patterns, pattern)) {
    return;
  }
  routes.patterns.emplace_back(pattern);
  routes.targets.push_back(
    {.handler = _handlers.emplace_back(std::move(handler)).get(),
     .session = session});
}

void HttpRouter::Build() {
  for (auto& routes : _methods) {
    if (routes.patterns.empty()) {
      continue;
    }
    auto list = ada::parse_url_pattern_list<AdaRe2Provider>(routes.patterns);
    SDB_ASSERT(list, "invalid HTTP route pattern");
    routes.list = std::move(*list);
  }
}

RouteTarget HttpRouter::Match(HttpRequest& request,
                              RouteScratch& scratch) const {
  const std::string_view target = request.target;
  scratch.params.clear();
  scratch.query.clear();
  scratch.decoded.clear();
  if (scratch.decoded.capacity() < target.size()) {
    scratch.decoded.reserve(
      std::max(target.size(), 2 * scratch.decoded.capacity()));
  }
  const size_t cut = target.find_first_of("?#");
  if (cut != std::string_view::npos && target[cut] == '?') {
    auto raw = target.substr(cut + 1);
    raw = raw.substr(0, raw.find('#'));
    for (const std::string_view pair :
         absl::StrSplit(raw, '&', absl::SkipEmpty())) {
      const size_t eq = pair.find('=');
      scratch.query.push_back(
        {.name = Decode(pair.substr(0, eq), true, scratch.decoded),
         .value = eq == std::string_view::npos
                    ? std::string_view{""}
                    : Decode(pair.substr(eq + 1), true, scratch.decoded)});
    }
  }
  request.query = scratch.query;
  request.params = {};
  const auto path = target.substr(0, cut);
  if (!path.starts_with('/')) {
    return {};
  }
  const auto& routes = _methods[static_cast<size_t>(request.method)];
  const auto match = routes.list.match(path);
  if (!match.has_match()) {
    return {};
  }
  SDB_ASSERT(!match.regexp_route && !match.captures_truncated);
  const auto& names = routes.list.group_names(match.route_index);
  irs::containers::ReserveMore(scratch.params, match.capture_count);
  for (uint32_t i = 0; i != match.capture_count; ++i) {
    const auto& capture = match.captures[i];
    scratch.params.push_back(
      {.name = names[i],
       .value = Decode(path.substr(capture.offset, capture.length), false,
                       scratch.decoded)});
  }
  request.params = scratch.params;
  return routes.targets[match.route_index];
}

}  // namespace sdb::network
