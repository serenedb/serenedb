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

#include "network/http/es/settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <simdjson.h>

#include <algorithm>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <string>
#include <vector>

#include "connector/functions/es_mapping.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/es/parameters.hpp"
#include "network/http/es/source_filter.hpp"
#include "network/http/result_texts.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::network::http::es {
namespace {

// GET /_settings, /{index}/_settings, each with /{name}
class GetSettingsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    connector::EsIndicesOptions options;
    if (!ReadIndicesOptions(request, options, writer)) {
      co_return {};
    }
    const auto result = co_await RunSql(
      ctx,
      absl::StrCat("SELECT index, settings FROM sdb_es_indices(",
                   SqlLiteral(request.Param("index")), OptionArguments(options),
                   ")"),
      writer);
    if (!result) {
      co_return {};
    }
    const auto names = request.Param("name");
    const bool flat = QueryFlag(request, "flat_settings", false);
    const ColumnTexts indices{*result, 0, CellText::kSqlText};
    const ColumnTexts settings{*result, 1, CellText::kSqlText};
    sdb::utils::JsonBuilder sb;
    sb.StartObject();
    bool any = false;
    for (size_t row = 0; row < indices.size(); ++row) {
      sdb::utils::JsonBuilder shown;
      AppendSettings(shown, settings[row], names, flat);
      if (shown.View() == "{}") {
        continue;
      }
      if (std::exchange(any, true)) {
        sb.Comma();
      }
      sb.AppendQuoted(indices[row]);
      sb.AppendRaw(R"(:{"settings":)");
      sb.AppendRaw(shown.View());
      sb.AppendRaw("}");
    }
    sb.EndObject();
    WriteJson(writer, HttpStatus::Ok, sb.View());
    co_return {};
  }
};

// PUT /_settings, /{index}/_settings
class PutSettingsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    const auto index = request.Param("index");
    const auto body = ReadTextBody(request, writer);
    if (!body) {
      co_return {};
    }
    if (body->empty()) {
      WriteError(writer, HttpStatus::BadRequest, "parse_exception",
                 "request body is required");
      co_return {};
    }
    connector::EsIndicesOptions options;
    if (!ReadIndicesOptions(request, options, writer)) {
      co_return {};
    }
    const auto refuse = [&](const std::exception& ex) {
      auto failure = DescribeError(duckdb::ErrorData{ex}, index);
      if (failure.reason.starts_with("Validation Failed:")) {
        failure.type = "action_request_validation_exception";
      }
      WriteError(writer, failure.status, failure.type, failure.reason);
    };
    try {
      connector::PutEsSettings(*ctx.Connection().context, index, options,
                               QueryFlag(request, "preserve_existing", false),
                               *body);
    } catch (const std::exception& ex) {
      refuse(ex);
      co_return {};
    }
    WriteJson(writer, HttpStatus::Ok, R"({"acknowledged":true})");
    co_return {};
  }
};

}  // namespace

void AppendSettings(sdb::utils::JsonBuilder& sb, std::string_view settings,
                    std::string_view names, bool flat) {
  const std::vector<std::string_view> patterns =
    absl::StrSplit(names, ',', absl::SkipEmpty());
  sdb::utils::JsonParser json;
  sb.StartObject();
  if (json.Parse(settings) != simdjson::SUCCESS) {
    sb.EndObject();
    return;
  }
  bool first = true;
  std::vector<std::string> open;
  for (auto entry : json.Document().get_object()) {
    const auto name =
      absl::StrCat("index.", std::string_view{entry.unescaped_key()});
    const std::string_view value = entry.value().raw_json();
    if (!patterns.empty() && names != "_all" &&
        !absl::c_any_of(patterns, [&](std::string_view pattern) {
          return MatchesWildcard(name, pattern);
        })) {
      continue;
    }
    std::vector<std::string> path =
      flat ? std::vector{name} : absl::StrSplit(name, '.');
    const auto leaf = std::move(path.back());
    path.pop_back();
    const size_t common = absl::c_mismatch(open, path).first - open.begin();
    for (; open.size() > common; open.pop_back()) {
      sb.EndObject();
    }
    if (!std::exchange(first, false)) {
      sb.Comma();
    }
    for (; open.size() < path.size(); open.push_back(path[open.size()])) {
      sb.AppendQuoted(path[open.size()]);
      sb.Colon();
      sb.StartObject();
    }
    sb.AppendQuoted(leaf);
    sb.Colon();
    sb.AppendRaw(value);
  }
  for (; !open.empty(); open.pop_back()) {
    sb.EndObject();
  }
  sb.EndObject();
}

std::unique_ptr<HttpHandler> MakeSettings(Endpoint endpoint) {
  switch (endpoint) {
    case Endpoint::GetSettings:
      return std::make_unique<GetSettingsHandler>();
    case Endpoint::PutSettings:
      return std::make_unique<PutSettingsHandler>();
    default:
      SDB_UNREACHABLE();
  }
}

}  // namespace sdb::network::http::es
