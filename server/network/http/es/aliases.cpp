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

#include "network/http/es/aliases.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <simdjson.h>

#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_write.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/es/indices.h"
#include "network/http/prepared_source.h"
#include "network/http/result_texts.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::network::http::es {
namespace {

void WriteAliasError(HttpResponseWriter& writer,
                     const duckdb::ErrorData& error) {
  auto failure = DescribeError(error, {});
  switch (irs::pg::ToSqlError(error).errcode) {
    case ERRCODE_UNDEFINED_OBJECT:
      failure.status = HttpStatus::NotFound;
      failure.type = "aliases_not_found_exception";
      break;
    default:
      break;
  }
  WriteError(writer, failure.status, failure.type, failure.reason);
}

QueryTask UpdateAliases(RequestContext& ctx, std::string_view actions,
                        HttpResponseWriter& writer) {
  const auto sql =
    absl::StrCat("CALL sdb_es_update_aliases(", SqlLiteral(actions), ")");
  constexpr int kAttempts = 64;
  for (int attempt = 1;; ++attempt) {
    auto result = co_await ctx.RunQuery(sql, true);
    if (!result->HasError()) {
      co_return result;
    }
    if (attempt == kAttempts || connector::ResultErrcode(*result) !=
                                  ERRCODE_T_R_SERIALIZATION_FAILURE) {
      WriteAliasError(writer, result->GetErrorObject());
      co_return nullptr;
    }
  }
}

void AppendNames(sdb::utils::JsonBuilder& sb, std::string_view key,
                 std::string_view expression) {
  sb.AppendQuoted(key);
  sb.AppendRaw(":[");
  bool first = true;
  for (const std::string_view name : absl::StrSplit(expression, ',')) {
    if (!std::exchange(first, false)) {
      sb.Comma();
    }
    sb.AppendQuoted(name);
  }
  sb.EndArray();
}

constexpr std::string_view kAcknowledged =
  R"({"acknowledged":true,"errors":false})";

class UpdateAliasesHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    const auto body = FlattenBody(request.body);
    if (body.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "parse_exception",
                 "request body is required");
      co_return {};
    }
    const auto result = co_await UpdateAliases(ctx, body, writer);
    if (!result) {
      co_return {};
    }
    const auto found = ColumnValues<bool>(*result, 3);
    if (absl::c_all_of(found, [](bool value) { return value; })) {
      WriteJson(writer, HttpStatus::Ok, kAcknowledged);
      co_return {};
    }
    const ColumnTexts types{*result, 0, CellText::kSqlText};
    const ColumnTexts indices{*result, 1, CellText::kSqlText};
    const ColumnTexts aliases{*result, 2, CellText::kSqlText};
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"acknowledged":true,"errors":true,"action_results":[)");
    for (size_t row = 0; row < found.size(); ++row) {
      sb.AppendRaw(row == 0 ? R"({"action":{"type":)"
                            : R"(,{"action":{"type":)");
      sb.AppendQuoted(types[row]);
      sb.AppendRaw(R"(,"indices":)");
      sb.AppendRaw(indices[row]);
      sb.AppendRaw(R"(,"aliases":)");
      sb.AppendRaw(aliases[row]);
      sb.AppendRaw(found[row] ? R"(},"status":200})"
                              : R"(},"status":404,"error":{"type":)"
                                R"("aliases_not_found_exception","reason":)");
      if (!found[row]) {
        std::string names{aliases[row]};
        std::erase(names, '"');
        sb.AppendQuoted(absl::StrCat("aliases ", names, " missing"));
        sb.AppendRaw("}}");
      }
    }
    sb.AppendRaw("]}");
    WriteJson(writer, HttpStatus::Ok, sb.View());
    co_return {};
  }
};

// The path names what the body doesn't: PUT /{index}/_alias/{name} and its
// shorter forms.
class PutAliasHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"actions":[{"add":{)");
    std::string_view separator;
    if (const auto index = request.Param("index"); !index.empty()) {
      AppendNames(sb, "indices", index);
      separator = ",";
    }
    if (const auto name = request.Param("name"); !name.empty()) {
      sb.AppendRaw(separator);
      sb.AppendRaw(R"("alias":)");
      sb.AppendQuoted(name);
      separator = ",";
    }
    if (const auto body = FlattenBody(request.body); !body.empty()) {
      try {
        utils::JsonParser json;
        simdjson::ondemand::object object;
        if (json.Parse(body) != simdjson::SUCCESS ||
            json.Document().get_object().get(object) != simdjson::SUCCESS) {
          WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
                     "request body must be a JSON object");
          co_return {};
        }
        for (auto field : object) {
          sb.AppendRaw(std::exchange(separator, ","));
          sb.AppendQuoted(std::string_view{field.unescaped_key()});
          sb.Colon();
          simdjson::ondemand::value value = field.value();
          sb.AppendRaw(std::string_view{value.raw_json()});
        }
      } catch (const simdjson::simdjson_error& e) {
        WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
                   e.what());
        co_return {};
      }
    }
    sb.AppendRaw("}}]}");
    if (co_await UpdateAliases(ctx, sb.View(), writer)) {
      WriteJson(writer, HttpStatus::Ok, kAcknowledged);
    }
    co_return {};
  }
};

class DeleteAliasHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"actions":[{"remove":{)");
    AppendNames(sb, "indices", request.Param("index"));
    sb.Comma();
    AppendNames(sb, "aliases", request.Param("name"));
    sb.AppendRaw("}}]}");
    if (co_await UpdateAliases(ctx, sb.View(), writer)) {
      WriteJson(writer, HttpStatus::Ok, kAcknowledged);
    }
    co_return {};
  }
};

class GetAliasHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        HttpResponseWriter& writer) final {
    connector::EsIndicesOptions options;
    if (!ReadIndicesOptions(request, options, writer)) {
      co_return {};
    }
    const auto name = request.Param("name");
    const auto result = co_await RunSql(
      ctx,
      absl::StrCat("CALL sdb_es_aliases(", SqlLiteral(request.Param("index")),
                   ", ", name.empty() ? "NULL" : SqlLiteral(name),
                   OptionArguments(options), ")"),
      writer);
    if (!result) {
      co_return {};
    }
    const AliasRows rows{*result};
    std::vector<std::string> missing;
    if (!name.empty()) {
      std::vector<std::string> found;
      found.reserve(rows.aliases.size());
      for (size_t row = 0; row < rows.aliases.size(); ++row) {
        found.emplace_back(rows.aliases[row]);
      }
      missing = connector::EsAliasFilter{name}.Missing(found);
    }
    sdb::utils::JsonBuilder sb;
    sb.StartObject();
    if (!missing.empty()) {
      sb.AppendRaw(R"("error":)");
      sb.AppendQuoted(
        absl::StrCat(missing.size() == 1 ? "alias [" : "aliases [",
                     absl::StrJoin(missing, ","), "] missing"));
      sb.AppendRaw(R"(,"status":404)");
    }
    for (size_t row = 0; row < rows.indices.size();) {
      if (row != 0 || !missing.empty()) {
        sb.Comma();
      }
      sb.AppendQuoted(rows.indices[row]);
      sb.AppendRaw(":{");
      rows.Append(row, sb);
      sb.EndObject();
    }
    sb.EndObject();
    WriteJson(writer, missing.empty() ? HttpStatus::Ok : HttpStatus::NotFound,
              sb.View());
    co_return {};
  }
};

}  // namespace

AliasRows::AliasRows(duckdb::QueryResult& result)
  : indices{result, 0, CellText::kSqlText},
    aliases{result, 1, CellText::kSqlText},
    writes{result, 2, CellText::kEsJson},
    filters{result, 3, CellText::kSqlText} {}

void AliasRows::Append(size_t& row, sdb::utils::JsonBuilder& sb) const {
  sb.AppendRaw(R"("aliases":{)");
  const auto index = indices[row];
  bool first = true;
  for (; row < indices.size() && indices[row] == index; ++row) {
    if (aliases.IsNull(row)) {
      continue;
    }
    if (!std::exchange(first, false)) {
      sb.Comma();
    }
    sb.AppendQuoted(aliases[row]);
    sb.AppendRaw(":{");
    if (!filters.IsNull(row)) {
      sb.AppendRaw(R"("filter":)");
      sb.AppendRaw(filters[row]);
      if (!writes.IsNull(row)) {
        sb.Comma();
      }
    }
    if (!writes.IsNull(row)) {
      sb.AppendRaw(R"("is_write_index":)");
      sb.AppendRaw(writes[row]);
    }
    sb.EndObject();
  }
  sb.EndObject();
}

std::unique_ptr<HttpHandler> MakeAliases(Endpoint endpoint) {
  switch (endpoint) {
    case Endpoint::GetAlias:
      return std::make_unique<GetAliasHandler>();
    case Endpoint::PutAlias:
      return std::make_unique<PutAliasHandler>();
    case Endpoint::DeleteAlias:
      return std::make_unique<DeleteAliasHandler>();
    case Endpoint::UpdateAliases:
      return std::make_unique<UpdateAliasesHandler>();
    default:
      SDB_UNREACHABLE();
  }
}

}  // namespace sdb::network::http::es
