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

#include "network/http/es/handlers.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <array>
#include <chrono>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/pg/types/float.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/async/make.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/make.hpp>

#include "connector/functions/es.h"
#include "connector/functions/es_bulk.h"
#include "connector/functions/es_write.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/es/dsl.h"
#include "network/http/es/source_filter.h"
#include "network/http/handler.h"
#include "network/http/prepared_source.h"
#include "network/http/result_texts.h"
#include "pg/connection_context.h"
#include "server/utils/simdjson_sink.h"
#include "utils/json_builder.h"

namespace sdb::network::http::es {
namespace {

// One es_*() call per request, driven cooperatively (RunQuery yields the
// scheduler worker between executor slices). A failed call has already been
// written out as an ES error envelope when this resolves null.
yaclib::Task<std::unique_ptr<duckdb::QueryResult>> RunSql(
  RequestContext& ctx, std::string_view sql, http::HttpResponseWriter& writer,
  std::string_view index = {}, bool writes = false) {
  auto result = co_await ctx.RunQuery(sql, writes);
  if (result->HasError()) {
    WriteSqlError(writer, result->GetErrorObject(), index);
    co_return nullptr;
  }
  co_return std::move(result);
}

std::optional<std::string> ReadTextBody(const HttpRequest& request,
                                        http::HttpResponseWriter& writer) {
  auto body = FlattenBody(request.body);
  if (!irs::utf8_utils::IsValid(body.data(), body.size())) {
    WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
               "request body must be valid UTF-8");
    return std::nullopt;
  }
  return body;
}

int64_t TookMs(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
           std::chrono::steady_clock::now() - start)
    .count();
}

void AppendScore(sdb::utils::JsonBuilder& sb, float score) {
  char buffer[irs::pg::kNumberStrMaxLen];
  const auto* end =
    duckdb::NumberText::WriteFloat<duckdb::NumberText::Postgres>(score, buffer);
  const std::string_view text{buffer, static_cast<size_t>(end - buffer)};
  sb.AppendRaw(text);
  if (absl::c_all_of(text, absl::ascii_isdigit)) {
    sb.AppendRaw(".0");
  }
}

void AppendConstantExplanation(sdb::utils::JsonBuilder& sb, float score) {
  sb.AppendRaw(R"({"value":)");
  AppendScore(sb, score);
  sb.AppendRaw(
    R"(,"description":"score of the clauses without full text","details":[]})");
}

// text explains the full-text clauses; empty = there are none.
void AppendExplanation(sdb::utils::JsonBuilder& sb, std::string_view text,
                       float score, float constant) {
  if (text.empty()) {
    AppendConstantExplanation(sb, constant);
    return;
  }
  if (constant == 0) {
    sb.AppendRaw(text);
    return;
  }
  sb.AppendRaw(R"({"value":)");
  AppendScore(sb, score);
  sb.AppendRaw(R"(,"description":"sum of:","details":[)");
  sb.AppendRaw(text);
  sb.AppendRaw(",");
  AppendConstantExplanation(sb, constant);
  sb.AppendRaw("]}");
}

using connector::EsAction;
using connector::EsBulkInput;
using connector::EsResult;
using connector::EsWriteItem;

constexpr int kWriteAttempts = 256;

class HttpWriter final : public connector::EsWriter {
 public:
  explicit HttpWriter(RequestContext& ctx)
    : EsWriter{*ctx.Connection().context, true}, _ctx{ctx} {}

 private:
  Query Execute(connector::EsStatement statement,
                const EsBulkInput& input) final {
    auto prepared =
      PrepareCached(_ctx, PreparedSlotId::EsBulk, statement.Key(),
                    [&](duckdb::Connection& connection) {
                      const auto types = statement.Types();
                      return connection.Prepare(statement.Build(), &types);
                    });
    if (prepared.error) {
      co_return std::make_unique<duckdb::QueryResult>(
        std::move(*prepared.error));
    }
    auto& connection = ConnectionContext::Get(*_ctx.Connection().context);
    connection.SetSideChannel(&input);
    const absl::Cleanup clear = [&] {
      connection.SetSideChannel<const EsBulkInput>(nullptr);
    };
    for (int attempt = 1;; ++attempt) {
      auto result =
        co_await _ctx.RunPrepared(*prepared.statement, statement.Values(input));
      if (attempt == kWriteAttempts || connector::ResultErrcode(*result) !=
                                         ERRCODE_T_R_SERIALIZATION_FAILURE) {
        co_return result;
      }
    }
  }

  RequestContext& _ctx;
};

EsError DescribeWriteError(const EsWriteItem& item) {
  auto error = DescribeError(*item.error, item.index);
  if (error.type == "mapper_parsing_exception") {
    error.type = "document_parsing_exception";
  }
  return error;
}

HttpStatus AppendWriteResult(sdb::utils::JsonBuilder& sb,
                             const EsWriteItem& item, bool bulk) {
  sb.AppendRaw(R"({"_index":)");
  sb.AppendQuoted(item.index);
  sb.AppendRaw(R"(,"_id":)");
  sb.AppendQuoted(item.id);
  auto status = HttpStatus::Ok;
  if (item.error) {
    const auto error = DescribeWriteError(item);
    status = error.status;
    sb.AppendRaw(R"(,"error":{"type":)");
    sb.AppendQuoted(error.type);
    sb.AppendRaw(R"(,"reason":)");
    sb.AppendQuoted(error.reason);
    sb.EndObject();
  } else {
    if (item.result == EsResult::Created) {
      status = HttpStatus::Created;
    } else if (item.result == EsResult::NotFound) {
      status = HttpStatus::NotFound;
    }
    static const auto kResults = [] {
      std::array<std::string, magic_enum::enum_count<EsResult>()> results;
      for (const auto result : magic_enum::enum_values<EsResult>()) {
        results[std::to_underlying(result)] = absl::StrCat(
          R"(,"_version":1,"result":")", irs::SnakeCaseName(result),
          R"(","_shards":{"total":1,"successful":1,"failed":0},)"
          R"("_seq_no":0,"_primary_term":1)");
      }
      return results;
    }();
    sb.AppendRaw(kResults[std::to_underlying(item.result)]);
  }
  if (bulk) {
    sb.AppendRaw(R"(,"status":)");
    sb.Append(std::to_underlying(status));
  }
  sb.EndObject();
  return status;
}

constexpr size_t kBulkResponseFlushBytes = 64 << 10;
constexpr size_t kBulkItemReserve = 4 << 10;
constexpr std::string_view kBulkItemTail =
  R"(","_version":1,"result":"created","_shards":{"total":1,)"
  R"("successful":1,"failed":0},"_seq_no":0,"_primary_term":1,)"
  R"("status":201}})";

std::string_view BulkItemHead(const connector::EsBulkItem& item) {
  return item.create ? R"({"create":{"_index":)" : R"({"index":{"_index":)";
}

std::string_view BulkItemId(const connector::EsBulkItem& item) {
  return item.id.empty()
           ? std::string_view{item.generated.data(), item.generated.size()}
           : item.id;
}

size_t BulkItemSize(const connector::EsBulkItem& item, std::string_view index) {
  return BulkItemHead(item).size() + index.size() + BulkItemId(item).size() +
         kBulkItemTail.size();
}

void AppendBulkItem(std::string& out, const connector::EsBulkItem& item,
                    std::string_view index) {
  absl::StrAppend(&out, BulkItemHead(item), index, BulkItemId(item),
                  kBulkItemTail);
}

yaclib::Task<> WriteGroupedBulk(http::HttpResponseWriter& writer,
                                const connector::EsBatch& batch,
                                std::chrono::steady_clock::time_point start) {
  const bool errors = absl::c_any_of(
    batch.items, [](const auto& item) -> bool { return !!item.error; });
  sdb::utils::JsonBuilder sb{kBulkResponseFlushBytes};
  sb.AppendRaw(R"({"took":)");
  sb.Append(TookMs(start));
  sb.AppendRaw(R"(,"errors":)");
  sb.Append(errors);
  sb.AppendRaw(R"(,"items":[)");
  writer.WriteHeadChunked(HttpStatus::Ok, kJsonContentType, kProductHeader);
  for (const auto& item : batch.items) {
    if (&item != &batch.items.front()) {
      sb.Comma();
    }
    sb.AppendRaw(R"({")");
    sb.AppendRaw(irs::SnakeCaseName(item.action));
    sb.AppendRaw(R"(":)");
    AppendWriteResult(sb, item, true);
    sb.EndObject();
    if (sb.Size() >= kBulkResponseFlushBytes) {
      writer.Write(sb.View());
      sb.Clear();
      co_await writer.Drain();
      if (writer.Broken()) {
        co_return {};
      }
    }
  }
  sb.AppendRaw("]}");
  writer.Write(sb.View());
  writer.Finish();
  co_return {};
}

bool RefusesPipeline(const HttpRequest& request,
                     http::HttpResponseWriter& writer) {
  const auto pipeline = request.Query("pipeline");
  if (pipeline.empty()) {
    return false;
  }
  WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
             absl::StrCat("pipeline with id [", pipeline, "] does not exist"));
  return true;
}

class BulkHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    if (RefusesPipeline(request, writer)) {
      co_return {};
    }
    const auto padded = std::make_shared<const std::string>(
      FlattenBody(request.body, simdjson::SIMDJSON_PADDING));
    const auto start = std::chrono::steady_clock::now();
    connector::EsBulkResult output;
    try {
      HttpWriter writes{ctx};
      co_await writes.ApplyBulk(request.Param("index"), padded, output);
    } catch (const irs::SqlException& ex) {
      if (ex.error().errcode == ERRCODE_DATA_EXCEPTION) {
        WriteError(writer, HttpStatus::BadRequest,
                   "action_request_validation_exception", ex.error().errmsg);
      } else {
        WriteSqlError(writer, duckdb::ErrorData{ex});
      }
      co_return {};
    } catch (const std::exception& e) {
      WriteSqlError(writer, duckdb::ErrorData{e});
      co_return {};
    }
    if (!output.batch.items.empty()) {
      co_await WriteGroupedBulk(writer, output.batch, start);
      co_return {};
    }
    const auto& index = output.index;
    const auto& items = output.created;
    const std::string head = absl::StrCat("{\"took\":", TookMs(start),
                                          ",\"errors\":false,\"items\":[");
    static constexpr std::string_view kTail = "]}";
    sdb::utils::JsonBuilder index_json;
    index_json.AppendQuoted(index);
    index_json.AppendRaw(R"(,"_id":")");
    const std::string_view index_token = index_json.View();
    size_t length = head.size() + kTail.size();
    size_t count = 0;
    for (const auto& chunk : items) {
      for (const auto& item : chunk) {
        length += BulkItemSize(item, index_token);
      }
      count += chunk.size();
    }
    length += count == 0 ? 0 : count - 1;
    writer.WriteHead(HttpStatus::Ok, kJsonContentType, length, kProductHeader);
    std::string staging = head;
    staging.reserve(kBulkResponseFlushBytes + kBulkItemReserve);
    bool first = true;
    for (const auto& chunk : items) {
      for (const auto& item : chunk) {
        if (!std::exchange(first, false)) {
          staging.push_back(',');
        }
        AppendBulkItem(staging, item, index_token);
        if (staging.size() >= kBulkResponseFlushBytes) {
          writer.Write(staging);
          staging.clear();
          co_await writer.Drain();
          if (writer.Broken()) {
            co_return {};
          }
        }
      }
    }
    staging.append(kTail);
    writer.Write(staging);
    writer.Finish();
    co_return {};
  }
};

class DocHandler final : public HttpHandler {
 public:
  explicit DocHandler(EsAction action) : _action{action} {}

  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    const auto index = request.Param("index");
    const auto op = request.Query("op_type");
    if (!op.empty() &&
        (_action == EsAction::Update || (op != "create" && op != "index"))) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 _action == EsAction::Update
                   ? "an update has no op_type"
                   : "op_type must be create or index");
      co_return {};
    }
    for (const std::string_view condition :
         {"if_seq_no", "if_primary_term", "version", "version_type"}) {
      if (!request.Query(condition).empty()) {
        WriteError(writer, HttpStatus::BadRequest,
                   "action_request_validation_exception",
                   "conditional writes are not supported");
        co_return {};
      }
    }
    if (RefusesPipeline(request, writer)) {
      co_return {};
    }
    const auto padded = FlattenBody(request.body, simdjson::SIMDJSON_PADDING);
    const std::string_view body{padded.data(),
                                padded.size() - simdjson::SIMDJSON_PADDING};
    if (_action != EsAction::Delete && body.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "document is missing");
      co_return {};
    }
    std::array<char, connector::kEsDocIdSize> generated;
    const auto id = request.Param("id");
    if (id.size() > 512) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "id is too long, must be no longer than 512 bytes");
      co_return {};
    }
    EsWriteItem item{
      .index = index,
      .id = id.empty() ? connector::GenerateEsDocId(generated) : id,
      .source = body,
      .action = op == "create" && _action == EsAction::Index ? EsAction::Create
                                                             : _action};
    try {
      HttpWriter writes{ctx};
      co_await writes.ApplyDocument(item, padded.data() + padded.size());
    } catch (const std::exception& ex) {
      item.error = std::make_shared<duckdb::ErrorData>(ex);
    }
    if (item.error) {
      const auto error = DescribeWriteError(item);
      WriteError(writer, error.status, error.type, error.reason);
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    const auto status = AppendWriteResult(sb, item, false);
    WriteJson(writer, status, sb.View());
    co_return {};
  }

 private:
  EsAction _action;
};

// POST|GET /{index}/_refresh and /_refresh ('' = every ES index)
class RefreshHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto sql =
      absl::StrCat("CALL es_refresh(", SqlLiteral(request.Param("index")), ")");
    if (co_await RunSql(ctx, sql, writer)) {
      WriteJson(writer, HttpStatus::Ok,
                R"({"_shards":{"total":1,"successful":1,"failed":0}})");
    }
    co_return {};
  }
};

// GET /{index}/_doc/{id}: a missing document is 404 with a GetResult body,
// not the error envelope (a missing index IS the envelope).
class GetDocHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    const auto id = request.Param("id");
    auto result = co_await RunSql(
      ctx,
      absl::StrCat("SELECT \"_source\" FROM \"es\".", SqlIdentifier(index),
                   " WHERE \"_id\" = ", SqlLiteral(id)),
      writer, index);
    if (!result) {
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(index);
    sb.AppendRaw(R"(,"_id":)");
    sb.AppendQuoted(id);
    if (result->RowCount() == 0) {
      sb.AppendRaw(R"(,"found":false})");
      WriteJson(writer, HttpStatus::NotFound, std::string_view{sb.View()});
      co_return {};
    }
    const ColumnTexts source{*result, 0, CellText::kSqlText};
    sb.AppendRaw(R"(,"_version":1,"_seq_no":0,"_primary_term":1,"found":true)");
    SourceFilter filter;
    ReadSourceFilter(request, filter);
    if (filter.fetch) {
      sb.AppendRaw(R"(,"_source":)");
      SourceWriter{filter}.Append(source[0], sb);
    }
    sb.AppendRaw("}");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

// GET /{index}/_source/{id}: the raw stored document; missing doc is the
// error envelope here, unlike _doc.
class GetSourceHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    const auto id = request.Param("id");
    SourceFilter filter;
    ReadSourceFilter(request, filter);
    if (!filter.fetch) {
      WriteError(writer, HttpStatus::BadRequest,
                 "action_request_validation_exception",
                 "Validation Failed: 1: fetching source can not be disabled;");
      co_return {};
    }
    auto result = co_await RunSql(
      ctx,
      absl::StrCat("SELECT \"_source\" FROM \"es\".", SqlIdentifier(index),
                   " WHERE \"_id\" = ", SqlLiteral(id)),
      writer, index);
    if (!result) {
      co_return {};
    }
    if (result->RowCount() == 0) {
      WriteError(writer, HttpStatus::NotFound, "resource_not_found_exception",
                 absl::StrCat("Document not found [", index, "]/[", id, "]"));
      co_return {};
    }
    const ColumnTexts source{*result, 0, CellText::kSqlText};
    if (filter.includes.empty() && filter.excludes.empty()) {
      WriteJson(writer, HttpStatus::Ok, source[0]);
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    SourceWriter{filter}.Append(source[0], sb);
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

struct FetchedSources {
  std::optional<ColumnTexts> ids;
  std::optional<ColumnTexts> texts;
  irs::containers::FlatHashMap<std::string_view, std::string_view> by_id;
};

yaclib::Task<std::optional<EsError>> FetchSources(RequestContext& ctx,
                                                  std::string_view index,
                                                  std::string_view ids,
                                                  FetchedSources& out) {
  auto result = co_await ctx.RunQuery(
    absl::StrCat("SELECT \"_id\", \"_source\" FROM \"es\".",
                 SqlIdentifier(index), " WHERE \"_id\" IN (", ids, ")"),
    false);
  if (result->HasError()) {
    co_return DescribeError(result->GetErrorObject(), index);
  }
  out.ids.emplace(*result, 0, CellText::kSqlText);
  out.texts.emplace(*result, 1, CellText::kSqlText);
  out.by_id.reserve(out.ids->size());
  for (size_t row = 0; row < out.ids->size(); ++row) {
    out.by_id.emplace((*out.ids)[row], (*out.texts)[row]);
  }
  co_return std::nullopt;
}

bool RefusesOtherParameters(const HttpRequest& request,
                            std::span<const std::string_view> known,
                            http::HttpResponseWriter& writer) {
  for (const auto& [name, value] : request.query) {
    if (!absl::c_linear_search(known, name)) {
      WriteError(
        writer, HttpStatus::BadRequest, "illegal_argument_exception",
        absl::StrCat("URL parameter [", name, "] is not supported yet"));
      return true;
    }
  }
  return false;
}

// Reads q and the parameters that go with it as a query_string clause.
bool ReadUrlQuery(const HttpRequest& request, SearchRequest& spec,
                  http::HttpResponseWriter& writer) {
  static constexpr std::pair<std::string_view, std::string_view> kParameters[] =
    {
      {"q", "query"},
      {"df", "default_field"},
      {"default_operator", "default_operator"},
      {"lenient", "lenient"},
      {"analyze_wildcard", "analyze_wildcard"},
      {"analyzer", "analyzer"},
    };
  sdb::utils::JsonBuilder clause;
  bool asks = false;
  std::string_view other;
  for (const auto& [name, key] : kParameters) {
    const auto param = absl::c_find_if(
      request.query, [&](const auto& entry) { return entry.name == name; });
    if (param == request.query.end()) {
      continue;
    }
    if (name == "q") {
      asks = true;
    } else {
      other = name;
    }
    clause.AppendRaw(clause.Size() == 0 ? R"({"query_string":{)" : ",");
    clause.AppendQuoted(key);
    clause.AppendRaw(":");
    const bool flag = name == "lenient" || name == "analyze_wildcard";
    const auto value =
      param->value.empty() && flag ? std::string_view{"true"} : param->value;
    if (flag && (value == "true" || value == "false")) {
      clause.AppendRaw(value);
    } else {
      clause.AppendQuoted(value);
    }
  }
  if (!asks && !other.empty()) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               absl::StrCat("request contains parameters [", other,
                            "] but missing query string parameter 'q'."));
    return false;
  }
  if (asks) {
    clause.AppendRaw("}}");
    spec.url_query = std::string_view{clause.View()};
  }
  return true;
}

// match queries plan only against the inverted index relation; the index
// snapshot also gives them ES refresh visibility. Filter-only queries scan
// the table.
std::string SearchRelation(std::string_view index, const SearchRequest& spec) {
  return absl::StrCat("\"es\".",
                      spec.uses_match ? SqlIdentifier(absl::StrCat(
                                          index, connector::kEsTextIndexSuffix))
                                      : SqlIdentifier(index),
                      " AS t");
}

// Conditions joined with AND; empty ones are left out.
std::string WhereSql(std::initializer_list<std::string_view> conditions) {
  std::string sql;
  for (const auto condition : conditions) {
    if (!condition.empty()) {
      absl::StrAppend(&sql, sql.empty() ? " WHERE " : " AND ", "(", condition,
                      ")");
    }
  }
  return sql;
}

// A wildcard index pattern resolves against nothing here (no pattern
// support yet); like ES with allow_no_indices, that is an empty 200 without
// executing the query (rally telemetry searches .ml-anomalies-* this way).
bool IsIndexPattern(std::string_view index) {
  return index.find('*') != std::string_view::npos;
}

// --- scroll: a stateless keyset cursor -------------------------------------
// The scroll id is base64url of {index, raw query JSON, last "_id", size,
// exact total, flags}. Pages re-translate the embedded DSL (the id never
// carries SQL) and continue WHERE "_id" > cursor ORDER BY "_id". Unlike a
// real ES scroll context there is no frozen snapshot: rows written behind
// the cursor are skipped, ahead of it become visible.
struct ScrollState {
  std::string index;
  std::string query;
  std::string last_id;
  int64_t size = 0;
  int64_t total = 0;
  SourceFilter source;
  bool done = false;
};

std::string EncodeScrollId(const ScrollState& state) {
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"i":)");
  sb.AppendQuoted(std::string_view{state.index});
  sb.AppendRaw(R"(,"q":)");
  sb.AppendQuoted(std::string_view{state.query});
  sb.AppendRaw(R"(,"a":)");
  sb.AppendQuoted(std::string_view{state.last_id});
  sb.AppendRaw(R"(,"s":)");
  sb.Append(state.size);
  sb.AppendRaw(R"(,"t":)");
  sb.Append(state.total);
  sb.AppendRaw(R"(,"src":)");
  AppendSourceFilter(state.source, sb);
  sb.AppendRaw(R"(,"d":)");
  sb.AppendRaw(state.done ? "true" : "false");
  sb.AppendRaw("}");
  return absl::WebSafeBase64Escape(std::string_view{sb.View()});
}

bool DecodeScrollId(std::string_view id, ScrollState& state) {
  std::string json;
  if (!absl::WebSafeBase64Unescape(id, &json)) {
    return false;
  }
  try {
    utils::JsonParser parser;
    if (parser.Parse(json) != simdjson::SUCCESS) {
      return false;
    }
    simdjson::ondemand::object object;
    if (parser.Document().get_object().get(object) != simdjson::SUCCESS) {
      return false;
    }
    for (auto field : object) {
      std::string_view key;
      if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
        return false;
      }
      auto value = field.value();
      bool ok = true;
      if (key == "i") {
        std::string_view v;
        ok = value.get_string().get(v) == simdjson::SUCCESS;
        state.index = v;
      } else if (key == "q") {
        std::string_view v;
        ok = value.get_string().get(v) == simdjson::SUCCESS;
        state.query = v;
      } else if (key == "a") {
        std::string_view v;
        ok = value.get_string().get(v) == simdjson::SUCCESS;
        state.last_id = v;
      } else if (key == "s") {
        ok = value.get_int64().get(state.size) == simdjson::SUCCESS;
      } else if (key == "t") {
        ok = value.get_int64().get(state.total) == simdjson::SUCCESS;
      } else if (key == "src") {
        simdjson::ondemand::value v;
        ok = std::move(value).get(v) == simdjson::SUCCESS;
        if (ok) {
          ReadSourceFilter(v, state.source);
        }
      } else if (key == "d") {
        ok = value.get_bool().get(state.done) == simdjson::SUCCESS;
      }
      if (!ok) {
        return false;
      }
    }
  } catch (const std::exception&) {
    return false;
  }
  return !state.index.empty() && state.size >= 0;
}

// One scroll page; rows == nullptr renders the empty terminal page. Advances
// the cursor and embeds the refreshed id.
void WriteScrollPage(http::HttpResponseWriter& writer, ScrollState& state,
                     duckdb::QueryResult* result, int64_t took) {
  std::optional<ColumnTexts> ids;
  std::optional<ColumnTexts> sources;
  if (result) {
    ids.emplace(*result, 0, CellText::kSqlText);
    if (state.source.fetch) {
      sources.emplace(*result, 1, CellText::kSqlText);
    }
  }
  const auto rows = ids ? ids->size() : 0;
  if (result) {
    if (static_cast<int64_t>(rows) < state.size) {
      state.done = true;
    }
    if (rows > 0) {
      state.last_id = (*ids)[rows - 1];
    }
  }
  SourceWriter source_writer{state.source};
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw("{\"_scroll_id\":");
  sb.AppendQuoted(std::string_view{EncodeScrollId(state)});
  sb.AppendRaw(",\"took\":");
  sb.Append(took);
  sb.AppendRaw(R"(,"timed_out":false,"_shards":{"total":1,"successful":1,)"
               R"("skipped":0,"failed":0},"hits":{"total":{"value":)");
  sb.Append(state.total);
  sb.AppendRaw(R"(,"relation":"eq"},"max_score":null,"hits":[)");
  for (duckdb::idx_t row = 0; row < rows; ++row) {
    if (row > 0) {
      sb.AppendRaw(",");
    }
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(std::string_view{state.index});
    sb.AppendRaw(R"(,"_id":)");
    sb.AppendQuoted((*ids)[row]);
    sb.AppendRaw(",\"_score\":null");
    if (sources) {
      sb.AppendRaw(",\"_source\":");
      source_writer.Append((*sources)[row], sb);
    }
    sb.AppendRaw("}");
  }
  sb.AppendRaw("]}}");
  WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
}

// The keyset page statement shared by the initial scroll search and
// continuations.
std::string ScrollPageSql(const std::string& relation,
                          const SearchRequest& spec, const ScrollState& state) {
  std::string sql = "SELECT \"_id\"";
  if (state.source.fetch) {
    absl::StrAppend(&sql, ", \"_source\"");
  }
  absl::StrAppend(&sql, " FROM ", relation, " WHERE ",
                  spec.where.empty() ? "TRUE" : spec.where);
  if (!state.last_id.empty()) {
    absl::StrAppend(&sql, " AND \"_id\" > ", SqlLiteral(state.last_id));
  }
  absl::StrAppend(&sql, " ORDER BY \"_id\" LIMIT ", state.size);
  return sql;
}

// Appends `"name":{...}` to the aggregations fragment; each aggregation is
// one GROUP-BY/aggregate statement over the query's relation and WHERE.
// false = the error response is already written.
yaclib::Task<bool> RunAggregation(RequestContext& ctx, const Aggregation& agg,
                                  const std::string& relation,
                                  const std::string& where,
                                  std::string_view index,
                                  sdb::utils::JsonBuilder& sb,
                                  http::HttpResponseWriter& writer) {
  const auto field = SqlIdentifier(agg.field);
  const std::string_view filter =
    where.empty() ? std::string_view{"TRUE"} : std::string_view{where};
  std::string sql;
  switch (agg.kind) {
    case Aggregation::Kind::kTerms:
      sql = absl::StrCat("SELECT ", field,
                         " AS k, count(*) AS c, sum(count(*)) OVER () AS t "
                         "FROM ",
                         relation, " WHERE (", filter, ") AND ", field,
                         " IS NOT NULL GROUP BY 1 ORDER BY c DESC, k ASC "
                         "LIMIT ",
                         agg.size);
      break;
    case Aggregation::Kind::kDateHistogram:
      // agg.interval comes from the calendar_interval whitelist.
      sql = absl::StrCat(
        "SELECT epoch_ms(b) AS k, strftime(b, '%Y-%m-%dT%H:%M:%S.000Z') AS "
        "ks, c FROM (SELECT date_trunc('",
        agg.interval, "', ", field, ") AS b, count(*) AS c FROM ", relation,
        " WHERE (", filter, ") AND ", field,
        " IS NOT NULL GROUP BY 1) ORDER BY 1");
      break;
    default: {
      std::string_view fn;
      switch (agg.kind) {
        case Aggregation::Kind::kMin:
          fn = "min";
          break;
        case Aggregation::Kind::kMax:
          fn = "max";
          break;
        case Aggregation::Kind::kAvg:
          fn = "avg";
          break;
        case Aggregation::Kind::kSum:
          fn = "sum";
          break;
        case Aggregation::Kind::kValueCount:
          fn = "count";
          break;
        default:
          fn = "approx_count_distinct";
          break;
      }
      sql = absl::StrCat("SELECT ", fn, "(", field, ") FROM ", relation,
                         " WHERE ", filter);
      break;
    }
  }

  auto result = co_await RunSql(ctx, sql, writer, index);
  if (!result) {
    co_return false;
  }
  sb.AppendQuoted(std::string_view{agg.name});
  sb.AppendRaw(":");
  switch (agg.kind) {
    case Aggregation::Kind::kTerms: {
      const ColumnTexts keys{*result, 0, CellText::kEsJson};
      const auto counts = ColumnValues<int64_t>(*result, 1);
      const auto rows = keys.size();
      int64_t shown = 0;
      const int64_t all =
        rows > 0 ? ColumnValues<int64_t>(*result, 2).front() : 0;
      sdb::utils::JsonBuilder bucket_sb;
      for (duckdb::idx_t row = 0; row < rows; ++row) {
        if (row > 0) {
          bucket_sb.AppendRaw(",");
        }
        bucket_sb.AppendRaw(R"({"key":)");
        bucket_sb.AppendRaw(keys[row]);
        bucket_sb.AppendRaw(R"(,"doc_count":)");
        const auto count = counts[row];
        shown += count;
        bucket_sb.Append(count);
        bucket_sb.AppendRaw("}");
      }
      sb.AppendRaw(R"({"doc_count_error_upper_bound":0,)"
                   R"("sum_other_doc_count":)");
      sb.Append(all - shown);
      sb.AppendRaw(R"(,"buckets":[)");
      sb.AppendRaw(std::string_view{bucket_sb.View()});
      sb.AppendRaw("]}");
      co_return true;
    }
    case Aggregation::Kind::kDateHistogram: {
      const auto keys = ColumnValues<int64_t>(*result, 0);
      const ColumnTexts key_texts{*result, 1, CellText::kEsJson};
      const auto counts = ColumnValues<int64_t>(*result, 2);
      sb.AppendRaw(R"({"buckets":[)");
      for (size_t row = 0; row < keys.size(); ++row) {
        if (row > 0) {
          sb.AppendRaw(",");
        }
        sb.AppendRaw(R"({"key_as_string":)");
        sb.AppendRaw(key_texts[row]);
        sb.AppendRaw(R"(,"key":)");
        sb.Append(keys[row]);
        sb.AppendRaw(R"(,"doc_count":)");
        sb.Append(counts[row]);
        sb.AppendRaw("}");
      }
      sb.AppendRaw("]}");
      co_return true;
    }
    default: {
      auto as = duckdb::LogicalTypeId::INVALID;
      if (agg.kind == Aggregation::Kind::kValueCount ||
          agg.kind == Aggregation::Kind::kCardinality) {
        as = duckdb::LogicalTypeId::BIGINT;
      } else if (agg.kind == Aggregation::Kind::kAvg ||
                 agg.kind == Aggregation::Kind::kSum) {
        as = duckdb::LogicalTypeId::DOUBLE;
      }
      const ColumnTexts value{*result, 0, CellText::kEsJson, as};
      sb.AppendRaw(R"({"value":)");
      sb.AppendRaw(value.empty() ? std::string_view{"null"} : value[0]);
      sb.AppendRaw("}");
      co_return true;
    }
  }
}

// Type-aware query translation needs the index's field types; one catalog
// read per request (es_mapping doubles as the existence check -> 404).
// false = the error response is already written.
yaclib::Task<bool> FetchFieldTypes(RequestContext& ctx, std::string_view index,
                                   FieldTypes& fields,
                                   http::HttpResponseWriter& writer) {
  auto result = co_await RunSql(
    ctx, absl::StrCat("CALL es_mapping(", SqlLiteral(index), ")"), writer,
    index);
  if (!result) {
    co_return false;
  }
  const ColumnTexts mapping{*result, 0, CellText::kSqlText};
  if (!ParseFieldTypes(mapping[0], fields)) {
    WriteError(writer, HttpStatus::InternalError, "exception",
               "malformed index mapping");
    co_return false;
  }
  co_return true;
}

// Parses a request, which fills spec, and again with the rows of the statements
// the first pass asked for.
template<typename Parse>
yaclib::Task<bool> Translate(RequestContext& ctx, std::string_view index,
                             SearchRequest& spec,
                             http::HttpResponseWriter& writer, Parse parse) {
  spec.index = index;
  const auto initial = spec;
  while (parse()) {
    if (spec.lookups.wanted.empty()) {
      co_return true;
    }
    auto lookups = std::move(spec.lookups);
    for (const auto& sql : lookups.wanted) {
      auto result = co_await RunSql(ctx, sql, writer, index);
      if (!result) {
        co_return false;
      }
      std::vector<ColumnTexts> columns;
      for (size_t i = 0; i < result->ColumnCount(); ++i) {
        columns.emplace_back(*result, i, CellText::kSqlText);
      }
      auto& rows = lookups.found[sql];
      for (size_t row = 0; row < columns.front().size(); ++row) {
        rows.emplace_back(columns |
                          std::views::transform([&](const auto& column) {
                            return std::string{column[row]};
                          }) |
                          std::ranges::to<std::vector>());
      }
    }
    lookups.wanted.clear();
    spec = initial;
    spec.lookups = std::move(lookups);
  }
  co_return false;
}

// ES sends scroll/sort as URL params on the initial scroll search; only the
// _doc order is supported (the cursor is the "_id" keyset).
bool WantsScroll(const HttpRequest& request) {
  for (const auto& [key, value] : request.query) {
    if (key == "scroll") {
      return true;
    }
  }
  return false;
}

// Initial scroll page: exact total once (it rides in the scroll id), then
// the first keyset page.
yaclib::Task<> RunScrollSearch(RequestContext& ctx, const HttpRequest& request,
                               http::HttpResponseWriter& writer,
                               std::string_view index, SearchRequest& spec,
                               std::chrono::steady_clock::time_point start) {
  for (const auto& [key, value] : request.query) {
    if (key == "sort" && value != "_doc" && value != "_doc:asc") {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "scroll supports only the _doc sort order yet");
      co_return {};
    }
  }
  if (!spec.after.empty()) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               "Validation Failed: 1: [search_after] cannot be used in a "
               "scroll context;");
    co_return {};
  }
  if (!spec.sort_fields.empty() || !spec.aggs.empty() || spec.from != 0 ||
      spec.explain || spec.has_min_score) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "scroll supports only plain _doc-ordered requests yet");
    co_return {};
  }

  const auto relation = SearchRelation(index, spec);
  const auto count_sql =
    absl::StrCat("SELECT count(*) FROM ", relation, WhereSql({spec.where}));
  auto count_result = co_await RunSql(ctx, count_sql, writer, index);
  if (!count_result) {
    co_return {};
  }

  ScrollState state{
    .index = std::string{index},
    .query = std::move(spec.query_raw),
    .size = spec.size,
    .total = ColumnValues<int64_t>(*count_result, 0).front(),
    .source = std::move(spec.source),
  };
  auto result =
    co_await RunSql(ctx, ScrollPageSql(relation, spec, state), writer, index);
  if (!result) {
    co_return {};
  }
  WriteScrollPage(writer, state, result.get(), TookMs(start));
  co_return {};
}

// spec holds what the URL asked for; the body overrides it.
yaclib::Task<> RunSearch(RequestContext& ctx, const HttpRequest& request,
                         std::string_view index, std::string_view body,
                         SearchRequest spec, bool scrolls,
                         http::HttpResponseWriter& writer) {
  if (IsIndexPattern(index)) {
    WriteJson(writer, HttpStatus::Ok,
              R"({"took":0,"timed_out":false,"_shards":{"total":0,)"
              R"("successful":0,"skipped":0,"failed":0},"hits":{)"
              R"("total":{"value":0,"relation":"eq"},"max_score":null,)"
              R"("hits":[]}})");
    co_return {};
  }
  const auto start = std::chrono::steady_clock::now();

  FieldTypes fields;
  if (!co_await FetchFieldTypes(ctx, index, fields, writer)) {
    co_return {};
  }
  // The body overrides URL params; no body = match_all.
  if (!co_await Translate(ctx, index, spec, writer, [&] {
        return ParseSearchBody(body, fields, spec, writer);
      })) {
    co_return {};
  }
  ReadSourceFilter(request, spec.source);

  if (scrolls) {
    co_await RunScrollSearch(ctx, request, writer, index, spec, start);
    co_return {};
  }

  const auto relation = SearchRelation(index, spec);
  // Relevance order: real BM25 over the index scan (pushes TopK down);
  // explicit field sorts render null scores like ES. A score all hits share
  // needs no order.
  const bool varies = spec.ranks || !spec.score_sql.empty();
  const bool relevance = varies && spec.order_by.empty();
  // Query-then-fetch, like ES: rank by score/sort WITHOUT projecting
  // _source (TOP_N sits above the scan, so projecting _source here would
  // materialize the stored doc for EVERY match before the limit prunes --
  // seconds for a common term). _source is fetched for the final page only.
  const bool explains = spec.explain && varies;
  std::string sql = "SELECT \"_id\"";
  const duckdb::idx_t sort_base = 1;
  for (const auto& field : spec.sort_fields) {
    absl::StrAppend(&sql, ", ", field.column);
  }
  if (relevance || explains) {
    absl::StrAppend(&sql, ", ", TotalScoreSql(spec.ranks, spec.score_sql),
                    relevance ? " AS \"_score\"" : " AS \"_explained_score\"");
  }
  if (explains) {
    absl::StrAppend(
      &sql, ", ", spec.ranks ? "ts_explain_json(ts_explain(t.tableoid))" : "''",
      " AS \"_explanation\", (",
      spec.score_sql.empty() ? "0" : std::string_view{spec.score_sql},
      ")::FLOAT AS \"_constant\"");
  }
  absl::StrAppend(
    &sql, " FROM ", relation,
    WhereSql({spec.where,
              relevance || explains ? std::string_view{spec.optional} : "",
              spec.after}));
  if (relevance) {
    absl::StrAppend(&sql, " ORDER BY \"_score\" DESC, \"_id\"");
  } else if (!spec.order_by.empty()) {
    absl::StrAppend(&sql, " ORDER BY ", spec.order_by);
  }
  absl::StrAppend(&sql, " LIMIT ", spec.size, " OFFSET ", spec.from);

  auto result = co_await RunSql(ctx, sql, writer, index);
  if (!result) {
    co_return {};
  }
  const ColumnTexts ids{*result, 0, CellText::kSqlText};
  const auto rows = ids.size();

  // Fetch _source for just this page, by PK -- point lookups, not a scan.
  FetchedSources sources;
  if (spec.source.fetch && rows > 0) {
    std::string in;
    for (duckdb::idx_t row = 0; row < rows; ++row) {
      absl::StrAppend(&in, row > 0 ? "," : "", SqlLiteral(ids[row]));
    }
    if (const auto error = co_await FetchSources(ctx, index, in, sources)) {
      WriteError(writer, error->status, error->type, error->reason);
      co_return {};
    }
  }

  // The page bounds the total exactly unless it is full (or skipped past
  // the end); only then pay for the count.
  int64_t total = spec.from + static_cast<int64_t>(rows);
  if (!spec.after.empty() || static_cast<int64_t>(rows) == spec.size ||
      (rows == 0 && spec.from > 0)) {
    const auto count_sql =
      absl::StrCat("SELECT count(*) FROM ", relation, WhereSql({spec.where}));
    auto count_result = co_await RunSql(ctx, count_sql, writer, index);
    if (!count_result) {
      co_return {};
    }
    total = ColumnValues<int64_t>(*count_result, 0).front();
  }

  const bool scored = spec.order_by.empty();
  const duckdb::idx_t score_column = sort_base + spec.sort_fields.size();
  const duckdb::idx_t explanation_column = score_column + 1;
  auto scores = relevance || explains
                  ? ColumnValues<float>(*result, score_column)
                  : std::vector<float>(rows);
  std::optional<ColumnTexts> explanations;
  std::vector<float> constants(rows);
  if (explains) {
    explanations.emplace(*result, explanation_column, CellText::kSqlText);
    constants = ColumnValues<float>(*result, explanation_column + 1);
  }
  for (size_t i = 0; i < rows; ++i) {
    scores[i] = static_cast<float>(scores[i] + spec.score);
    constants[i] = static_cast<float>(constants[i] + spec.score);
  }
  std::vector<ColumnTexts> sorts;
  sorts.reserve(spec.sort_fields.size());
  for (size_t i = 0; i < spec.sort_fields.size(); ++i) {
    sorts.emplace_back(*result, sort_base + i, CellText::kEsJson,
                       spec.sort_fields[i].as);
  }
  SourceWriter source_writer{spec.source};
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw("{\"took\":");
  sb.Append(TookMs(start));
  sb.AppendRaw(R"(,"timed_out":false,"_shards":{"total":1,)"
               R"("successful":1,"skipped":0,"failed":0},"hits":{)");
  if (request.Query("rest_total_hits_as_int") == "true") {
    sb.AppendRaw("\"total\":");
    sb.Append(total);
  } else {
    sb.AppendRaw(R"("total":{"value":)");
    sb.Append(total);
    sb.AppendRaw(R"(,"relation":"eq"})");
  }
  sb.AppendRaw(",\"max_score\":");
  if (rows == 0 || !scored) {
    sb.AppendRaw("null");
  } else {
    AppendScore(sb, scores[0]);
  }
  sb.AppendRaw(",\"hits\":[");
  for (duckdb::idx_t row = 0; row < rows; ++row) {
    if (row > 0) {
      sb.AppendRaw(",");
    }
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(index);
    sb.AppendRaw(R"(,"_id":)");
    sb.AppendQuoted(ids[row]);
    sb.AppendRaw(",\"_score\":");
    if (!scored) {
      sb.AppendRaw("null");
    } else {
      AppendScore(sb, scores[row]);
    }
    if (spec.explain) {
      sb.AppendRaw(",\"_explanation\":");
      AppendExplanation(
        sb, explanations ? (*explanations)[row] : std::string_view{},
        scores[row], constants[row]);
    }
    if (spec.source.fetch) {
      sb.AppendRaw(",\"_source\":");
      const auto it = sources.by_id.find(ids[row]);
      // A doc deleted between rank and fetch leaves an empty object.
      source_writer.Append(
        it != sources.by_id.end() ? it->second : std::string_view{"{}"}, sb);
    }
    if (!sorts.empty()) {
      sb.AppendRaw(",\"sort\":[");
      for (size_t i = 0; i < sorts.size(); ++i) {
        if (i > 0) {
          sb.AppendRaw(",");
        }
        sb.AppendRaw(sorts[i].IsNull(row) ? spec.sort_fields[i].missing
                                          : sorts[i][row]);
      }
      sb.AppendRaw("]");
    }
    sb.AppendRaw("}");
  }
  sb.AppendRaw("]}");
  if (!spec.aggs.empty()) {
    sb.AppendRaw(",\"aggregations\":{");
    for (size_t i = 0; i < spec.aggs.size(); ++i) {
      if (i > 0) {
        sb.AppendRaw(",");
      }
      if (!co_await RunAggregation(ctx, spec.aggs[i], relation, spec.where,
                                   index, sb, writer)) {
        co_return {};
      }
    }
    sb.AppendRaw("}");
  }
  sb.AppendRaw("}");
  WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
  co_return {};
}

// GET|POST /{index}/_search
class SearchHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    SearchRequest spec;
    for (const auto param : {"size", "from"}) {
      if (const auto value = request.Query(param);
          !value.empty() &&
          !absl::SimpleAtoi(value, param[0] == 's' ? &spec.size : &spec.from)) {
        WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                   absl::StrCat("[", param, "] must be an integer"));
        co_return {};
      }
    }
    spec.explain = request.Query("explain") == "true";
    if (!ReadUrlQuery(request, spec, writer)) {
      co_return {};
    }

    co_await RunSearch(ctx, request, index, FlattenBody(request.body),
                       std::move(spec), WantsScroll(request), writer);
    co_return {};
  }
};

// GET|POST /_msearch and /{index}/_msearch
class MsearchHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    static constexpr std::string_view kParameters[] = {
      "rest_total_hits_as_int",        "max_concurrent_searches",
      "ccs_minimize_roundtrips",       "pre_filter_shard_size",
      "max_concurrent_shard_requests",
    };
    if (RefusesOtherParameters(request, kParameters, writer)) {
      co_return {};
    }
    const auto start = std::chrono::steady_clock::now();
    const auto body = FlattenBody(request.body);
    std::vector<MsearchItem> items;
    if (!ParseMsearchBody(body, request.Param("index"), items, writer)) {
      co_return {};
    }
    sdb::utils::JsonBuilder responses;
    for (const auto& item : items) {
      CapturedResponse response;
      {
        writer.Capture(&response);
        const absl::Cleanup answer = [&] { writer.Capture(nullptr); };
        if (item.index.empty()) {
          WriteError(writer, HttpStatus::BadRequest,
                     "illegal_argument_exception",
                     "a search without an index is not supported yet");
        } else {
          co_await RunSearch(ctx, request, item.index, item.body, {}, false,
                             writer);
        }
      }
      if (responses.Size() != 0) {
        responses.Comma();
      }
      if (response.status == HttpStatus::Ok) {
        response.body.pop_back();
        responses.AppendRaw(response.body);
        responses.AppendRaw(R"(,"status":200})");
      } else {
        responses.AppendRaw(response.body);
      }
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"took":)");
    sb.Append(TookMs(start));
    sb.AppendRaw(R"(,"responses":[)");
    sb.AppendRaw(std::string_view{responses.View()});
    sb.AppendRaw("]}");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

// GET|POST /_search/scroll: decode the cursor, re-translate the embedded
// query, fetch the next keyset page.
class ScrollHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto start = std::chrono::steady_clock::now();
    std::string scroll_id{request.Query("scroll_id")};
    if (scroll_id.empty() &&
        !ParseScrollIdBody(FlattenBody(request.body), scroll_id)) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "scroll_id is required");
      co_return {};
    }
    ScrollState state;
    if (!DecodeScrollId(scroll_id, state)) {
      WriteError(writer, HttpStatus::NotFound,
                 "search_context_missing_exception",
                 "No search context found for the given scroll id");
      co_return {};
    }
    if (state.done) {
      WriteScrollPage(writer, state, nullptr, TookMs(start));
      co_return {};
    }
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, state.index, fields, writer)) {
      co_return {};
    }
    SearchRequest spec;
    if (!co_await Translate(ctx, state.index, spec, writer, [&] {
          return TranslateStoredQuery(state.query, fields, spec, writer);
        })) {
      co_return {};
    }
    auto result = co_await RunSql(
      ctx, ScrollPageSql(SearchRelation(state.index, spec), spec, state),
      writer, state.index);
    if (!result) {
      co_return {};
    }
    WriteScrollPage(writer, state, result.get(), TookMs(start));
    co_return {};
  }

 private:
  static bool ParseScrollIdBody(const std::string& body,
                                std::string& scroll_id) {
    if (body.empty()) {
      return false;
    }
    try {
      utils::JsonParser json;
      if (json.Parse(body) != simdjson::SUCCESS) {
        return false;
      }
      simdjson::ondemand::object object;
      if (json.Document().get_object().get(object) != simdjson::SUCCESS) {
        return false;
      }
      for (auto field : object) {
        std::string_view key;
        if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
          return false;
        }
        if (key == "scroll_id") {
          std::string_view value;
          if (field.value().get_string().get(value) != simdjson::SUCCESS) {
            return false;
          }
          scroll_id = value;
        }
      }
    } catch (const std::exception&) {
      return false;
    }
    return !scroll_id.empty();
  }
};

// DELETE /_search/scroll: nothing server-side to free.
class ClearScrollHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(writer, HttpStatus::Ok, R"({"succeeded":true,"num_freed":1})");
    co_return {};
  }
};

// GET|POST /{index}/_count; shares the _search query translation.
class CountHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    if (IsIndexPattern(index)) {
      WriteJson(writer, HttpStatus::Ok,
                R"({"count":0,"_shards":{"total":0,"successful":0,)"
                R"("skipped":0,"failed":0}})");
      co_return {};
    }
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, index, fields, writer)) {
      co_return {};
    }
    SearchRequest spec;
    const auto body = FlattenBody(request.body);
    if (!ReadUrlQuery(request, spec, writer)) {
      co_return {};
    }
    if (!spec.url_query.empty() && !body.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "[q] and a request body cannot be used together");
      co_return {};
    }
    if (!co_await Translate(ctx, index, spec, writer, [&] {
          return ParseCountBody(body, fields, request.Query("min_score"), spec,
                                writer);
        })) {
      co_return {};
    }
    const auto sql =
      absl::StrCat("SELECT count(*) FROM ", SearchRelation(index, spec),
                   WhereSql({spec.where}));
    auto result = co_await RunSql(ctx, sql, writer, index);
    if (!result) {
      co_return {};
    }
    const auto count = ColumnValues<int64_t>(*result, 0).front();
    WriteJson(writer, HttpStatus::Ok,
              absl::StrCat("{\"count\":", count,
                           ",\"_shards\":{\"total\":1,\"successful\":1,"
                           "\"skipped\":0,\"failed\":0}}"));
    co_return {};
  }
};

// POST /{index}/_delete_by_query: one DELETE, so it either removes every match
// or none, and a write it collides with makes it run again.
class DeleteByQueryHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    static constexpr std::string_view kParameters[] = {
      "max_docs",
      "conflicts",
      "refresh",
      "scroll_size",
      "scroll",
      "search_timeout",
      "timeout",
      "preference",
      "pretty",
      "human",
      "error_trace",
      "request_cache",
      "q",
      "df",
      "default_operator",
      "lenient",
      "analyze_wildcard",
      "analyzer",
    };
    const auto index = request.Param("index");
    const auto start = std::chrono::steady_clock::now();
    const auto refuse = [&](std::string_view reason) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 reason);
    };
    if (RefusesOtherParameters(request, kParameters, writer)) {
      co_return {};
    }
    bool refresh = false;
    int64_t batch = 1000;
    std::optional<int64_t> max_docs;
    for (const auto& [name, value] : request.query) {
      if (name == "refresh") {
        refresh = value.empty() || value == "true";
        if (!refresh && value != "false") {
          refuse(absl::StrCat("Failed to parse value [", value,
                              "] as only [true] or [false] are allowed."));
          co_return {};
        }
      } else if (name == "conflicts") {
        if (const auto error = ConflictsError(value); !error.empty()) {
          refuse(error);
          co_return {};
        }
      } else if (name == "max_docs" || name == "scroll_size") {
        int64_t number = 0;
        if (!absl::SimpleAtoi(value, &number)) {
          refuse(absl::StrCat("Failed to parse int parameter [", name,
                              "] with value [", value, "]"));
          co_return {};
        }
        if (name == "max_docs") {
          max_docs = number;
        } else if (number <= 0) {
          refuse("[scroll_size] must be greater than 0");
          co_return {};
        } else {
          batch = number;
        }
      }
    }
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, index, fields, writer)) {
      co_return {};
    }
    SearchRequest spec;
    std::optional<int64_t> body_max_docs;
    const auto body = FlattenBody(request.body);
    if (!ReadUrlQuery(request, spec, writer)) {
      co_return {};
    }
    if (!co_await Translate(ctx, index, spec, writer, [&] {
          return ParseDeleteBody(body, fields, spec, body_max_docs, writer);
        })) {
      co_return {};
    }
    if (max_docs && body_max_docs && *max_docs != *body_max_docs) {
      refuse(absl::StrCat("[max_docs] set to two different values [", *max_docs,
                          "] and [", *body_max_docs, "]"));
      co_return {};
    }
    max_docs = max_docs ? max_docs : body_max_docs;
    if (max_docs && *max_docs <= 0) {
      refuse(
        *max_docs == 0
          ? "[max_docs] should be >= [slices]"
          : absl::StrCat("[max_docs] parameter cannot be negative, found [",
                         *max_docs, "]"));
      co_return {};
    }

    const auto where = WhereSql({spec.where});
    auto sql = absl::StrCat("DELETE FROM \"es\".", SqlIdentifier(index));
    if (spec.uses_match || max_docs) {
      absl::StrAppend(&sql, " WHERE \"_id\" IN (SELECT \"_id\" FROM ",
                      SearchRelation(index, spec), where);
      if (max_docs) {
        absl::StrAppend(&sql, " LIMIT ", *max_docs);
      }
      absl::StrAppend(&sql, ")");
    } else {
      absl::StrAppend(&sql, where);
    }
    std::unique_ptr<duckdb::QueryResult> result;
    for (int attempt = 1; attempt <= kWriteAttempts; ++attempt) {
      result = co_await ctx.RunQuery(sql, true);
      if (connector::ResultErrcode(*result) !=
          ERRCODE_T_R_SERIALIZATION_FAILURE) {
        break;
      }
    }
    if (result->HasError()) {
      WriteSqlError(writer, result->GetErrorObject(), index);
      co_return {};
    }
    const auto deleted = ColumnValues<int64_t>(*result, 0).front();
    if (refresh &&
        !co_await RunSql(
          ctx, absl::StrCat("CALL es_refresh(", SqlLiteral(index), ")"), writer,
          index)) {
      co_return {};
    }
    WriteJson(writer, HttpStatus::Ok,
              absl::StrCat(
                R"({"took":)", TookMs(start), R"(,"timed_out":false,"total":)",
                deleted, R"(,"deleted":)", deleted, R"(,"batches":)",
                deleted / batch + (deleted % batch != 0),
                R"(,"version_conflicts":0,"noops":0,)"
                R"("retries":{"bulk":0,"search":0},"throttled_millis":0,)"
                R"("requests_per_second":-1.0,"throttled_until_millis":0,)"
                R"("failures":[]})"));
    co_return {};
  }
};

class ExplainHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    const auto id = request.Param("id");
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, index, fields, writer)) {
      co_return {};
    }
    SearchRequest spec;
    const auto body = FlattenBody(request.body);
    if (body.empty() && !ReadUrlQuery(request, spec, writer)) {
      co_return {};
    }
    if (!co_await Translate(ctx, index, spec, writer, [&] {
          return ParseExplainBody(body, fields, spec, writer);
        })) {
      co_return {};
    }
    const auto key = SqlLiteral(id);
    const auto sql = absl::StrCat(
      "SELECT m.* FROM \"es\".", SqlIdentifier(index),
      " AS d LEFT JOIN (SELECT ",
      spec.ranks ? "ts_explain_json(ts_explain(t.tableoid))" : "''",
      " AS \"_explanation\", ", TotalScoreSql(spec.ranks, spec.score_sql),
      " AS \"_score\", (",
      spec.score_sql.empty() ? "0" : std::string_view{spec.score_sql},
      ")::FLOAT AS \"_constant\" FROM ", SearchRelation(index, spec),
      WhereSql({absl::StrCat("\"_id\" = ", key), spec.where, spec.optional}),
      ") AS m ON TRUE WHERE d.\"_id\" = ", key);
    auto result = co_await RunSql(ctx, sql, writer, index);
    if (!result) {
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(index);
    sb.AppendRaw(R"(,"_id":)");
    sb.AppendQuoted(id);
    if (result->RowCount() == 0) {
      sb.AppendRaw(R"(,"matched":false})");
      WriteJson(writer, HttpStatus::NotFound, std::string_view{sb.View()});
      co_return {};
    }
    const ColumnTexts hit{*result, 0, CellText::kSqlText};
    if (hit.IsNull(0)) {
      sb.AppendRaw(R"(,"matched":false,"explanation":{"value":0.0,)"
                   R"("description":"the document does not match the query",)"
                   R"("details":[]}})");
    } else {
      sb.AppendRaw(R"(,"matched":true,"explanation":)");
      const auto add = [&](size_t column) {
        return static_cast<float>(ColumnValues<float>(*result, column).front() +
                                  spec.score);
      };
      AppendExplanation(sb, hit[0], add(1), add(2));
      sb.AppendRaw("}");
    }
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

class RootHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(writer, HttpStatus::Ok,
              R"({"name":"serenedb","cluster_name":"serenedb","version":{)"
              R"("number":"9.6.0","build_flavor":"default"},)"
              R"("tagline":"You Know, for Search"})");
    co_return {};
  }
};

class HealthHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(
      writer, HttpStatus::Ok,
      R"({"cluster_name":"serenedb","status":"green","timed_out":false,)"
      R"("number_of_nodes":1,"number_of_data_nodes":1,)"
      R"("active_primary_shards":0,"active_shards":0,"relocating_shards":0,)"
      R"("initializing_shards":0,"unassigned_shards":0,)"
      R"("delayed_unassigned_shards":0,"number_of_pending_tasks":0,)"
      R"("number_of_in_flight_fetch":0,"task_max_waiting_in_queue_millis":0,)"
      R"("active_shards_percent_as_number":100.0})");
    co_return {};
  }
};

// PUT /{index}
class CreateIndexHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    const auto body = ReadTextBody(request, writer);
    if (!body) {
      co_return {};
    }
    const auto sql = absl::StrCat("CALL es_create_index(", SqlLiteral(index),
                                  ", ", SqlLiteral(*body), ")");
    if (co_await RunSql(ctx, sql, writer)) {
      WriteJson(
        writer, HttpStatus::Ok,
        absl::StrCat(R"({"acknowledged":true,"shards_acknowledged":true,)"
                     R"("index":")",
                     index, R"("})"));
    }
    co_return {};
  }
};

// DELETE /{index}
class DeleteIndexHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto sql = absl::StrCat("CALL es_drop_index(",
                                  SqlLiteral(request.Param("index")), ")");
    if (co_await RunSql(ctx, sql, writer)) {
      WriteJson(writer, HttpStatus::Ok, R"({"acknowledged":true})");
    }
    co_return {};
  }
};

// HEAD /{index}
class IndexExistsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto sql =
      absl::StrCat("CALL es_mapping(", SqlLiteral(request.Param("index")), ")");
    if (co_await RunSql(ctx, sql, writer)) {
      WriteJson(writer, HttpStatus::Ok, "{}");
    }
    co_return {};
  }
};

// GET /{index}/_mapping
class MappingHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    const auto sql = absl::StrCat("CALL es_mapping(", SqlLiteral(index), ")");
    auto result = co_await RunSql(ctx, sql, writer);
    if (!result) {
      co_return {};
    }
    const ColumnTexts mappings{*result, 0, CellText::kSqlText};
    WriteJson(
      writer, HttpStatus::Ok,
      absl::StrCat(R"({")", index, R"(":{"mappings":)", mappings[0], "}}"));
    co_return {};
  }
};

// GET /_cat/indices -- the _cat text table by default, ?format=json for the
// structured variant (all values strings, matching ES).
class CatIndicesHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    auto result = co_await RunSql(
      ctx, "SELECT index, docs_count FROM es_cat_indices()", writer);
    if (!result) {
      co_return {};
    }
    const bool json = request.Query("format") == "json";
    std::string body;
    if (json) {
      body.push_back('[');
    }
    const ColumnTexts indexes{*result, 0, CellText::kSqlText};
    const auto docs_counts = ColumnValues<int64_t>(*result, 1);
    for (size_t row = 0; row < indexes.size(); ++row) {
      const auto index = indexes[row];
      const auto docs = docs_counts[row];
      if (json) {
        absl::StrAppend(
          &body, row > 0 ? "," : "",
          R"({"health":"green","status":"open","index":")", index,
          R"(","uuid":"_na_","pri":"1","rep":"0","docs.count":")", docs,
          R"(","docs.deleted":"0","store.size":"0b","pri.store.size":"0b"})");
      } else {
        absl::StrAppend(&body, "green open ", index, " _na_ 1 0 ", docs,
                        " 0 0b 0b\n");
      }
    }
    if (json) {
      body.push_back(']');
      WriteJson(writer, HttpStatus::Ok, body);
    } else {
      WriteText(writer, HttpStatus::Ok, body);
    }
    co_return {};
  }
};

// GET /_nodes/stats[/{metric}] -- enough node introspection for rally's
// telemetry devices (empty collectors/pools iterate to nothing).
class NodesStatsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(
      writer, HttpStatus::Ok,
      R"({"_nodes":{"total":1,"successful":1,"failed":0},)"
      R"("cluster_name":"serenedb","nodes":{"sdb0":{"name":"serenedb-0",)"
      R"("jvm":{"gc":{"collectors":{}},"mem":{"pools":{}}},)"
      R"("ingest":{"total":{"count":0,"time_in_millis":0,"current":0,)"
      R"("failed":0},"pipelines":{}}}}})");
    co_return {};
  }
};

// POST [/{index}]/_forcemerge -- segment merging is the engine's own
// consolidation; acknowledge.
class ForceMergeHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(writer, HttpStatus::Ok,
              R"({"_shards":{"total":1,"successful":1,"failed":0}})");
    co_return {};
  }
};

// GET|PUT /_cluster/settings -- nothing configurable yet; PUT acknowledges,
// GET reports empty (rally's delete-index runner reads
// action.destructive_requires_name before deleting).
class ClusterSettingsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(writer, HttpStatus::Ok,
              R"({"acknowledged":true,"persistent":{},"transient":{}})");
    co_return {};
  }
};

// GET [/{index}]/_stats -- index stats with no pending merges (rally's
// wait-until-merges-finish polls _all.total.merges.current).
class IndexStatsHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext&, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    WriteJson(writer, HttpStatus::Ok,
              R"({"_shards":{"total":1,"successful":1,"failed":0},)"
              R"("_all":{"total":{"merges":{"current":0}},)"
              R"("primaries":{"merges":{"current":0}}},"indices":{}})");
    co_return {};
  }
};

// GET|POST /_mget and /{index}/_mget: every document in request order; a
// missing one is found:false, one that can't be read has its own error.
class MgetHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    std::vector<MgetDoc> docs;
    if (!ParseMgetBody(FlattenBody(request.body), request.Param("index"), docs,
                       writer)) {
      co_return {};
    }
    struct IndexDocs {
      std::string ids;
      FetchedSources sources;
      std::optional<EsError> error;
    };
    irs::containers::NodeHashMap<std::string_view, IndexDocs> indexes;
    for (const auto& doc : docs) {
      auto& ids = indexes[doc.index].ids;
      absl::StrAppend(&ids, ids.empty() ? "" : ",", SqlLiteral(doc.id));
    }
    for (auto& [index, found] : indexes) {
      found.error = co_await FetchSources(ctx, index, found.ids, found.sources);
    }
    SourceFilter filter;
    ReadSourceFilter(request, filter);
    SourceWriter source_writer{filter};
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"docs":[)");
    for (const auto& doc : docs) {
      if (&doc != docs.data()) {
        sb.Comma();
      }
      sb.AppendRaw(R"({"_index":)");
      sb.AppendQuoted(std::string_view{doc.index});
      sb.AppendRaw(R"(,"_id":)");
      sb.AppendQuoted(std::string_view{doc.id});
      const auto& [ids, sources, error] = indexes.find(doc.index)->second;
      if (error) {
        sb.AppendRaw(R"(,"error":)");
        AppendError(sb, error->type, error->reason);
      } else if (const auto it = sources.by_id.find(doc.id);
                 it == sources.by_id.end()) {
        sb.AppendRaw(R"(,"found":false)");
      } else {
        sb.AppendRaw(
          R"(,"_version":1,"_seq_no":0,"_primary_term":1,"found":true)");
        if (doc.source ? doc.source->fetch : filter.fetch) {
          sb.AppendRaw(R"(,"_source":)");
          if (doc.source) {
            SourceWriter{*doc.source}.Append(it->second, sb);
          } else {
            source_writer.Append(it->second, sb);
          }
        }
      }
      sb.AppendRaw("}");
    }
    sb.AppendRaw("]}");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

// HEAD /{index}/_doc/{id} -- document existence (200 / 404, no body).
class ExistsDocHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    auto result = co_await RunSql(
      ctx,
      absl::StrCat("SELECT 1 FROM \"es\".", SqlIdentifier(index),
                   " WHERE \"_id\" = ", SqlLiteral(request.Param("id")),
                   " LIMIT 1"),
      writer, index);
    if (!result) {
      co_return {};
    }
    if (result->RowCount() == 0) {
      WriteError(writer, HttpStatus::NotFound, "not_found", "");
    } else {
      WriteJson(writer, HttpStatus::Ok, "{}");
    }
    co_return {};
  }
};

// GET /{index} -- index info: aliases (none yet), mappings, minimal settings.
class IndexInfoHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    auto result = co_await RunSql(
      ctx, absl::StrCat("CALL es_mapping(", SqlLiteral(index), ")"), writer,
      index);
    if (!result) {
      co_return {};
    }
    const ColumnTexts mappings{*result, 0, CellText::kSqlText};
    WriteJson(writer, HttpStatus::Ok,
              absl::StrCat(R"({")", index, R"(":{"aliases":{},"mappings":)",
                           mappings[0],
                           R"(,"settings":{"index":{"number_of_shards":"1",)"
                           R"("number_of_replicas":"0","provided_name":")",
                           index, R"("}}}})"));
    co_return {};
  }
};

std::string_view RealmType(std::string_view method) {
  if (method == "oauth" || method == "jwt") {
    return "jwt";
  }
  if (method == "ldap") {
    return "ldap";
  }
  if (method == "cert") {
    return "pki";
  }
  return "native";
}

// GET /_security/_authenticate -- the role the request runs as, in
// Elasticsearch's shape: the method that admitted it is the realm.
class AuthenticateHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest&,
                        http::HttpResponseWriter& writer) override {
    auto result = co_await RunSql(
      ctx,
      "SELECT current_user, coalesce(system_user, ''), g.rolname "
      "FROM (SELECT current_user AS name) AS me "
      "LEFT JOIN pg_roles r ON r.rolname = me.name "
      "LEFT JOIN pg_auth_members m ON m.member = r.oid "
      "LEFT JOIN pg_roles g ON g.oid = m.roleid ORDER BY g.rolname",
      writer);
    if (!result) {
      co_return {};
    }
    const ColumnTexts user{*result, 0, CellText::kText};
    const ColumnTexts system_user{*result, 1, CellText::kText};
    const ColumnTexts roles{*result, 2, CellText::kText};
    const auto method = system_user[0].substr(0, system_user[0].find(':'));
    const std::string_view realm = method.empty() ? "trust" : method;
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"username":)");
    sb.AppendQuoted(user[0]);
    sb.AppendRaw(R"(,"roles":[)");
    for (size_t row = 0, listed = 0; row < roles.size(); ++row) {
      if (roles.IsNull(row)) {
        continue;
      }
      if (listed++ != 0) {
        sb.AppendRaw(',');
      }
      sb.AppendQuoted(roles[row]);
    }
    sb.AppendRaw(R"(],"full_name":null,"email":null,"metadata":{},)"
                 R"("enabled":true)");
    for (const std::string_view key : {R"(,"authentication_realm":{"name":)",
                                       R"(,"lookup_realm":{"name":)"}) {
      sb.AppendRaw(key);
      sb.AppendQuoted(realm);
      sb.AppendRaw(R"(,"type":)");
      sb.AppendQuoted(RealmType(realm));
      sb.AppendRaw('}');
    }
    sb.AppendRaw(R"(,"authentication_type":)");
    sb.AppendQuoted(RealmType(realm) == "jwt" ? "token" : "realm");
    sb.AppendRaw('}');
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
};

// GET /_cat/count [?format=json] -- total doc count across ES indices.
class CatCountHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    auto result = co_await RunSql(
      ctx, "SELECT coalesce(sum(docs_count), 0) FROM es_cat_indices()", writer);
    if (!result) {
      co_return {};
    }
    const auto count = ColumnValues<int64_t>(*result, 0).front();
    if (request.Query("format") == "json") {
      WriteJson(writer, HttpStatus::Ok,
                absl::StrCat(R"([{"count":")", count, R"("}])"));
    } else {
      WriteText(writer, HttpStatus::Ok, absl::StrCat(count, "\n"));
    }
    co_return {};
  }
};

}  // namespace

std::unique_ptr<HttpHandler> Make(Endpoint endpoint) {
  switch (endpoint) {
    case Endpoint::Root:
      return std::make_unique<RootHandler>();
    case Endpoint::Health:
      return std::make_unique<HealthHandler>();
    case Endpoint::CatIndices:
      return std::make_unique<CatIndicesHandler>();
    case Endpoint::CatCount:
      return std::make_unique<CatCountHandler>();
    case Endpoint::Authenticate:
      return std::make_unique<AuthenticateHandler>();
    case Endpoint::Bulk:
      return std::make_unique<BulkHandler>();
    case Endpoint::NodesStats:
      return std::make_unique<NodesStatsHandler>();
    case Endpoint::ClusterSettings:
      return std::make_unique<ClusterSettingsHandler>();
    case Endpoint::IndexStats:
      return std::make_unique<IndexStatsHandler>();
    case Endpoint::ForceMerge:
      return std::make_unique<ForceMergeHandler>();
    case Endpoint::Refresh:
      return std::make_unique<RefreshHandler>();
    case Endpoint::CreateIndex:
      return std::make_unique<CreateIndexHandler>();
    case Endpoint::DeleteIndex:
      return std::make_unique<DeleteIndexHandler>();
    case Endpoint::IndexExists:
      return std::make_unique<IndexExistsHandler>();
    case Endpoint::IndexInfo:
      return std::make_unique<IndexInfoHandler>();
    case Endpoint::Mapping:
      return std::make_unique<MappingHandler>();
    case Endpoint::Doc:
      return std::make_unique<DocHandler>(EsAction::Index);
    case Endpoint::CreateDoc:
      return std::make_unique<DocHandler>(EsAction::Create);
    case Endpoint::DeleteDoc:
      return std::make_unique<DocHandler>(EsAction::Delete);
    case Endpoint::UpdateDoc:
      return std::make_unique<DocHandler>(EsAction::Update);
    case Endpoint::GetDoc:
      return std::make_unique<GetDocHandler>();
    case Endpoint::ExistsDoc:
      return std::make_unique<ExistsDocHandler>();
    case Endpoint::GetSource:
      return std::make_unique<GetSourceHandler>();
    case Endpoint::Mget:
      return std::make_unique<MgetHandler>();
    case Endpoint::Count:
      return std::make_unique<CountHandler>();
    case Endpoint::Explain:
      return std::make_unique<ExplainHandler>();
    case Endpoint::DeleteByQuery:
      return std::make_unique<DeleteByQueryHandler>();
    case Endpoint::Msearch:
      return std::make_unique<MsearchHandler>();
    case Endpoint::Search:
      return std::make_unique<SearchHandler>();
    case Endpoint::Scroll:
      return std::make_unique<ScrollHandler>();
    case Endpoint::ClearScroll:
      return std::make_unique<ClearScrollHandler>();
  }
  SDB_UNREACHABLE();
}

}  // namespace sdb::network::http::es
