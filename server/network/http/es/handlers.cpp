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

#include "server/network/http/es/handlers.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <array>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/async/make.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/make.hpp>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/json/builder.hpp"
#include "iresearch/utils/json/simdjson_sink.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/function/table/es.hpp"
#include "server/function/types/float.hpp"
#include "server/network/http/common.hpp"
#include "server/network/http/es/common.hpp"
#include "server/network/http/es/dsl.hpp"
#include "server/network/http/handler.hpp"
#include "server/network/http/prepared_source.hpp"
#include "server/network/http/result_texts.hpp"
#include "server/session/connection.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/settings/settings.hpp"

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

yaclib::Task<std::unique_ptr<duckdb::QueryResult>> RunInStoredOrder(
  RequestContext& ctx, std::string_view sql, http::HttpResponseWriter& writer,
  std::string_view index) {
  static constexpr std::array<std::string_view, 1> kOrder{
    duckdb::PreserveInsertionOrderSetting::Name};
  auto& context = *ctx.Connection().context;
  const auto settings = KeepSettings(context, kOrder);
  SessionSettings::Restore(context, kOrder[0],
                           {.value = duckdb::Value::BOOLEAN(true)});
  co_return co_await RunSql(ctx, sql, writer, index);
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

void AppendScore(sdb::utils::JsonBuilder& sb, float score) {
  char buffer[irs::pg::kNumberStrMaxLen];
  const auto* end =
    duckdb::NumberText::WriteFloat<duckdb::NumberText::Postgres>(score, buffer);
  sb.AppendRaw(std::string_view{buffer, static_cast<size_t>(end - buffer)});
}

std::string ReadDocuments(std::string_view columns, std::string_view index,
                          std::string_view condition) {
  const auto documents =
    absl::StrCat("\"es\".", duckdb::SQLQuotedIdentifier::ToString(index));
  return absl::StrCat("SELECT ", columns, " FROM ", documents, " WHERE ",
                      duckdb::SQLString::ToString(documents),
                      "::regclass IS NOT NULL AND \"_id\" ", condition);
}

bool HasFlag(const HttpRequest& request, std::string_view name) {
  return absl::c_any_of(request.query, [&](const HttpParam& param) {
    return param.name == name && (param.value.empty() || param.value == "true");
  });
}

void AppendTotal(sdb::utils::JsonBuilder& sb, const HttpRequest& request,
                 int64_t total) {
  if (HasFlag(request, "rest_total_hits_as_int")) {
    sb.AppendRaw("\"total\":");
    sb.Append(total);
    return;
  }
  sb.AppendRaw(R"("total":{"value":)");
  sb.Append(total);
  sb.AppendRaw(R"(,"relation":"eq"})");
}

constexpr std::string_view kConstantExplanation =
  R"({"value":1.0,"description":"constant score, the query has no )"
  R"(full-text clause","details":[]})";

// The official clients post to bare /_bulk and route via per-line _index;
// peek the FIRST action line for it (es_bulk enforces that every line names
// the same index -- multi-index bulks are not supported).
std::string FirstActionIndex(std::string_view body, size_t capacity) {
  const auto line = body.substr(0, body.find('\n'));
  try {
    utils::JsonParser json;
    if (json.Parse(line, capacity) != simdjson::SUCCESS) {
      return {};
    }
    for (auto action : json.Document().get_object()) {
      for (auto param : action.value().get_object()) {
        std::string_view key;
        if (param.unescaped_key().get(key) != simdjson::SUCCESS) {
          return {};
        }
        if (key == "_index") {
          std::string_view index;
          if (param.value().get_string().get(index) == simdjson::SUCCESS) {
            return std::string{index};
          }
          return {};
        }
      }
    }
  } catch (const std::exception&) {
  }
  return {};
}

constexpr size_t kBulkResponseFlushBytes = 64 << 10;
constexpr size_t kBulkItemReserve = 4 << 10;
constexpr std::string_view kBulkItemHead = R"({")";
constexpr std::string_view kBulkItemIndex = R"(":{"_index":)";
constexpr std::string_view kBulkItemId = R"(,"_id":)";
constexpr std::string_view kBulkItemTail =
  R"(,"_version":1,"result":"created","_shards":{"total":1,)"
  R"("successful":1,"failed":0},"_seq_no":0,"_primary_term":1,)"
  R"("status":201}})";

std::string_view BulkOp(const connector::EsBulkItem& item) {
  return item.create ? "create" : "index";
}

std::string_view BulkId(const connector::EsBulkItem& item) {
  return item.id.empty()
           ? std::string_view{item.generated.data(), item.generated.size()}
           : item.id;
}

size_t BulkItemSize(const connector::EsBulkItem& item, std::string_view index) {
  const auto written = BulkId(item);
  const size_t id = written.size() + (written.starts_with('"') ? 0 : 2);
  return kBulkItemHead.size() + BulkOp(item).size() + kBulkItemIndex.size() +
         index.size() + kBulkItemId.size() + id + kBulkItemTail.size();
}

void AppendBulkItem(std::string& out, const connector::EsBulkItem& item,
                    std::string_view index) {
  absl::StrAppend(&out, kBulkItemHead, BulkOp(item), kBulkItemIndex, index,
                  kBulkItemId);
  const auto id = BulkId(item);
  if (id.starts_with('"')) {
    out.append(id);
  } else {
    absl::StrAppend(&out, "\"", id, "\"");
  }
  out.append(kBulkItemTail);
}

// POST|PUT [/{index}]/_bulk
class BulkHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto padded = FlattenBody(request.body, simdjson::SIMDJSON_PADDING);
    const std::string_view body{padded.data(),
                                padded.size() - simdjson::SIMDJSON_PADDING};
    std::string index{request.Param("index")};
    if (index.empty()) {
      index = FirstActionIndex(body, padded.size());
    }
    if (index.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "an index is required in the request URL or in the action "
                 "metadata");
      co_return {};
    }
    const auto start = duckdb::TimePoint::Tick();

    const auto sql = absl::StrCat(
      "INSERT INTO \"es\".", duckdb::SQLQuotedIdentifier::ToString(index),
      " SELECT * FROM es_bulk_source(", duckdb::SQLString::ToString(index),
      connector::EsBulkIsParallel(body.size()) ? ", true)" : ")");
    auto prepared = PrepareCached(ctx, PreparedSlotId::EsBulk, sql);
    if (!prepared.statement) {
      WriteSqlError(writer, prepared.error, index);
      co_return {};
    }
    std::vector<std::vector<connector::EsBulkItem>> items;
    const connector::EsBulkInput input{
      .body = body, .capacity = padded.size(), .items = &items};
    auto& connection = ConnectionContext::Get(*ctx.Connection().context);
    connection.SetSideChannel(&input);
    const absl::Cleanup clear = [&] {
      connection.SetSideChannel<const connector::EsBulkInput>(nullptr);
    };
    auto result = co_await ctx.RunPrepared(*prepared.statement);
    if (result->HasError()) {
      WriteSqlError(writer, result->GetErrorObject(), index);
      co_return {};
    }
    const std::string head = absl::StrCat("{\"took\":", start.ElapsedMillis(),
                                          ",\"errors\":false,\"items\":[");
    static constexpr std::string_view kTail = "]}";
    sdb::utils::JsonBuilder index_json;
    index_json.AppendQuoted(index);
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

// POST /{index}/_doc, PUT|POST /{index}/_doc/{id}
class DocHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    std::string id{request.Param("id")};
    if (id.empty()) {
      id = connector::GenerateEsDocId();
    }
    const auto body = ReadTextBody(request, writer);
    if (!body) {
      co_return {};
    }
    const auto sql = absl::StrCat(
      "INSERT INTO \"es\".", duckdb::SQLQuotedIdentifier::ToString(index),
      " SELECT * FROM es_doc(", duckdb::SQLString::ToString(index), ", ",
      duckdb::SQLString::ToString(id), ", ", duckdb::SQLString::ToString(*body),
      ")");
    if (!co_await RunSql(ctx, sql, writer, index, /*writes=*/true)) {
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(index);
    sb.AppendRaw(R"(,"_id":)");
    sb.AppendQuoted(std::string_view{id});
    sb.AppendRaw(R"(,"_version":1,"result":"created","_shards":{"total":1,)"
                 R"("successful":1,"failed":0},"_seq_no":0,)"
                 R"("_primary_term":1})");
    WriteJson(writer, HttpStatus::Created, std::string_view{sb.View()});
    co_return {};
  }
};

// POST|GET /{index}/_refresh and /_refresh ('' = every ES index)
class RefreshHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto sql =
      absl::StrCat("CALL es_refresh(",
                   duckdb::SQLString::ToString(request.Param("index")), ")");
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
      ReadDocuments("\"_source\"", index,
                    absl::StrCat("= ", duckdb::SQLString::ToString(id))),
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
    sb.AppendRaw(R"(,"_version":1,"_seq_no":0,"_primary_term":1,)"
                 R"("found":true,"_source":)");
    sb.AppendRaw(source[0]);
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
    auto result = co_await RunSql(
      ctx,
      ReadDocuments("\"_source\"", index,
                    absl::StrCat("= ", duckdb::SQLString::ToString(id))),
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
    WriteJson(writer, HttpStatus::Ok, source[0]);
    co_return {};
  }
};

// match queries plan only against the inverted index relation; the index
// snapshot also gives them ES refresh visibility. Filter-only queries scan
// the table.
std::string SearchRelation(std::string_view index, const SearchRequest& spec) {
  return spec.uses_match
           ? absl::StrCat("\"es\".",
                          duckdb::SQLQuotedIdentifier::ToString(
                            absl::StrCat(index, connector::kEsTextIndexSuffix)))
           : absl::StrCat("\"es\".",
                          duckdb::SQLQuotedIdentifier::ToString(index));
}

// A wildcard index pattern resolves against nothing here (no pattern
// support yet); like ES with allow_no_indices, that is an empty 200 without
// executing the query (rally telemetry searches .ml-anomalies-* this way).
bool IsIndexPattern(std::string_view index) { return index.contains('*'); }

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
  bool include_source = true;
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
  sb.AppendRaw(state.include_source ? "true" : "false");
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
        ok = value.get_bool().get(state.include_source) == simdjson::SUCCESS;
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
void WriteScrollPage(const HttpRequest& request,
                     http::HttpResponseWriter& writer, ScrollState& state,
                     duckdb::QueryResult* result, int64_t took) {
  std::optional<ColumnTexts> ids;
  std::optional<ColumnTexts> sources;
  if (result) {
    ids.emplace(*result, 0, CellText::kSqlText);
    if (state.include_source) {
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
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw("{\"_scroll_id\":");
  sb.AppendQuoted(std::string_view{EncodeScrollId(state)});
  sb.AppendRaw(",\"took\":");
  sb.Append(took);
  sb.AppendRaw(R"(,"timed_out":false,"_shards":{"total":1,"successful":1,)"
               R"("skipped":0,"failed":0},"hits":{)");
  AppendTotal(sb, request, state.total);
  sb.AppendRaw(R"(,"max_score":null,"hits":[)");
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
      sb.AppendRaw((*sources)[row]);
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
  if (state.include_source) {
    absl::StrAppend(&sql, ", \"_source\"");
  }
  absl::StrAppend(&sql, " FROM ", relation, " WHERE ",
                  spec.where.empty() ? "TRUE" : spec.where);
  if (!state.last_id.empty()) {
    absl::StrAppend(&sql, " AND \"_id\" > ",
                    duckdb::SQLString::ToString(state.last_id));
  }
  absl::StrAppend(&sql, " ORDER BY \"_id\" LIMIT ", state.size);
  return sql;
}

// Appends `"name":{...}` to the aggregations fragment; each aggregation is
// one GROUP-BY/aggregate statement over the query's relation and WHERE.
// false = the error response is already written.
yaclib::Task<bool> RunAggregation(
  RequestContext& ctx, const Aggregation& agg, const std::string& relation,
  const std::string& where, const FieldTypes& fields, std::string_view index,
  sdb::utils::JsonBuilder& sb, http::HttpResponseWriter& writer) {
  const auto field = duckdb::SQLQuotedIdentifier::ToString(agg.field);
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
      const auto type = fields.find(agg.field);
      const bool adds_dates = (agg.kind == Aggregation::Kind::kAvg ||
                               agg.kind == Aggregation::Kind::kSum) &&
                              type != fields.end() && type->second == "date";
      sql = absl::StrCat("SELECT ", fn, adds_dates ? "(epoch_ms(" : "(", field,
                         adds_dates ? ")) FROM " : ") FROM ", relation,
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
    ctx,
    absl::StrCat("CALL es_mapping(", duckdb::SQLString::ToString(index), ")"),
    writer, index);
  if (!result) {
    co_return false;
  }
  const ColumnTexts mapping{*result, 0, CellText::kSqlText};
  if (!ParseFieldTypes(mapping[0], fields)) {
    WriteError(writer, HttpStatus::InternalServerError, "exception",
               "malformed index mapping");
    co_return false;
  }
  co_return true;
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

// GET|POST /{index}/_search
class SearchHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto index = request.Param("index");
    if (IsIndexPattern(index)) {
      WriteJson(writer, HttpStatus::Ok,
                R"({"took":0,"timed_out":false,"_shards":{"total":0,)"
                R"("successful":0,"skipped":0,"failed":0},"hits":{)"
                R"("total":{"value":0,"relation":"eq"},"max_score":null,)"
                R"("hits":[]}})");
      co_return {};
    }
    const auto start = duckdb::TimePoint::Tick();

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
    spec.explain = HasFlag(request, "explain");
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, index, fields, writer)) {
      co_return {};
    }
    // The body overrides URL params; no body = match_all.
    if (!ParseSearchBody(FlattenBody(request.body), fields, spec, writer)) {
      co_return {};
    }

    if (WantsScroll(request)) {
      co_await HandleScroll(ctx, request, writer, index, spec, start);
      co_return {};
    }

    const auto relation = SearchRelation(index, spec);
    // Relevance order: real BM25 over the index scan (pushes TopK down);
    // explicit field sorts render null scores like ES.
    const bool relevance = spec.uses_match && spec.order_by.empty();
    // Query-then-fetch, like ES: rank by score/sort WITHOUT projecting
    // _source (TOP_N sits above the scan, so projecting _source here would
    // materialize the stored doc for EVERY match before the limit prunes --
    // seconds for a common term). _source is fetched for the final page only.
    const bool explains = spec.explain && spec.uses_match;
    std::string sql = "SELECT \"_id\"";
    const duckdb::idx_t sort_base = 1;
    for (const auto& field : spec.sort_fields) {
      absl::StrAppend(&sql, ", ", duckdb::SQLQuotedIdentifier::ToString(field));
    }
    if (relevance) {
      absl::StrAppend(&sql, ", BM25(t.tableoid) AS \"_score\"");
    } else if (explains) {
      absl::StrAppend(&sql, ", BM25(t.tableoid) AS \"_explained_score\"");
    }
    if (explains) {
      absl::StrAppend(
        &sql, ", ts_explain_json(ts_explain(t.tableoid)) AS \"_explanation\"");
    }
    absl::StrAppend(&sql, " FROM ", relation, " AS t");
    if (!spec.where.empty()) {
      absl::StrAppend(&sql, " WHERE ", spec.where);
    }
    if (relevance) {
      absl::StrAppend(&sql, " ORDER BY \"_score\" DESC, \"_id\"");
    } else if (!spec.order_by.empty()) {
      const bool has_rowid_field =
        absl::c_any_of(fields, [](const auto& field) {
          return absl::EqualsIgnoreCase(field.first, "rowid");
        });
      absl::StrAppend(&sql, " ORDER BY ", spec.order_by,
                      has_rowid_field ? ", \"_id\"" : ", rowid");
    }
    absl::StrAppend(&sql, " LIMIT ", spec.size, " OFFSET ", spec.from);

    auto result = co_await RunInStoredOrder(ctx, sql, writer, index);
    if (!result) {
      co_return {};
    }
    const ColumnTexts ids{*result, 0, CellText::kSqlText};
    const auto rows = ids.size();

    // Fetch _source for just this page, by PK -- point lookups, not a scan.
    std::optional<ColumnTexts> source_ids;
    std::optional<ColumnTexts> sources;
    irs::containers::FlatHashMap<std::string_view, std::string_view>
      source_by_id;
    if (spec.include_source && rows > 0) {
      std::string in;
      for (duckdb::idx_t row = 0; row < rows; ++row) {
        absl::StrAppend(&in, row > 0 ? "," : "",
                        duckdb::SQLString::ToString(ids[row]));
      }
      auto source_result = co_await RunSql(
        ctx,
        absl::StrCat("SELECT \"_id\", \"_source\" FROM \"es\".",
                     duckdb::SQLQuotedIdentifier::ToString(index),
                     " WHERE \"_id\" IN (", in, ")"),
        writer, index);
      if (!source_result) {
        co_return {};
      }
      source_ids.emplace(*source_result, 0, CellText::kSqlText);
      sources.emplace(*source_result, 1, CellText::kSqlText);
      source_by_id.reserve(sources->size());
      for (size_t row = 0; row < sources->size(); ++row) {
        source_by_id.emplace((*source_ids)[row], (*sources)[row]);
      }
    }

    // The page bounds the total exactly unless it is full (or skipped past
    // the end); only then pay for the count.
    int64_t total = spec.from + static_cast<int64_t>(rows);
    if (static_cast<int64_t>(rows) == spec.size ||
        (rows == 0 && spec.from > 0)) {
      std::string count_sql = absl::StrCat("SELECT count(*) FROM ", relation);
      if (!spec.where.empty()) {
        absl::StrAppend(&count_sql, " WHERE ", spec.where);
      }
      auto count_result = co_await RunSql(ctx, count_sql, writer, index);
      if (!count_result) {
        co_return {};
      }
      total = ColumnValues<int64_t>(*count_result, 0).front();
    }

    // Filter-only queries score a constant 1.0; field sorts render null
    // scores like ES.
    const bool scored = spec.order_by.empty();
    const duckdb::idx_t score_column = sort_base + spec.sort_fields.size();
    const duckdb::idx_t explanation_column = score_column + 1;
    const auto scores = relevance ? ColumnValues<float>(*result, score_column)
                                  : std::vector<float>{};
    std::optional<ColumnTexts> explanations;
    if (explains) {
      explanations.emplace(*result, explanation_column, CellText::kSqlText);
    }
    std::vector<ColumnTexts> sorts;
    sorts.reserve(spec.sort_fields.size());
    for (size_t i = 0; i < spec.sort_fields.size(); ++i) {
      sorts.emplace_back(*result, sort_base + i, CellText::kEsJson);
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw("{\"took\":");
    sb.Append(start.ElapsedMillis());
    sb.AppendRaw(R"(,"timed_out":false,"_shards":{"total":1,)"
                 R"("successful":1,"skipped":0,"failed":0},"hits":{)");
    AppendTotal(sb, request, total);
    sb.AppendRaw(",\"max_score\":");
    if (rows == 0 || !scored) {
      sb.AppendRaw("null");
    } else if (relevance) {
      AppendScore(sb, scores[0]);
    } else {
      sb.AppendRaw("1.0");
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
      } else if (relevance) {
        AppendScore(sb, scores[row]);
      } else {
        sb.AppendRaw("1.0");
      }
      if (spec.explain) {
        sb.AppendRaw(",\"_explanation\":");
        if (explanations) {
          sb.AppendRaw((*explanations)[row]);
        } else {
          sb.AppendRaw(kConstantExplanation);
        }
      }
      if (spec.include_source) {
        sb.AppendRaw(",\"_source\":");
        const auto it = source_by_id.find(ids[row]);
        // A doc deleted between rank and fetch leaves an empty object.
        sb.AppendRaw(it != source_by_id.end() ? it->second
                                              : std::string_view{"{}"});
      }
      if (!sorts.empty()) {
        sb.AppendRaw(",\"sort\":[");
        for (size_t i = 0; i < sorts.size(); ++i) {
          if (i > 0) {
            sb.AppendRaw(",");
          }
          sb.AppendRaw(sorts[i][row]);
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
                                     fields, index, sb, writer)) {
          co_return {};
        }
      }
      sb.AppendRaw("}");
    }
    sb.AppendRaw("}");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }

 private:
  // Initial scroll page: exact total once (it rides in the scroll id), then
  // the first keyset page.
  yaclib::Task<> HandleScroll(RequestContext& ctx, const HttpRequest& request,
                              http::HttpResponseWriter& writer,
                              std::string_view index, SearchRequest& spec,
                              duckdb::TimePoint start) {
    for (const auto& [key, value] : request.query) {
      if (key == "sort" && value != "_doc" && value != "_doc:asc") {
        WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                   "scroll supports only the _doc sort order yet");
        co_return {};
      }
    }
    if (!spec.sort_fields.empty() || !spec.aggs.empty() || spec.from != 0 ||
        spec.explain) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "scroll supports only plain _doc-ordered requests yet");
      co_return {};
    }

    const auto relation = SearchRelation(index, spec);
    std::string count_sql = absl::StrCat("SELECT count(*) FROM ", relation);
    if (!spec.where.empty()) {
      absl::StrAppend(&count_sql, " WHERE ", spec.where);
    }
    auto count_result = co_await RunSql(ctx, count_sql, writer, index);
    if (!count_result) {
      co_return {};
    }

    ScrollState state{
      .index = std::string{index},
      .query = std::move(spec.query_raw),
      .size = spec.size,
      .total = ColumnValues<int64_t>(*count_result, 0).front(),
      .include_source = spec.include_source,
    };
    auto result =
      co_await RunSql(ctx, ScrollPageSql(relation, spec, state), writer, index);
    if (!result) {
      co_return {};
    }
    WriteScrollPage(request, writer, state, result.get(),
                    start.ElapsedMillis());
    co_return {};
  }
};

// GET|POST /_search/scroll: decode the cursor, re-translate the embedded
// query, fetch the next keyset page.
class ScrollHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto start = duckdb::TimePoint::Tick();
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
      WriteScrollPage(request, writer, state, nullptr, start.ElapsedMillis());
      co_return {};
    }
    FieldTypes fields;
    if (!co_await FetchFieldTypes(ctx, state.index, fields, writer)) {
      co_return {};
    }
    SearchRequest spec;
    if (!TranslateStoredQuery(state.query, fields, spec, writer)) {
      co_return {};
    }
    spec.include_source = state.include_source;
    auto result = co_await RunSql(
      ctx, ScrollPageSql(SearchRelation(state.index, spec), spec, state),
      writer, state.index);
    if (!result) {
      co_return {};
    }
    WriteScrollPage(request, writer, state, result.get(),
                    start.ElapsedMillis());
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
    if (!ParseCountBody(FlattenBody(request.body), fields, spec, writer)) {
      co_return {};
    }
    auto sql =
      absl::StrCat("SELECT count(*) FROM ", SearchRelation(index, spec));
    if (!spec.where.empty()) {
      absl::StrAppend(&sql, " WHERE ", spec.where);
    }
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
    if (!ParseExplainBody(FlattenBody(request.body), fields, spec, writer)) {
      co_return {};
    }
    const auto key = duckdb::SQLString::ToString(id);
    auto sql = absl::StrCat(
      "SELECT m.hit FROM \"es\".", duckdb::SQLQuotedIdentifier::ToString(index),
      " AS d LEFT JOIN (SELECT ",
      spec.uses_match
        ? "BM25(t.tableoid), ts_explain_json(ts_explain(t.tableoid))"
        : "TRUE",
      " AS hit FROM ", SearchRelation(index, spec),
      " AS t WHERE \"_id\" = ", key);
    if (!spec.where.empty()) {
      absl::StrAppend(&sql, " AND (", spec.where, ")");
    }
    absl::StrAppend(&sql, ") AS m ON TRUE WHERE d.\"_id\" = ", key);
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
      sb.AppendRaw(spec.uses_match ? hit[0] : kConstantExplanation);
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
    const auto sql =
      absl::StrCat("CALL es_create_index(", duckdb::SQLString::ToString(index),
                   ", ", duckdb::SQLString::ToString(*body), ")");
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
    const auto sql =
      absl::StrCat("CALL es_drop_index(",
                   duckdb::SQLString::ToString(request.Param("index")), ")");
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
      absl::StrCat("CALL es_mapping(",
                   duckdb::SQLString::ToString(request.Param("index")), ")");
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
    const auto sql =
      absl::StrCat("CALL es_mapping(", duckdb::SQLString::ToString(index), ")");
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

// GET|POST [/{index}]/_mget: {"ids":[...]} or {"docs":[{"_index","_id"},...]}.
// One answer per entry, in the order of the request; a missing document or
// index is the answer of its entry, not an error of the request.
class MgetHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    std::vector<Item> items;
    if (!ParseItems(FlattenBody(request.body), request.Param("index"), items,
                    writer)) {
      co_return {};
    }
    std::vector<Documents> read;
    irs::containers::FlatHashMap<std::string_view, size_t> position;
    for (const auto& item : items) {
      const auto [it, added] = position.try_emplace(item.index, read.size());
      if (added) {
        read.push_back({.index = item.index});
      }
      auto& ids = read[it->second].ids;
      absl::StrAppend(&ids, ids.empty() ? "IN (" : ",",
                      duckdb::SQLString::ToString(item.id));
    }
    for (auto& documents : read) {
      documents.result = co_await ctx.RunQuery(
        ReadDocuments("\"_id\", \"_source\"", documents.index,
                      absl::StrCat(documents.ids, ")")),
        /*writes=*/false);
      if (!documents.result->HasError()) {
        documents.Index();
        continue;
      }
      const auto& error = documents.result->GetErrorObject();
      if (irs::pg::ToSqlError(error).errcode != ERRCODE_UNDEFINED_TABLE) {
        WriteSqlError(writer, error, documents.index);
        co_return {};
      }
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"docs":[)");
    for (size_t i = 0; i < items.size(); ++i) {
      const auto& item = items[i];
      if (i > 0) {
        sb.AppendRaw(",");
      }
      sb.AppendRaw(R"({"_index":)");
      sb.AppendQuoted(std::string_view{item.index});
      sb.AppendRaw(R"(,"_id":)");
      sb.AppendQuoted(std::string_view{item.id});
      const auto& documents = read[position.find(item.index)->second];
      if (documents.result->HasError()) {
        sb.AppendRaw(R"(,"error":{"type":"index_not_found_exception",)"
                     R"("reason":)");
        sb.AppendQuoted(
          std::string_view{absl::StrCat("no such index [", item.index, "]")});
        sb.AppendRaw("}}");
        continue;
      }
      const auto it = documents.source_by_id.find(item.id);
      if (it == documents.source_by_id.end()) {
        sb.AppendRaw(R"(,"found":false})");
        continue;
      }
      sb.AppendRaw(R"(,"_version":1,"_seq_no":0,"_primary_term":1,)"
                   R"("found":true)");
      if (item.include_source) {
        sb.AppendRaw(R"(,"_source":)");
        sb.AppendRaw(it->second);
      }
      sb.AppendRaw("}");
    }
    sb.AppendRaw("]}");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }

 private:
  struct Item {
    std::string index;
    std::string id;
    bool include_source = true;
  };

  struct Documents {
    void Index() {
      texts.emplace_back(*result, 0, CellText::kSqlText);
      texts.emplace_back(*result, 1, CellText::kSqlText);
      source_by_id.reserve(texts[0].size());
      for (size_t row = 0; row < texts[0].size(); ++row) {
        source_by_id.emplace(texts[0][row], texts[1][row]);
      }
    }

    std::string_view index;
    std::string ids;
    std::unique_ptr<duckdb::QueryResult> result;
    std::vector<ColumnTexts> texts;
    irs::containers::FlatHashMap<std::string_view, std::string_view>
      source_by_id;
  };

  static std::optional<std::string> TextOf(simdjson::ondemand::value value) {
    const simdjson::ondemand::json_type type = value.type();
    switch (type) {
      case simdjson::ondemand::json_type::string:
        return std::string{std::string_view{value.get_string()}};
      case simdjson::ondemand::json_type::number:
      case simdjson::ondemand::json_type::boolean:
        return std::string{absl::StripAsciiWhitespace(value.raw_json_token())};
      default:
        return std::nullopt;
    }
  }

  static bool ParseItems(const std::string& body, std::string_view index,
                         std::vector<Item>& items,
                         http::HttpResponseWriter& writer) {
    const auto refuse = [&](std::string_view type, std::string_view reason) {
      WriteError(writer, HttpStatus::BadRequest, type, reason);
      return false;
    };
    std::string missing;
    size_t missing_parts = 0;
    const auto miss = [&](std::string_view part) {
      absl::StrAppend(&missing, ++missing_parts, ": ", part,
                      " is missing for doc ", items.size(), ";");
    };
    const auto add = [&](Item item, bool has_id) {
      if (item.index.empty()) {
        miss("index");
      }
      if (!has_id) {
        miss("id");
      }
      items.push_back(std::move(item));
    };
    try {
      utils::JsonParser json;
      if (json.Parse(body) != simdjson::SUCCESS) {
        return refuse("parsing_exception", "malformed _mget body");
      }
      for (auto field : json.Document().get_object()) {
        const std::string_view name = field.unescaped_key();
        if (name == "ids") {
          for (auto id : field.value().get_array()) {
            auto text = TextOf(id.value());
            if (!text) {
              return refuse("illegal_argument_exception",
                            "ids array element should only contain ids");
            }
            add({.index = std::string{index}, .id = *std::move(text)}, true);
          }
        } else if (name == "docs") {
          for (auto entry : field.value().get_array()) {
            simdjson::ondemand::object params;
            if (entry.get_object().get(params) != simdjson::SUCCESS) {
              return refuse("illegal_argument_exception",
                            "docs array element should include an object");
            }
            Item item{.index = std::string{index}};
            bool has_id = false;
            for (auto param : params) {
              const std::string key{std::string_view{param.unescaped_key()}};
              if (key == "_id") {
                if (auto text = TextOf(param.value())) {
                  item.id = *std::move(text);
                  has_id = true;
                }
              } else if (key == "_index") {
                if (auto text = TextOf(param.value())) {
                  item.index = *std::move(text);
                }
              } else if (key == "_source") {
                if (param.value().get_bool().get(item.include_source) !=
                    simdjson::SUCCESS) {
                  return refuse("illegal_argument_exception",
                                "only boolean [_source] is supported yet");
                }
              } else if (key == "stored_fields" || key == "version" ||
                         key == "version_type") {
                return refuse("illegal_argument_exception",
                              absl::StrCat("[docs] parameter [", key,
                                           "] is not supported yet"));
              } else if (key != "routing") {
                return refuse(
                  "parse_exception",
                  absl::StrCat(
                    "failed to parse multi get request. unknown field [", key,
                    "]"));
              }
            }
            add(std::move(item), has_id);
          }
        }
      }
    } catch (const std::exception& e) {
      return refuse("parsing_exception", e.what());
    }
    if (items.empty()) {
      missing = "1: no documents to get;";
    }
    return missing.empty() ||
           refuse("action_request_validation_exception",
                  absl::StrCat("Validation Failed: ", missing));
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
      ReadDocuments(
        "1", index,
        absl::StrCat("= ", duckdb::SQLString::ToString(request.Param("id")),
                     " LIMIT 1")),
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
      ctx,
      absl::StrCat("CALL es_mapping(", duckdb::SQLString::ToString(index), ")"),
      writer, index);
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
      return std::make_unique<DocHandler>();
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
