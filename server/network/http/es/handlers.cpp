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
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <simdjson.h>

#include <array>
#include <chrono>
#include <cstdlib>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/time.hpp>
#include <iresearch/common/types/timestamp.hpp>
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
#include "connector/functions/es_common.h"
#include "connector/functions/es_mapping.h"
#include "connector/functions/es_number.h"
#include "connector/functions/es_vector.h"
#include "connector/functions/es_write.h"
#include "network/http/common.h"
#include "network/http/es/aliases.h"
#include "network/http/es/common.h"
#include "network/http/es/dsl.h"
#include "network/http/es/indices.h"
#include "network/http/es/parameters.h"
#include "network/http/es/source_filter.h"
#include "network/http/handler.h"
#include "network/http/prepared_source.h"
#include "network/http/result_texts.h"
#include "pg/connection_context.h"
#include "server/utils/simdjson_sink.h"
#include "utils/json_builder.h"

namespace sdb::network::http::es {
namespace {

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

// Runs the statement for the index; when that name isn't an index, once more
// for the one its alias stands for, which the name becomes. The result can be
// an error. An index that lacks the document may be a new one of the same name,
// so the alias is looked up again. `read` takes what the alias stands for.
template<typename Sql>
QueryTask QueryIndex(RequestContext& ctx, std::string& index, Sql sql,
                     connector::EsReadIndex* read = nullptr) {
  const std::string name = index;
  duckdb::idx_t oid = 0;
  constexpr int kAttempts = 8;
  for (int attempt = 1;; ++attempt) {
    auto result = co_await ctx.RunQuery(sql(std::string_view{index}), false);
    const auto code = connector::ResultErrcode(*result);
    const bool missed =
      !result->HasError() && oid != 0 && result->RowCount() == 0;
    if (attempt == kAttempts || (!missed && !connector::MissesEsIndex(code))) {
      co_return result;
    }
    connector::EsReadIndex target;
    try {
      target = ResolveReadIndex(ctx, name);
    } catch (const std::exception& ex) {
      co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
    }
    if (missed ? target.oid == oid
               : target.index == index && code != ERRCODE_UNDEFINED_TABLE) {
      co_return result;
    }
    index = target.index;
    oid = target.oid;
    if (read) {
      *read = std::move(target);
    }
  }
}

// The same, but resolves null when the error is written.
template<typename Sql>
QueryTask RunOnIndex(RequestContext& ctx, std::string& index,
                     http::HttpResponseWriter& writer, Sql sql,
                     connector::EsReadIndex* read = nullptr) {
  auto result = co_await QueryIndex(ctx, index, std::move(sql), read);
  if (result->HasError()) {
    WriteSqlError(writer, result->GetErrorObject(), index);
    co_return nullptr;
  }
  co_return result;
}

using connector::EsAction;
using connector::EsBulkInput;
using connector::EsResult;
using connector::EsWriteItem;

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
      if (!RetriesConflict(_ctx, *result, attempt, statement.index)) {
        co_return result;
      }
    }
  }

  std::string Resolve(std::string_view name, bool require_alias) final {
    std::string index;
    auto& context = *_ctx.Connection().context;
    context.RunFunctionInTransaction([&] {
      duckdb::CatalogEntryRetriever retriever{context, duckdb::Role(context)};
      index = connector::ResolveEsWriteIndex(retriever, name, require_alias);
    });
    return index;
  }

  void ChangeMapping(
    std::string_view index,
    absl::FunctionRef<void(const duckdb::RoleAccess&)> change) final {
    connector::ChangeEsMapping(*_ctx.Connection().context,
                               std::array{std::string{index}}, change);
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

struct UpdatedSources {
  connector::EsUpdatedSources& kept;
  SourceFilter url;

  UpdatedSources(connector::EsUpdatedSources& sources,
                 const HttpRequest& request, bool bulk)
    : kept{sources} {
    kept.all = absl::c_any_of(request.query, [](const HttpParam& param) {
      return param.name == "_source" || param.name == "_source_includes" ||
             param.name == "_source_excludes";
    });
    kept.body_wins = !bulk;
    ReadSourceFilter(request.query, url);
  }

  void Append(const EsWriteItem& item, sdb::utils::JsonBuilder& sb) const {
    const auto it = kept.items.find(&item);
    if (it == kept.items.end()) {
      return;
    }
    const auto& [own, source] = it->second;
    SourceFilter filter;
    if (!own.empty()) {
      sdb::utils::JsonParser json;
      simdjson::ondemand::value value;
      if (json.Parse(absl::StrCat(R"({"_source":)", own, "}")) ==
            simdjson::SUCCESS &&
          json.Document()["_source"].get(value) == simdjson::SUCCESS) {
        ReadSourceFilter(value, filter);
      }
    } else {
      filter = url;
    }
    if (filter.fetch) {
      sb.AppendRaw(
        R"(,"get":{"_seq_no":0,"_primary_term":1,"found":true,"_source":)");
      SourceWriter{filter}.Append(source, sb);
      sb.EndObject();
    }
  }
};

HttpStatus AppendWriteResult(sdb::utils::JsonBuilder& sb,
                             const EsWriteItem& item,
                             const UpdatedSources& sources, bool bulk,
                             bool lists_pipelines) {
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
    if (lists_pipelines &&
        (item.action == EsAction::Index || item.action == EsAction::Create)) {
      sb.AppendRaw(R"(,"executed_pipelines":[])");
    }
    if (item.action == EsAction::Update) {
      sources.Append(item, sb);
    }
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
constexpr std::string_view kBulkItemPipelinesTail =
  R"(","_version":1,"result":"created","_shards":{"total":1,)"
  R"("successful":1,"failed":0},"_seq_no":0,"_primary_term":1,)"
  R"("executed_pipelines":[],"status":201}})";

std::string_view BulkItemHead(const connector::EsBulkItem& item) {
  return item.create ? R"({"create":{"_index":)" : R"({"index":{"_index":)";
}

std::string_view BulkItemId(const connector::EsBulkItem& item) {
  return item.id.empty()
           ? std::string_view{item.generated.data(), item.generated.size()}
           : item.id;
}

size_t BulkItemSize(const connector::EsBulkItem& item, std::string_view index,
                    std::string_view tail) {
  return BulkItemHead(item).size() + index.size() + BulkItemId(item).size() +
         tail.size();
}

void AppendBulkItem(std::string& out, const connector::EsBulkItem& item,
                    std::string_view index, std::string_view tail) {
  absl::StrAppend(&out, BulkItemHead(item), index, BulkItemId(item), tail);
}

yaclib::Task<> WriteGroupedBulk(http::HttpResponseWriter& writer,
                                const connector::EsBatch& batch,
                                const UpdatedSources& sources,
                                bool lists_pipelines,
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
    AppendWriteResult(sb, item, sources, true, lists_pipelines);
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
    const bool require_alias = QueryFlag(request, "require_alias", false);
    const bool lists_pipelines =
      QueryFlag(request, "list_executed_pipelines", false);
    connector::EsBulkResult output;
    const UpdatedSources sources{output.batch.sources, request, true};
    try {
      HttpWriter writes{ctx};
      writes.ReturnSources(output.batch.sources);
      co_await writes.ApplyBulk(request.Param("index"), require_alias, padded,
                                output);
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
      co_await WriteGroupedBulk(writer, output.batch, sources, lists_pipelines,
                                start);
      co_return {};
    }
    const auto& index = output.index;
    const auto& items = output.created;
    const std::string head = absl::StrCat("{\"took\":", TookMs(start),
                                          ",\"errors\":false,\"items\":[");
    static constexpr std::string_view kTail = "]}";
    const auto item_tail =
      lists_pipelines ? kBulkItemPipelinesTail : kBulkItemTail;
    sdb::utils::JsonBuilder index_json;
    index_json.AppendQuoted(index);
    index_json.AppendRaw(R"(,"_id":")");
    const std::string_view index_token = index_json.View();
    size_t length = head.size() + kTail.size();
    size_t count = 0;
    for (const auto& chunk : items) {
      for (const auto& item : chunk) {
        length += BulkItemSize(item, index_token, item_tail);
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
        AppendBulkItem(staging, item, index_token, item_tail);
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
                                                             : _action,
      .require_alias = QueryFlag(request, "require_alias", false)};
    std::optional<HttpWriter> writes;
    connector::EsUpdatedSources kept;
    const UpdatedSources sources{kept, request, false};
    try {
      writes.emplace(ctx);
      writes->ReturnSources(kept);
      co_await writes->ApplyDocument(item, padded.data() + padded.size());
    } catch (const std::exception& ex) {
      item.error = std::make_shared<duckdb::ErrorData>(ex);
    }
    if (item.error) {
      const auto error = DescribeWriteError(item);
      WriteError(writer, error.status, error.type, error.reason);
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    const auto status = AppendWriteResult(sb, item, sources, false, false);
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
    connector::EsIndicesOptions options;
    if (!ReadIndicesOptions(request, options, writer)) {
      co_return {};
    }
    const auto sql =
      absl::StrCat("CALL es_refresh(", SqlLiteral(request.Param("index")),
                   OptionArguments(options), ")");
    if (co_await RunSql(ctx, sql, writer)) {
      WriteJson(writer, HttpStatus::Ok,
                R"({"_shards":{"total":1,"successful":1,"failed":0}})");
    }
    co_return {};
  }
};

// True = the names include a field the index stores by itself, which is
// answered with an error.
yaclib::Task<bool> RefusesStoredFields(RequestContext& ctx, std::string index,
                                       std::vector<std::string> names,
                                       http::HttpResponseWriter& writer) {
  std::erase_if(names, [](std::string_view name) {
    return name.empty() || name.front() == '_';
  });
  if (names.empty()) {
    co_return false;
  }
  const auto result =
    co_await QueryIndex(ctx, index, [](std::string_view name) {
      return absl::StrCat("CALL sdb_es_field_types(", SqlLiteral(name), ")");
    });
  FieldTypes fields;
  if (result->HasError() ||
      !ParseFieldTypes(ColumnTexts{*result, 0, CellText::kSqlText}[0],
                       fields)) {
    co_return false;
  }
  for (const auto& name : names) {
    if (const auto it = fields.find(name);
        it != fields.end() && it->second.store) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 absl::StrCat("the stored field [", name,
                              "] is only supported in a search yet"));
      co_return true;
    }
  }
  co_return false;
}

// What the parameters of _doc and _mget return of a document.
SourceFilter ReadDocumentFilter(const HttpRequest& request) {
  SourceFilter filter;
  ReadSourceFilter(request.query, filter);
  if (absl::c_any_of(request.query, [](const HttpParam& param) {
        return param.name == "stored_fields";
      })) {
    ApplyStoredFields(SplitPaths(request.Query("stored_fields")), filter);
  }
  return filter;
}

// The document of a kEsRow. It is stored without its vectors.
std::string SourceSql(const SourceFilter& filter) {
  return filter.Whole() ? absl::StrCat(connector::kEsWholeSourceFunction, "(",
                                       SqlIdentifier(connector::kEsRow), ")")
                        : "\"_source\"";
}

// GET /{index}/_doc/{id}: a missing document is 404 with a GetResult body,
// not the error envelope (a missing index IS the envelope).
class GetDocHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    std::string index{request.Param("index")};
    const auto id = request.Param("id");
    if (const auto stored = request.Query("stored_fields");
        !stored.empty() &&
        co_await RefusesStoredFields(ctx, index, SplitPaths(stored), writer)) {
      co_return {};
    }
    const auto filter = ReadDocumentFilter(request);
    auto result =
      co_await RunOnIndex(ctx, index, writer, [&](std::string_view name) {
        return absl::StrCat("SELECT ", SourceSql(filter), " FROM \"es\".",
                            SqlIdentifier(name), " AS ",
                            SqlIdentifier(connector::kEsRow),
                            " WHERE \"_id\" = ", SqlLiteral(id));
      });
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
    sb.AppendRaw(R"(,"_version":1,"_seq_no":0,"_primary_term":1,"found":true)");
    if (filter.fetch) {
      const ColumnTexts source{*result, 0, CellText::kSqlText};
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
    SourceFilter filter;
    ReadSourceFilter(request.query, filter);
    if (!filter.fetch) {
      WriteError(writer, HttpStatus::BadRequest,
                 "action_request_validation_exception",
                 "Validation Failed: 1: fetching source can not be disabled;");
      co_return {};
    }
    std::string index{request.Param("index")};
    const auto id = request.Param("id");
    auto result =
      co_await RunOnIndex(ctx, index, writer, [&](std::string_view name) {
        return absl::StrCat("SELECT ", SourceSql(filter), " FROM \"es\".",
                            SqlIdentifier(name), " AS ",
                            SqlIdentifier(connector::kEsRow),
                            " WHERE \"_id\" = ", SqlLiteral(id));
      });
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

// --- scroll: a stateless keyset cursor -------------------------------------
// The scroll id is base64url of {index, raw query JSON, last "_id", size,
// exact total, flags}. Pages re-translate the embedded DSL (the id never
// carries SQL) and continue WHERE "_id" > cursor ORDER BY "_id". Unlike a
// real ES scroll context there is no frozen snapshot: rows written behind
// the cursor are skipped, ahead of it become visible.
struct ScrollState {
  std::string index;
  std::string query;
  std::string filters;
  std::string last_id;
  int64_t size = 0;
  int64_t total = 0;
  // The hits returned so far, for a scroll that sorts by _doc.
  std::optional<int64_t> position;
  SourceFilter source;
  bool done = false;
};

std::string EncodeScrollId(const ScrollState& state) {
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"i":)");
  sb.AppendQuoted(std::string_view{state.index});
  sb.AppendRaw(R"(,"q":)");
  sb.AppendQuoted(std::string_view{state.query});
  if (!state.filters.empty()) {
    sb.AppendRaw(R"(,"f":)");
    sb.AppendQuoted(std::string_view{state.filters});
  }
  sb.AppendRaw(R"(,"a":)");
  sb.AppendQuoted(std::string_view{state.last_id});
  sb.AppendRaw(R"(,"s":)");
  sb.Append(state.size);
  sb.AppendRaw(R"(,"t":)");
  sb.Append(state.total);
  if (state.position) {
    sb.AppendRaw(R"(,"n":)");
    sb.Append(*state.position);
  }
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
      } else if (key == "f") {
        std::string_view v;
        ok = value.get_string().get(v) == simdjson::SUCCESS;
        state.filters = v;
      } else if (key == "a") {
        std::string_view v;
        ok = value.get_string().get(v) == simdjson::SUCCESS;
        state.last_id = v;
      } else if (key == "s") {
        ok = value.get_int64().get(state.size) == simdjson::SUCCESS;
      } else if (key == "t") {
        ok = value.get_int64().get(state.total) == simdjson::SUCCESS;
      } else if (key == "n") {
        ok =
          value.get_int64().get(state.position.emplace()) == simdjson::SUCCESS;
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

// With the comma after it, since there may be no total.
void AppendTotal(sdb::utils::JsonBuilder& sb, const HttpRequest& request,
                 int64_t total, int64_t up_to) {
  const auto shown = std::min(total, up_to);
  if (QueryFlag(request, "rest_total_hits_as_int", false)) {
    sb.AppendRaw(R"("total":)");
    sb.Append(shown);
    sb.Comma();
  } else if (up_to >= 0) {
    sb.AppendRaw(R"("total":{"value":)");
    sb.Append(shown);
    sb.AppendRaw(total > up_to ? R"(,"relation":"gte"},)"
                               : R"(,"relation":"eq"},)");
  }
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
  const auto first = state.position;
  if (first) {
    *state.position += static_cast<int64_t>(rows);
  }
  SourceWriter source_writer{state.source};
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw("{\"_scroll_id\":");
  sb.AppendQuoted(std::string_view{EncodeScrollId(state)});
  sb.AppendRaw(",\"took\":");
  sb.Append(took);
  sb.AppendRaw(R"(,"timed_out":false,"_shards":{"total":1,"successful":1,)"
               R"("skipped":0,"failed":0},"hits":{)");
  AppendTotal(sb, request, state.total, kAllHits);
  sb.AppendRaw(R"("max_score":null,"hits":[)");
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
    if (first) {
      sb.AppendRaw(R"(,"sort":[)");
      sb.Append(*first + static_cast<int64_t>(row));
      sb.AppendRaw("]");
    }
    sb.AppendRaw("}");
  }
  sb.AppendRaw("]}}");
  WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
}

// The keyset page statement shared by the initial scroll search and
// continuations.
std::string ScrollPageSql(const SearchTarget& target,
                          const ScrollState& state) {
  const auto& where = target.spec.where;
  std::string sql = "SELECT \"_id\"";
  if (state.source.fetch) {
    absl::StrAppend(&sql, ", ", SourceSql(state.source));
  }
  absl::StrAppend(&sql, " FROM ", SearchRelation(target), " AS ",
                  SqlIdentifier(connector::kEsRow), " WHERE ",
                  where.empty() ? "TRUE" : where);
  if (!state.last_id.empty()) {
    absl::StrAppend(&sql, " AND \"_id\" > ", SqlLiteral(state.last_id));
  }
  absl::StrAppend(&sql, " ORDER BY \"_id\" LIMIT ", state.size);
  return sql;
}

void AppendDate(sdb::utils::JsonBuilder& sb,
                const connector::EsDateFormat& format, int64_t ms,
                bool nanos = false) {
  if (nanos) {
    sb.AppendQuoted(std::string_view{format.WriteNanos(ms)});
    return;
  }
  const auto date = connector::EsDateFromEpochMs(ms);
  SDB_ENSURE(date, "a stored date is in range");
  sb.AppendQuoted(std::string_view{format.Write(date->first)});
}

int64_t ToMillis(double value) {
  constexpr double kMost = 9.2e18;
  return static_cast<int64_t>(std::clamp(value, -kMost, kMost));
}

// A sum of dates can be later than any date that is stored.
bool RefusesSum(const Aggregation& agg, double sum,
                HttpResponseWriter& writer) {
  if (agg.format.empty() || connector::EsDateFromEpochMs(ToMillis(sum))) {
    return false;
  }
  WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
             absl::StrCat("the aggregation [", agg.name,
                          "] sums dates to one that the format [", agg.format,
                          "] is not supported for"));
  return true;
}

void AppendMetricDate(sdb::utils::JsonBuilder& sb, const Aggregation& agg,
                      double value) {
  const auto ms = ToMillis(value);
  if (connector::EsDateFromEpochMs(ms)) {
    AppendDate(sb, connector::EsDateFormat{agg.format}, ms);
    return;
  }
  const auto time = absl::FromUnixMillis(ms);
  const auto parts = absl::ToCivilSecond(time, absl::UTCTimeZone());
  sb.AppendRaw(absl::StrFormat(
    "\"%s%04d-%02d-%02dT%02d:%02d:%02d.%03dZ\"", ms < 0 ? "-" : "+",
    std::abs(parts.year()), parts.month(), parts.day(), parts.hour(),
    parts.minute(), parts.second(),
    absl::ToInt64Milliseconds(time -
                              absl::FromCivil(parts, absl::UTCTimeZone()))));
}

// The field as the number Elasticsearch computes with.
std::string NumberOf(std::string_view field, std::string_view type) {
  return type == "date"      ? absl::StrCat("epoch_ms(", field, ")")
         : type == "boolean" ? absl::StrCat("(", field, ")::INTEGER")
                             : std::string{field};
}

// min and max find the value first, which the statistics may answer.
std::string MetricSql(Aggregation::Kind kind, const AggregationSource& source) {
  switch (kind) {
    case Aggregation::Kind::kMin:
    case Aggregation::Kind::kMax:
      return absl::StrCat(
        NumberOf(absl::StrCat(kind == Aggregation::Kind::kMin ? "min(" : "max(",
                              source.column, ")"),
                 source.type),
        "::DOUBLE");
    case Aggregation::Kind::kAvg:
      return absl::StrCat("avg(", NumberOf(source.column, source.type),
                          ")::DOUBLE");
    case Aggregation::Kind::kSum:
      return absl::StrCat("coalesce(sum(", NumberOf(source.column, source.type),
                          ")::DOUBLE, 0)");
    case Aggregation::Kind::kValueCount:
      return absl::StrCat("count(", source.column, ")");
    default:
      return absl::StrCat("approx_count_distinct(", source.column, ")");
  }
}

// Appends `"name":{...}` to the aggregations fragment; each aggregation is
// one GROUP-BY/aggregate statement over the query's relation and WHERE.
// false = the error response is already written.
yaclib::Task<bool> RunAggregation(IndexReader& reader, const Aggregation& agg,
                                  const AggregationSource& source,
                                  std::string_view index,
                                  sdb::utils::JsonBuilder& sb,
                                  HttpResponseWriter& writer) {
  const auto& [relation, where, field, type] = source;
  const bool labeled =
    type == "date" || type == "boolean" || type == "unsigned_long";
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
        "SELECT epoch_ms(b) AS k, c FROM (SELECT date_trunc('", agg.interval,
        "', ", field, ") AS b, count(*) AS c FROM ", relation, " WHERE (",
        filter, ") AND ", field, " IS NOT NULL GROUP BY 1) ORDER BY 1");
      break;
    case Aggregation::Kind::kStats:
      sql = absl::StrCat("SELECT ",
                         MetricSql(Aggregation::Kind::kValueCount, source),
                         ", ", MetricSql(Aggregation::Kind::kMin, source), ", ",
                         MetricSql(Aggregation::Kind::kMax, source), ", ",
                         MetricSql(Aggregation::Kind::kAvg, source), ", ",
                         MetricSql(Aggregation::Kind::kSum, source), " FROM ",
                         relation, " WHERE ", filter);
      break;
    case Aggregation::Kind::kMissing:
    case Aggregation::Kind::kFilter:
      sql = absl::StrCat("SELECT count(*) FROM ", relation, " WHERE ", filter);
      break;
    case Aggregation::Kind::kFilters: {
      std::string counts;
      std::string any;
      for (size_t i = 0; i < agg.filters.size(); ++i) {
        const auto* const separator = i == 0 ? "" : ", ";
        absl::StrAppend(&counts, separator, "count(*) FILTER (\"_f", i, "\")");
        absl::StrAppend(&any, i == 0 ? "" : " OR ", "\"_f", i, "\"");
      }
      if (agg.other) {
        absl::StrAppend(&counts, ", count(*) FILTER (NOT (", any, "))");
      }
      sql = absl::StrCat("SELECT ", counts, " FROM ", relation);
      break;
    }
    default:
      sql = absl::StrCat("SELECT ", MetricSql(agg.kind, source), " FROM ",
                         relation, " WHERE ", filter);
      break;
  }

  auto result = co_await reader.Run(sql, index);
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
      std::optional<connector::EsDateFormat> format;
      if (type == "date") {
        format.emplace(agg.format);
      }
      sdb::utils::JsonBuilder bucket_sb;
      for (duckdb::idx_t row = 0; row < rows; ++row) {
        if (row > 0) {
          bucket_sb.AppendRaw(",");
        }
        bucket_sb.AppendRaw(R"({"key":)");
        if (type == "boolean") {
          bucket_sb.AppendRaw(keys[row] == "true"
                                ? R"(1,"key_as_string":"true")"
                                : R"(0,"key_as_string":"false")");
        } else {
          bucket_sb.AppendRaw(keys[row]);
        }
        if (int64_t ms = 0; format && absl::SimpleAtoi(keys[row], &ms)) {
          bucket_sb.AppendRaw(R"(,"key_as_string":)");
          AppendDate(bucket_sb, *format, ms);
        }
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
      const auto counts = ColumnValues<int64_t>(*result, 1);
      const connector::EsDateFormat format{agg.format};
      sb.AppendRaw(R"({"buckets":[)");
      for (size_t row = 0; row < keys.size(); ++row) {
        if (row > 0) {
          sb.AppendRaw(",");
        }
        sb.AppendRaw(R"({"key_as_string":)");
        AppendDate(sb, format, keys[row]);
        sb.AppendRaw(R"(,"key":)");
        sb.Append(keys[row]);
        sb.AppendRaw(R"(,"doc_count":)");
        sb.Append(counts[row]);
        sb.AppendRaw("}");
      }
      sb.AppendRaw("]}");
      co_return true;
    }
    case Aggregation::Kind::kStats: {
      static constexpr std::string_view kNames[] = {"count", "min", "max",
                                                    "avg", "sum"};
      const bool empty = ColumnValues<int64_t>(*result, 0).front() == 0;
      if (type == "date" &&
          RefusesSum(agg, ColumnValues<double>(*result, 4).front(), writer)) {
        co_return false;
      }
      sb.StartObject();
      for (size_t i = 0; i < std::size(kNames); ++i) {
        if (i > 0) {
          sb.Comma();
        }
        sb.AppendQuoted(kNames[i]);
        sb.Colon();
        const ColumnTexts value{*result, i, CellText::kEsJson};
        sb.AppendRaw(value[0]);
      }
      for (size_t i = 1; labeled && !empty && i < std::size(kNames); ++i) {
        sb.Comma();
        sb.AppendQuoted(absl::StrCat(kNames[i], "_as_string"));
        sb.Colon();
        const auto value = ColumnValues<double>(*result, i).front();
        if (type == "date") {
          AppendMetricDate(sb, agg, value);
        } else if (type == "unsigned_long") {
          sb.Append(value);
        } else {
          sb.AppendRaw(value == 0 ? "false" : "true");
        }
      }
      sb.EndObject();
      co_return true;
    }
    case Aggregation::Kind::kMissing:
    case Aggregation::Kind::kFilter:
      sb.AppendRaw(R"({"doc_count":)");
      sb.Append(ColumnValues<int64_t>(*result, 0).front());
      sb.EndObject();
      co_return true;
    case Aggregation::Kind::kFilters: {
      using enum Aggregation::Buckets;
      sb.AppendRaw(agg.buckets == kKeyed ? R"({"buckets":{)"
                                         : R"({"buckets":[)");
      for (size_t i = 0; i < result->ColumnCount(); ++i) {
        if (i > 0) {
          sb.Comma();
        }
        const auto& key =
          i < agg.filters.size() ? agg.filters[i].key : *agg.other;
        if (agg.buckets == kKeyed) {
          sb.AppendQuoted(key);
          sb.AppendRaw(R"(:{"doc_count":)");
        } else if (agg.buckets == kListed) {
          sb.AppendRaw(R"({"key":)");
          sb.AppendQuoted(key);
          sb.AppendRaw(R"(,"doc_count":)");
        } else {
          sb.AppendRaw(R"({"doc_count":)");
        }
        sb.Append(ColumnValues<int64_t>(*result, i).front());
        sb.EndObject();
      }
      sb.AppendRaw(agg.buckets == kKeyed ? "}}" : "]}");
      co_return true;
    }
    default: {
      const ColumnTexts value{*result, 0, CellText::kEsJson};
      sb.AppendRaw(R"({"value":)");
      sb.AppendRaw(value[0]);
      const bool counts = agg.kind == Aggregation::Kind::kValueCount ||
                          agg.kind == Aggregation::Kind::kCardinality;
      if (!counts && !value.IsNull(0) && labeled) {
        const auto number = ColumnValues<double>(*result, 0).front();
        if (type == "date" && RefusesSum(agg, number, writer)) {
          co_return false;
        }
        sb.AppendRaw(R"(,"value_as_string":)");
        if (type == "date") {
          AppendMetricDate(sb, agg, number);
        } else if (type == "unsigned_long") {
          sb.AppendQuoted(connector::EsDoubleText(number));
        } else {
          sb.AppendRaw(number == 0 ? R"("false")" : R"("true")");
        }
      }
      sb.AppendRaw("}");
      co_return true;
    }
  }
}

bool ReadFieldTypes(std::string_view mappings, FieldTypes& fields,
                    http::HttpResponseWriter& writer) {
  if (ParseFieldTypes(mappings, fields)) {
    return true;
  }
  WriteError(writer, HttpStatus::InternalError, "exception",
             "malformed index mapping");
  return false;
}

// Type-aware query translation needs the index's field types; one catalog
// read per request (it doubles as the existence check -> 404).
// false = the error response is already written.
yaclib::Task<bool> FetchFieldTypes(RequestContext& ctx, SearchTarget& target,
                                   http::HttpResponseWriter& writer) {
  connector::EsReadIndex read;
  auto result = co_await RunOnIndex(
    ctx, target.index, writer,
    [](std::string_view name) {
      return absl::StrCat("CALL sdb_es_field_types(", SqlLiteral(name), ")");
    },
    &read);
  if (!result) {
    co_return false;
  }
  if (read.oid != 0) {
    target.filters = std::move(read.filters);
    target.oid = read.oid;
  }
  const ColumnTexts mapping{*result, 0, CellText::kSqlText};
  co_return ReadFieldTypes(mapping[0], target.fields, writer);
}

void AppendShards(sdb::utils::JsonBuilder& sb, size_t count) {
  sb.AppendRaw(R"(,"_shards":{"total":)");
  sb.Append(count);
  sb.AppendRaw(R"(,"successful":)");
  sb.Append(count);
  sb.AppendRaw(R"(,"skipped":0,"failed":0})");
}

// The page's documents of one index, by _id.
struct FetchedSources {
  std::optional<ColumnTexts> ids;
  std::optional<ColumnTexts> texts;
  std::vector<ColumnTexts> values;  // of the hit fields
  irs::containers::FlatHashMap<std::string_view, size_t> by_id;

  void Read(duckdb::QueryResult& result,
            std::span<const HitField> fields = {}) {
    ids.emplace(result, 0, CellText::kSqlText);
    texts.emplace(result, 1, CellText::kSqlText);
    by_id.reserve(ids->size());
    for (size_t row = 0; row < ids->size(); ++row) {
      by_id.emplace((*ids)[row], row);
    }
    values.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto type = result.GetTypes()[2 + i].id();
      values.emplace_back(
        result, 2 + i, CellText::kEsJson,
        type == duckdb::LogicalTypeId::FLOAT &&
            (!fields[i].doc_value || fields[i].type == "half_float")
          ? type
          : duckdb::LogicalTypeId::INVALID);
    }
  }

  const size_t* Find(std::string_view id) const {
    const auto it = by_id.find(id);
    return it == by_id.end() ? nullptr : &it->second;
  }
};

std::string SourcesSql(std::string_view index, std::string_view ids,
                       const SourceFilter& filter,
                       std::span<const HitField> fields = {}) {
  const bool source =
    filter.fetch || absl::c_any_of(fields, [](const HitField& field) {
      return !field.ignoring.empty();
    });
  std::string columns{source ? SourceSql(filter) : "NULL::VARCHAR"};
  for (const auto& field : fields) {
    absl::StrAppend(&columns, ", ", field.sql);
  }
  return absl::StrCat(
    "SELECT \"_id\", ", columns, " FROM \"es\".", SqlIdentifier(index), " AS ",
    SqlIdentifier(connector::kEsRow), " WHERE \"_id\" IN (", ids, ")");
}

// The JSON of a value of the document, empty for none.
std::string ValueInSource(std::string_view source, std::string_view name) {
  utils::JsonParser json;
  simdjson::ondemand::value value;
  std::string_view raw;
  if (json.Parse(source) != simdjson::SUCCESS ||
      json.Document().find_field_unordered(name).get(value) !=
        simdjson::SUCCESS ||
      value.is_null() || value.raw_json().get(raw) != simdjson::SUCCESS) {
    return {};
  }
  return std::string{absl::StripTrailingAsciiWhitespace(raw)};
}

void AppendHitFields(const FetchedSources& found, size_t row,
                     std::span<const HitField> fields,
                     sdb::utils::JsonBuilder& sb) {
  std::string_view group;
  const auto start = [&](std::string_view key, std::string_view name) {
    if (group != key) {
      if (!group.empty()) {
        sb.EndObject();
      }
      group = key;
      sb.Comma();
      sb.AppendQuoted(key);
      sb.AppendRaw(":{");
    } else {
      sb.Comma();
    }
    sb.AppendQuoted(name);
    sb.AppendRaw(":[");
  };
  for (size_t i = 0; i < fields.size(); ++i) {
    if (found.values[i].IsNull(row)) {
      continue;
    }
    start("fields", fields[i].name);
    const auto value = found.values[i][row];
    if (!fields[i].format) {
      sb.AppendRaw(value);
    } else {
      int64_t number = 0;
      SDB_ENSURE(absl::SimpleAtoi(value, &number), "a date is a number");
      AppendDate(sb, *fields[i].format, number, fields[i].type == "date_nanos");
    }
    sb.EndArray();
  }
  for (size_t i = 0; i < fields.size(); ++i) {
    if (fields[i].ignoring.empty() || !found.values[i].IsNull(row) ||
        found.texts->IsNull(row)) {
      continue;
    }
    if (const auto value =
          ValueInSource((*found.texts)[row], fields[i].ignoring);
        !value.empty()) {
      start("ignored_field_values", fields[i].name);
      sb.AppendRaw(value);
      sb.EndArray();
    }
  }
  if (!group.empty()) {
    sb.EndObject();
  }
}

// What a request, or an item of _msearch, reads and by which body.
struct IndicesRead {
  std::string_view index;
  std::string_view body;
  connector::EsIndicesOptions options;
};

// Parses a request, which fills the target's spec, and again with the rows of
// the statements the first pass asked for.
template<typename Parse>
yaclib::Task<bool> Translate(IndexReader& reader, SearchTarget& target,
                             http::HttpResponseWriter& writer, Parse parse) {
  auto& spec = target.spec;
  spec.index = target.index;
  const auto initial = spec;
  while (parse(target) && ApplyFilters(target, writer)) {
    if (spec.lookups.wanted.empty()) {
      if (spec.nearest) {
        SearchNearest(target);
      }
      co_return true;
    }
    auto lookups = std::move(spec.lookups);
    for (const auto& sql : lookups.wanted) {
      auto result = co_await reader.Run(sql, target.index);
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

// Translates the body for each index the request names, by that index's types.
// False = the error is written.
template<typename Parse>
yaclib::Task<bool> FetchTargets(RequestContext& ctx, const IndicesRead& read,
                                IndexReader& reader,
                                std::vector<SearchTarget>& targets,
                                http::HttpResponseWriter& writer, Parse parse) {
  std::vector<FoundIndex> indices;
  try {
    auto& context = *ctx.Connection().context;
    context.RunFunctionInTransaction([&] {
      duckdb::CatalogEntryRetriever retriever{context, duckdb::Role(context)};
      for (auto& [table, filters] :
           connector::ResolveEsIndices(retriever, read.index, read.options)) {
        indices.emplace_back(table.name.GetIdentifierName(),
                             connector::EsMappings(context, table, true),
                             std::move(filters));
      }
    });
  } catch (const std::exception& ex) {
    WriteSqlError(writer, duckdb::ErrorData{ex});
    co_return false;
  }
  targets.reserve(indices.size());
  for (auto& [index, mappings, filters] : indices) {
    auto& target = targets.emplace_back(std::move(index));
    target.filters = std::move(filters);
    if (!ReadFieldTypes(mappings, target.fields, writer) ||
        !co_await Translate(reader, target, writer, parse)) {
      co_return false;
    }
  }
  co_return true;
}

// Initial scroll page: exact total once (it rides in the scroll id), then
// the first keyset page.
yaclib::Task<> RunScrollSearch(RequestContext& ctx, const HttpRequest& request,
                               http::HttpResponseWriter& writer,
                               SearchTarget& target, IndexReader& reader,
                               std::chrono::steady_clock::time_point start) {
  const std::string_view index = target.index;
  auto& spec = target.spec;
  if (!spec.after.empty()) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               "Validation Failed: 1: [search_after] cannot be used in a "
               "scroll context;");
    co_return {};
  }
  if (spec.nearest) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "[knn] in a scroll context is not supported yet");
    co_return {};
  }
  const bool by_doc = spec.sort_fields.size() == 1 &&
                      spec.sort_fields.front().name == "_doc" &&
                      !spec.sort_fields.front().descending;
  if ((!spec.sort_fields.empty() && !by_doc) || !spec.aggs.empty() ||
      spec.from != 0 || spec.explain || spec.has_min_score ||
      !spec.hit_fields.empty() || !spec.shows_id) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "scroll supports only plain _doc-ordered requests yet");
    co_return {};
  }

  auto count_result =
    co_await reader.Run(CountSql(std::vector<SearchTarget>{target}), index);
  if (!count_result) {
    co_return {};
  }

  ScrollState state{
    .index = std::string{index},
    .query = std::move(spec.query_raw),
    .filters = std::move(target.filters),
    .size = spec.size,
    .total = ColumnValues<int64_t>(*count_result, 0).front(),
    .position = by_doc ? std::optional<int64_t>{0} : std::nullopt,
    .source = std::move(spec.source),
  };
  auto result = co_await reader.Run(ScrollPageSql(target, state), index);
  if (!result) {
    co_return {};
  }
  WriteScrollPage(request, writer, state, result.get(), TookMs(start));
  co_return {};
}

yaclib::Task<> Search(RequestContext& ctx, const HttpRequest& request,
                      const IndicesRead& read, std::span<const HttpParam> url,
                      IndexReader& reader, http::HttpResponseWriter& writer) {
  const auto start = std::chrono::steady_clock::now();
  const bool plain_total = QueryFlag(request, "rest_total_hits_as_int", false);

  std::vector<SearchTarget> targets;
  if (!co_await FetchTargets(
        ctx, read, reader, targets, writer, [&](SearchTarget& target) {
          return ParseSearchBody(read.body, url, target.fields, plain_total,
                                 target.spec, writer);
        })) {
    co_return {};
  }
  if (targets.empty()) {
    SearchRequest spec;
    if (const auto error = ReadSearchBody(read.body, url, plain_total, spec)) {
      WriteError(writer, error->status, error->type, error->reason);
      co_return {};
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"took":0,"timed_out":false)");
    AppendShards(sb, 0);
    sb.AppendRaw(R"(,"hits":{)");
    AppendTotal(sb, request, 0, spec.total_up_to.value_or(kDefaultTotalHits));
    sb.AppendRaw(R"("max_score":0.0,"hits":[]}})");
    WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
    co_return {};
  }
  if (RefusesTogether(targets, writer)) {
    co_return {};
  }
  auto& spec = targets.front().spec;
  const std::string_view index = targets.size() == 1
                                   ? std::string_view{targets.front().index}
                                   : std::string_view{};

  if (!FindParam(url, "scroll").empty()) {
    if (targets.size() > 1) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "scroll over several indices is not supported yet");
      co_return {};
    }
    co_await RunScrollSearch(ctx, request, writer, targets.front(), reader,
                             start);
    co_return {};
  }

  const auto ranked = RowsToRank(targets);
  std::unique_ptr<duckdb::QueryResult> result;
  std::vector<ColumnTexts> id_columns;
  std::vector<std::string_view> ids;
  const auto add_ids = [&](duckdb::QueryResult& rows) {
    const auto& column = id_columns.emplace_back(rows, 0, CellText::kSqlText);
    for (size_t row = 0; row < column.size(); ++row) {
      ids.push_back(column[row]);
    }
  };
  std::vector<float> scores;
  const bool by_group = ReadsByGroup(targets);
  if (by_group) {
    id_columns.reserve(spec.score_groups.size());
    for (const auto& group : spec.score_groups) {
      const auto left = ranked.limit - static_cast<int64_t>(ids.size());
      if (left == 0) {
        break;
      }
      const auto rows =
        co_await reader.Run(GroupSql(targets.front(), group, left), index);
      if (!rows) {
        co_return {};
      }
      add_ids(*rows);
      scores.resize(ids.size(), static_cast<float>(group.score));
    }
  } else {
    result = co_await reader.Run(RankSql(targets, ranked), index);
    if (!result) {
      co_return {};
    }
    add_ids(*result);
  }
  const auto returned = static_cast<int64_t>(ids.size());
  const auto ordinals =
    targets.size() == 1
      ? std::vector<int64_t>{}
      : ColumnValues<int64_t>(*result, result->ColumnCount() - 1);
  const auto target_of = [&](size_t row) -> size_t {
    return ordinals.empty() ? 0 : ordinals[row];
  };

  // Fetch _source for just this page, by PK -- point lookups, not a scan.
  std::vector<FetchedSources> sources(targets.size());
  if (spec.source.fetch || absl::c_any_of(targets, [](const auto& target) {
        return !target.spec.hit_fields.empty();
      })) {
    std::vector<std::string> in(targets.size());
    for (auto row = ranked.skipped; row < returned; ++row) {
      auto& list = in[target_of(row)];
      absl::StrAppend(&list, list.empty() ? "" : ",", SqlLiteral(ids[row]));
    }
    for (size_t i = 0; i < targets.size(); ++i) {
      if (in[i].empty()) {
        continue;
      }
      const auto& name = targets[i].index;
      const auto& fields = targets[i].spec.hit_fields;
      const auto found =
        co_await reader.Run(SourcesSql(name, in[i], spec.source, fields), name);
      if (!found) {
        co_return {};
      }
      sources[i].Read(*found, fields);
    }
  }

  // The page bounds the total exactly unless it is full (or skipped past
  // the end); only then pay for the count, if it could still change the answer.
  const auto up_to = spec.total_up_to.value_or(kDefaultTotalHits);
  int64_t total = returned == 0 ? 0 : ranked.offset + returned;
  const bool past_end = returned == 0 && ranked.offset > 0 && spec.size > 0;
  if ((!spec.after.empty() || returned == ranked.limit || past_end) &&
      (past_end || total <= up_to)) {
    if (targets.size() == 1 && spec.total) {
      total = *spec.total;
    } else {
      auto count_result = co_await reader.Run(CountSql(targets), index);
      if (!count_result) {
        co_return {};
      }
      total = ColumnValues<int64_t>(*count_result, 0).front();
    }
  }

  // Field sorts render null scores like ES.
  const bool scored = spec.sort_fields.empty();
  const auto score_sort = absl::c_find_if(
    spec.sort_fields, [](const SortField& field) { return field.is_score; });
  const bool explains = Explains(targets);
  const duckdb::idx_t sort_base = 1;
  const duckdb::idx_t score_column = sort_base + spec.sort_fields.size();
  const duckdb::idx_t explanation_column = score_column + 1;
  if (!by_group && (explains || RanksByScore(targets))) {
    scores = ColumnValues<float>(*result, score_column);
  }
  scores.resize(returned);
  std::vector<float> constants(returned);
  std::optional<ColumnTexts> explanations;
  if (explains) {
    explanations.emplace(*result, explanation_column, CellText::kSqlText);
    constants = ColumnValues<float>(*result, explanation_column + 1);
  }
  for (int64_t row = 0; row < returned; ++row) {
    const auto score = targets[target_of(row)].spec.score;
    scores[row] = static_cast<float>(scores[row] + score);
    constants[row] = static_cast<float>(constants[row] + score);
  }
  std::vector<ColumnTexts> sorts;
  sorts.reserve(spec.sort_fields.size());
  for (size_t i = 0; i < spec.sort_fields.size(); ++i) {
    // Elasticsearch writes a float as itself here and as a double elsewhere.
    const auto type = result->GetTypes()[sort_base + i].id();
    sorts.emplace_back(*result, sort_base + i, CellText::kEsJson,
                       type == duckdb::LogicalTypeId::FLOAT
                         ? type
                         : duckdb::LogicalTypeId::INVALID);
  }
  SourceWriter source_writer{spec.source};
  sdb::utils::JsonBuilder sb;
  sb.AppendRaw("{\"took\":");
  sb.Append(TookMs(start));
  sb.AppendRaw(R"(,"timed_out":false)");
  if (spec.size == 0 && up_to == kAllHits && spec.aggs.empty()) {
    sb.AppendRaw(R"(,"terminated_early":false)");
  }
  AppendShards(sb, targets.size());
  sb.AppendRaw(R"(,"hits":{)");
  AppendTotal(sb, request, total, up_to);
  sb.AppendRaw("\"max_score\":");
  if (!scored || spec.size == 0 || total == 0) {
    sb.AppendRaw("null");
  } else {
    AppendScore(sb, returned > 0 ? scores[0]
                                 : static_cast<float>(
                                     Matching(targets).front()->spec.score));
  }
  sb.AppendRaw(",\"hits\":[");
  for (auto row = ranked.skipped; row < returned; ++row) {
    if (row > ranked.skipped) {
      sb.AppendRaw(",");
    }
    sb.AppendRaw(R"({"_index":)");
    sb.AppendQuoted(targets[target_of(row)].index);
    if (spec.shows_id) {
      sb.AppendRaw(R"(,"_id":)");
      sb.AppendQuoted(ids[row]);
    }
    sb.AppendRaw(",\"_score\":");
    if (score_sort != spec.sort_fields.end()) {
      sb.AppendRaw(sorts[score_sort - spec.sort_fields.begin()][row]);
    } else if (!scored) {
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
    const auto& found = sources[target_of(row)];
    const auto* const place = found.Find(ids[row]);
    if (spec.source.fetch) {
      sb.AppendRaw(",\"_source\":");
      // A doc deleted between rank and fetch leaves an empty object.
      source_writer.Append(place ? (*found.texts)[*place] : "{}", sb);
    }
    if (const auto& fields = targets[target_of(row)].spec.hit_fields;
        place && !fields.empty()) {
      AppendHitFields(found, *place, fields, sb);
    }
    if (!sorts.empty()) {
      sb.AppendRaw(",\"sort\":[");
      for (size_t i = 0; i < sorts.size(); ++i) {
        if (i > 0) {
          sb.AppendRaw(",");
        }
        if (spec.any_order) {
          sb.Append(ranked.offset + row);
        } else if (sorts[i].IsNull(row)) {
          sb.AppendRaw(spec.sort_fields[i].format
                         ? std::string_view{"null"}
                         : spec.sort_fields[i].missing);
        } else if (int64_t ms = 0; spec.sort_fields[i].format &&
                                   absl::SimpleAtoi(sorts[i][row], &ms)) {
          AppendDate(sb, *spec.sort_fields[i].format, ms,
                     spec.sort_fields[i].nanos);
        } else if (const auto value = sorts[i][row];
                   value.ends_with("Infinity")) {
          sb.AppendQuoted(value);
        } else {
          sb.AppendRaw(value);
        }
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
      if (!co_await RunAggregation(reader, spec.aggs[i],
                                   AggregationInput(targets, i), index, sb,
                                   writer)) {
        co_return {};
      }
    }
    sb.AppendRaw("}");
  }
  sb.AppendRaw("}");
  WriteJson(writer, HttpStatus::Ok, std::string_view{sb.View()});
  co_return {};
}

// The parameters in url change what the body asks for; the request's others,
// how the answer looks.
yaclib::Task<> RunSearch(RequestContext& ctx, const HttpRequest& request,
                         const IndicesRead& read,
                         std::span<const HttpParam> url,
                         http::HttpResponseWriter& writer) {
  IndexReader reader{ctx, read.index, writer};
  do {
    co_await Search(ctx, request, read, url, reader, writer);
  } while (reader.TakeRestart());
  co_return {};
}

// GET|POST [/{index}]/_search
class SearchHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto body = FlattenBody(request.body);
    IndicesRead read{request.Param("index"), body};
    if (ReadIndicesOptions(request, read.options, writer)) {
      co_await RunSearch(ctx, request, read, request.query, writer);
    }
    co_return {};
  }
};

// GET|POST /_msearch and /{index}/_msearch
class MsearchHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    connector::EsIndicesOptions options;
    if (!ReadIndicesOptions(request, options, writer)) {
      co_return {};
    }
    const auto start = std::chrono::steady_clock::now();
    const auto body = FlattenBody(request.body);
    std::vector<MsearchItem> items;
    if (!ParseMsearchBody(body, request.Param("index"), options, items,
                          writer)) {
      co_return {};
    }
    const bool plain_total =
      QueryFlag(request, "rest_total_hits_as_int", false);
    for (const auto& item : items) {
      SearchRequest unused;
      if (const auto error =
            ReadSearchBody(item.body, {}, plain_total, unused)) {
        WriteError(writer, error->status, error->type, error->reason);
        co_return {};
      }
    }
    sdb::utils::JsonBuilder responses;
    for (const auto& item : items) {
      CapturedResponse response;
      {
        writer.Capture(&response);
        const absl::Cleanup answer = [&] { writer.Capture(nullptr); };
        co_await RunSearch(ctx, request, {item.index, item.body, item.options},
                           {}, writer);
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
      WriteScrollPage(request, writer, state, nullptr, TookMs(start));
      co_return {};
    }
    SearchTarget target{.index = state.index, .filters = state.filters};
    IndexReader reader{ctx, state.index, writer};
    if (!co_await FetchFieldTypes(ctx, target, writer) ||
        !co_await Translate(reader, target, writer, [&](SearchTarget& read) {
          return TranslateStoredQuery(state.query, read.fields, read.spec,
                                      writer);
        })) {
      co_return {};
    }
    auto result =
      co_await RunSql(ctx, ScrollPageSql(target, state), writer, state.index);
    if (!result) {
      co_return {};
    }
    WriteScrollPage(request, writer, state, result.get(), TookMs(start));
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

// GET|POST [/{index}]/_count; shares the _search query translation.
class CountHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto body = FlattenBody(request.body);
    IndicesRead read{request.Param("index"), body};
    if (!ReadIndicesOptions(request, read.options, writer)) {
      co_return {};
    }
    IndexReader reader{ctx, read.index, writer};
    do {
      co_await Count(ctx, request, read, writer, reader);
    } while (reader.TakeRestart());
    co_return {};
  }

 private:
  yaclib::Task<> Count(RequestContext& ctx, const HttpRequest& request,
                       const IndicesRead& read,
                       http::HttpResponseWriter& writer, IndexReader& reader) {
    std::vector<SearchTarget> targets;
    if (!co_await FetchTargets(
          ctx, read, reader, targets, writer, [&](SearchTarget& target) {
            return ParseCountBody(read.body, request.query, target.fields,
                                  target.spec, writer);
          })) {
      co_return {};
    }
    int64_t count = 0;
    if (!targets.empty()) {
      auto result = co_await reader.Run(
        CountSql(targets), targets.size() == 1
                             ? std::string_view{targets.front().index}
                             : std::string_view{});
      if (!result) {
        co_return {};
      }
      count = ColumnValues<int64_t>(*result, 0).front();
    }
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"count":)");
    sb.Append(count);
    AppendShards(sb, targets.size());
    sb.EndObject();
    WriteJson(writer, HttpStatus::Ok, sb.View());
    co_return {};
  }
};

// POST /{index}/_delete_by_query: one DELETE per index, so it either removes
// every match in it or none, and a write it collides with makes it run again.
class DeleteByQueryHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    const auto body = FlattenBody(request.body);
    IndicesRead read{request.Param("index"), body};
    const auto start = std::chrono::steady_clock::now();
    const auto refuse = [&](std::string_view reason) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 reason);
    };
    if (!ReadIndicesOptions(request, read.options, writer)) {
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
    IndexReader reader{ctx, read.index, writer};
    std::vector<std::string> indices;
    int64_t deleted = 0;
    bool done = false;
    do {
      done = co_await Delete(ctx, request, read, max_docs, reader, writer,
                             indices, deleted);
    } while (reader.TakeRestart());
    if (!done) {
      co_return {};
    }
    if (refresh && !indices.empty()) {
      // An index that is gone by now needs none.
      const connector::EsIndicesOptions options{.ignore_unavailable = true};
      if (!co_await RunSql(ctx,
                           absl::StrCat("CALL es_refresh(",
                                        SqlLiteral(absl::StrJoin(indices, ",")),
                                        OptionArguments(options), ")"),
                           writer)) {
        co_return {};
      }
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

 private:
  // What a run deletes before it starts over still counts.
  yaclib::Task<bool> Delete(RequestContext& ctx, const HttpRequest& request,
                            const IndicesRead& read,
                            std::optional<int64_t> max_docs,
                            IndexReader& reader,
                            http::HttpResponseWriter& writer,
                            std::vector<std::string>& indices,
                            int64_t& deleted) {
    std::vector<SearchTarget> targets;
    std::optional<int64_t> body_max_docs;
    if (!co_await FetchTargets(
          ctx, read, reader, targets, writer, [&](SearchTarget& target) {
            return ParseDeleteBody(read.body, request.query, target.fields,
                                   target.spec, body_max_docs, writer);
          })) {
      co_return false;
    }
    const auto refuse = [&](std::string_view reason) {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 reason);
      return false;
    };
    if (max_docs && body_max_docs && *max_docs != *body_max_docs) {
      co_return refuse(absl::StrCat("[max_docs] set to two different values [",
                                    *max_docs, "] and [", *body_max_docs, "]"));
    }
    max_docs = max_docs ? max_docs : body_max_docs;
    if (max_docs && *max_docs <= 0) {
      co_return refuse(
        *max_docs == 0
          ? "[max_docs] should be >= [slices]"
          : absl::StrCat("[max_docs] parameter cannot be negative, found [",
                         *max_docs, "]"));
    }
    for (const auto& target : targets) {
      const auto& index = target.index;
      const auto& spec = target.spec;
      const auto where = spec.where.empty()
                           ? std::string{}
                           : absl::StrCat(" WHERE ", spec.where);
      auto sql = absl::StrCat("DELETE FROM \"es\".", SqlIdentifier(index));
      if (spec.uses_match || max_docs) {
        absl::StrAppend(&sql, " WHERE \"_id\" IN (SELECT \"_id\" FROM ",
                        SearchRelation(target), where);
        if (max_docs) {
          absl::StrAppend(&sql, " LIMIT ", *max_docs - deleted);
        }
        absl::StrAppend(&sql, ")");
      } else {
        absl::StrAppend(&sql, where);
      }
      const auto result = co_await reader.Run(
        sql, targets.size() == 1 ? std::string_view{index} : std::string_view{},
        true);
      if (!result) {
        co_return false;
      }
      deleted += ColumnValues<int64_t>(*result, 0).front();
      indices.push_back(index);
    }
    co_return true;
  }
};

class ExplainHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    const auto body = FlattenBody(request.body);
    IndexReader reader{ctx, request.Param("index"), writer};
    do {
      co_await Explain(ctx, request, body, reader, writer);
    } while (reader.TakeRestart());
    co_return {};
  }

 private:
  yaclib::Task<> Explain(RequestContext& ctx, const HttpRequest& request,
                         std::string_view body, IndexReader& reader,
                         http::HttpResponseWriter& writer) {
    const auto id = request.Param("id");
    SearchTarget target{.index = std::string{request.Param("index")}};
    const auto& index = target.index;
    const auto& spec = target.spec;
    if (!co_await FetchFieldTypes(ctx, target, writer)) {
      co_return {};
    }
    if (!co_await Translate(reader, target, writer, [&](SearchTarget& read) {
          return ParseExplainBody(body, request.query, read.fields, read.spec,
                                  writer);
        })) {
      co_return {};
    }
    const auto key = SqlLiteral(id);
    const auto sql = absl::StrCat(
      "SELECT m.* FROM \"es\".", SqlIdentifier(index),
      " AS d LEFT JOIN (SELECT ", ExplanationColumns(spec),
      From(target,
           {absl::StrCat("\"_id\" = ", key), spec.where, spec.optional}),
      ") AS m ON TRUE WHERE d.\"_id\" = ", key);
    auto result = co_await reader.Run(sql, index);
    if (!result ||
        (result->RowCount() == 0 && reader.RestartsIfReplaced(target.oid))) {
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
      AppendExplanation(sb, ColumnTexts{*result, 1, CellText::kSqlText}[0],
                        add(0), add(2));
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
    // Indices created at once can need the same new dictionary.
    IndexReader reader{ctx, index, writer};
    if (co_await reader.Run(sql, index)) {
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
    const auto index = request.Param("index");
    const auto sql =
      absl::StrCat("CALL es_drop_index(", SqlLiteral(index), ")");
    IndexReader reader{ctx, index, writer};
    if (co_await reader.Run(sql, index)) {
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
    std::vector<FoundIndex> indices;
    if (co_await FetchIndices(ctx, request, indices, writer)) {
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
    std::vector<FoundIndex> indices;
    if (!co_await FetchIndices(ctx, request, indices, writer)) {
      co_return {};
    }
    std::string body = "{";
    for (const auto& [index, mappings, filters] : indices) {
      absl::StrAppend(&body, body.size() > 1 ? "," : "", "\"", index,
                      R"(":{"mappings":)", mappings, "}");
    }
    body.push_back('}');
    WriteJson(writer, HttpStatus::Ok, body);
    co_return {};
  }
};

class PutMappingHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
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
    try {
      connector::PutEsMapping(*ctx.Connection().context, index, options,
                              QueryFlag(request, "write_index_only", false),
                              *body);
    } catch (const std::exception& ex) {
      WriteSqlError(writer, duckdb::ErrorData{ex}, index);
      co_return {};
    }
    WriteJson(writer, HttpStatus::Ok, R"({"acknowledged":true})");
    co_return {};
  }
};

// GET /_cat/indices -- the _cat text table by default, ?format=json for the
// structured variant (all values strings, matching ES).
struct CatColumn {
  std::string_view name;
  std::string_view value;
};

constexpr CatColumn kCatColumns[]{
  {"health", "green"},      {"status", "open"},    {"index", {}},
  {"uuid", "_na_"},         {"pri", "1"},          {"rep", "0"},
  {"docs.count", {}},       {"docs.deleted", "0"}, {"store.size", "0b"},
  {"pri.store.size", "0b"},
};

class CatIndicesHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    auto result = co_await RunSql(
      ctx, "SELECT index, docs_count FROM es_cat_indices()", writer);
    if (!result) {
      co_return {};
    }
    std::vector<CatColumn> columns;
    if (const auto wanted = request.Query("h"); wanted.empty()) {
      columns.assign(std::begin(kCatColumns), std::end(kCatColumns));
    } else {
      for (const std::string_view name : absl::StrSplit(wanted, ',')) {
        const auto it = absl::c_find_if(
          kCatColumns, [&](const CatColumn& c) { return c.name == name; });
        if (it == std::end(kCatColumns)) {
          WriteError(
            writer, HttpStatus::BadRequest, "illegal_argument_exception",
            absl::StrCat("[h] column [", name, "] is not supported yet"));
          co_return {};
        }
        columns.push_back(*it);
      }
    }
    const ColumnTexts indexes{*result, 0, CellText::kSqlText};
    const auto docs_counts = ColumnValues<int64_t>(*result, 1);
    const auto cell = [&](const CatColumn& column, size_t row) {
      return column.name == "index"        ? std::string{indexes[row]}
             : column.name == "docs.count" ? absl::StrCat(docs_counts[row])
                                           : std::string{column.value};
    };
    if (request.Query("format") == "json") {
      std::string body = "[";
      for (size_t row = 0; row < indexes.size(); ++row) {
        absl::StrAppend(
          &body, row > 0 ? ",{" : "{",
          absl::StrJoin(columns, ",",
                        [&](std::string* out, const CatColumn& column) {
                          absl::StrAppend(out, "\"", column.name, "\":\"",
                                          cell(column, row), "\"");
                        }),
          "}");
      }
      body.push_back(']');
      WriteJson(writer, HttpStatus::Ok, body);
      co_return {};
    }
    std::string body;
    if (QueryFlag(request, "v", false)) {
      absl::StrAppend(
        &body,
        absl::StrJoin(columns, " ",
                      [](std::string* out, const CatColumn& column) {
                        absl::StrAppend(out, column.name);
                      }),
        "\n");
    }
    for (size_t row = 0; row < indexes.size(); ++row) {
      absl::StrAppend(
        &body,
        absl::StrJoin(columns, " ",
                      [&](std::string* out, const CatColumn& column) {
                        absl::StrAppend(out, cell(column, row));
                      }),
        "\n");
    }
    WriteText(writer, HttpStatus::Ok, body);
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
      std::string index;  // what the name stands for
      std::string ids;
      std::vector<std::string> stored_fields;
      FetchedSources sources;
      std::optional<EsError> error;
    };
    const auto filter = ReadDocumentFilter(request);
    // By the index and whether the documents show their vectors.
    using Group = std::pair<std::string_view, bool>;
    const auto group_of = [&](const MgetDoc& doc) {
      return Group{doc.index, (doc.source ? *doc.source : filter).Whole()};
    };
    irs::containers::NodeHashMap<Group, IndexDocs> indexes;
    for (const auto& doc : docs) {
      auto& found = indexes[group_of(doc)];
      found.index = doc.index;
      auto& ids = found.ids;
      absl::StrAppend(&ids, ids.empty() ? "" : ",", SqlLiteral(doc.id));
      if (doc.stored_fields) {
        found.stored_fields.append_range(*doc.stored_fields);
      } else if (const auto url = request.Query("stored_fields");
                 !url.empty()) {
        found.stored_fields.append_range(SplitPaths(url));
      }
    }
    for (auto& [group, found] : indexes) {
      if (!found.stored_fields.empty() &&
          co_await RefusesStoredFields(
            ctx, found.index, std::move(found.stored_fields), writer)) {
        co_return {};
      }
      const auto result =
        co_await QueryIndex(ctx, found.index, [&](std::string_view name) {
          return SourcesSql(name, found.ids, {.vectors = group.second});
        });
      if (result->HasError()) {
        found.error = DescribeError(result->GetErrorObject(), found.index);
      } else {
        found.sources.Read(*result);
      }
    }
    SourceWriter source_writer{filter};
    sdb::utils::JsonBuilder sb;
    sb.AppendRaw(R"({"docs":[)");
    for (const auto& doc : docs) {
      if (&doc != docs.data()) {
        sb.Comma();
      }
      const auto& [index, ids, _, sources, error] =
        indexes.find(group_of(doc))->second;
      sb.AppendRaw(R"({"_index":)");
      sb.AppendQuoted(std::string_view{error ? doc.index : index});
      sb.AppendRaw(R"(,"_id":)");
      sb.AppendQuoted(std::string_view{doc.id});
      if (error) {
        sb.AppendRaw(R"(,"error":)");
        AppendError(sb, error->type, error->reason);
      } else if (const auto* const row = sources.Find(doc.id); !row) {
        sb.AppendRaw(R"(,"found":false)");
      } else {
        sb.AppendRaw(
          R"(,"_version":1,"_seq_no":0,"_primary_term":1,"found":true)");
        const bool fetches =
          doc.source     ? doc.source->fetch
          : filter.given ? filter.fetch
          : doc.stored_fields
            ? absl::c_linear_search(*doc.stored_fields, "_source")
            : filter.fetch;
        if (fetches) {
          sb.AppendRaw(R"(,"_source":)");
          const auto source = (*sources.texts)[*row];
          if (doc.source) {
            SourceWriter{*doc.source}.Append(source, sb);
          } else {
            source_writer.Append(source, sb);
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
    std::string index{request.Param("index")};
    auto result =
      co_await RunOnIndex(ctx, index, writer, [&](std::string_view name) {
        return absl::StrCat(
          "SELECT 1 FROM \"es\".", SqlIdentifier(name),
          " WHERE \"_id\" = ", SqlLiteral(request.Param("id")), " LIMIT 1");
      });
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

// GET /{index} -- index info: aliases, mappings, minimal settings.
class IndexInfoHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    connector::EsIndicesOptions wanted;
    if (!ReadIndicesOptions(request, wanted, writer)) {
      co_return {};
    }
    const auto options = OptionArguments(wanted);
    const auto expression = SqlLiteral(request.Param("index"));
    auto result = co_await RunSql(
      ctx,
      absl::StrCat("SELECT a.*, i.mappings FROM sdb_es_aliases(", expression,
                   ", NULL", options, ") a JOIN sdb_es_indices(", expression,
                   options, ") i USING (index) ORDER BY index, alias"),
      writer);
    if (!result) {
      co_return {};
    }
    const AliasRows rows{*result};
    const ColumnTexts mappings{*result, 4, CellText::kSqlText};
    sdb::utils::JsonBuilder sb;
    sb.StartObject();
    for (size_t row = 0; row < mappings.size();) {
      if (row != 0) {
        sb.Comma();
      }
      const auto index = rows.indices[row];
      const auto mapping = mappings[row];
      sb.AppendQuoted(index);
      sb.AppendRaw(":{");
      rows.Append(row, sb);
      sb.AppendRaw(R"(,"mappings":)");
      sb.AppendRaw(mapping);
      sb.AppendRaw(R"(,"settings":{"index":{"number_of_shards":"1",)"
                   R"("number_of_replicas":"0","provided_name":)");
      sb.AppendQuoted(index);
      sb.AppendRaw("}}}");
    }
    sb.EndObject();
    WriteJson(writer, HttpStatus::Ok, sb.View());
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
    if (!request.Query("h").empty() && request.Query("h") != "count") {
      WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
                 "[h] supports only the column [count] yet");
      co_return {};
    }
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
      WriteText(writer, HttpStatus::Ok,
                absl::StrCat(QueryFlag(request, "v", false) ? "count\n" : "",
                             count, "\n"));
    }
    co_return {};
  }
};

std::unique_ptr<HttpHandler> MakeHandler(Endpoint endpoint) {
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
    case Endpoint::PutMapping:
      return std::make_unique<PutMappingHandler>();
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
    case Endpoint::GetAlias:
    case Endpoint::PutAlias:
    case Endpoint::DeleteAlias:
    case Endpoint::UpdateAliases:
      return MakeAliases(endpoint);
  }
  SDB_UNREACHABLE();
}

class CheckedHandler final : public HttpHandler {
 public:
  explicit CheckedHandler(Endpoint endpoint)
    : _handler{MakeHandler(endpoint)}, _endpoint{endpoint} {}

  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) override {
    if (RefusesParameters(_endpoint, request, writer)) {
      return yaclib::MakeTask();
    }
    return _handler->Handle(ctx, request, writer);
  }

 private:
  std::unique_ptr<HttpHandler> _handler;
  Endpoint _endpoint;
};

}  // namespace

std::unique_ptr<HttpHandler> Make(Endpoint endpoint) {
  return std::make_unique<CheckedHandler>(endpoint);
}

}  // namespace sdb::network::http::es
