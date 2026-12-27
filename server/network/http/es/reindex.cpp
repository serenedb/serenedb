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

#include "network/http/es/reindex.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <chrono>
#include <cstdint>
#include <iresearch/common/error_data.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "catalog/lookup.hpp"
#include "connector/functions/es_copy.hpp"
#include "connector/functions/es_write.hpp"
#include "network/http/common.hpp"
#include "network/http/es/by_query.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/dsl.hpp"
#include "network/http/es/json_value.hpp"
#include "network/http/es/source_filter.hpp"
#include "network/http/es/targets.hpp"
#include "network/http/result_texts.hpp"

namespace sdb::network::http::es {
namespace {

struct ReindexRequest {
  std::string source;
  std::string query;  // JSON, empty for every document
  SourceFilter filter{.vectors = true};
  std::string destination;
  std::string routing;
  ByQueryOptions options;
  std::optional<int64_t> max_docs;
  bool creates = false;   // op_type create
  bool proceeds = false;  // past conflicts

  bool Filtered() const {
    return !filter.includes.empty() || !filter.excludes.empty();
  }
};

int64_t Number(JsonValue value, std::string_view key) {
  const auto text = Text(value, key);
  int64_t number = 0;
  if (!absl::SimpleAtoi(text, &number)) {
    Fail(absl::StrCat("Failed to parse int parameter [", key, "] with value [",
                      text, "]"));
  }
  return number;
}

[[noreturn]] void RefuseKey(std::string_view key, std::string_view object) {
  Fail(absl::StrCat("[", key, "] in [", object, "] is not supported"));
}

void ReadSource(JsonValue value, ReindexRequest& out) {
  for (auto field : Object(value, "source")) {
    const auto key = Key(field);
    auto entry = Value(field);
    if (key == "index") {
      out.source = absl::StrJoin(ReadPaths(entry, key), ",");
    } else if (key == "query") {
      std::string_view query;
      if (entry.raw_json().get(query) != simdjson::SUCCESS) {
        Fail("malformed query", "parsing_exception");
      }
      out.query = query;
    } else if (key == "_source") {
      ReadSourceFilter(entry, out.filter);
      out.filter.vectors = true;
    } else if (key == "size") {
      out.options.batch = Number(entry, key);
    } else if (key == "remote" || key == "slice" || key == "sort" ||
               key == "runtime_mappings") {
      RefuseKey(key, "source");
    } else {
      FailToken(entry, key);
    }
  }
}

void ReadDestination(JsonValue value, ReindexRequest& out) {
  for (auto field : Object(value, "dest")) {
    const auto key = Key(field);
    auto entry = Value(field);
    if (key == "index") {
      out.destination = String(entry, key);
    } else if (key == "op_type") {
      const auto type = String(entry, key);
      if (type != "create" && type != "index") {
        Fail(absl::StrCat("opType must be 'create' or 'index', found: [", type,
                          "]"));
      }
      out.creates = type == "create";
    } else if (key == "version_type") {
      const auto type = String(entry, key);
      if (type != "internal") {
        Fail(absl::StrCat("[version_type] [", type, "] is not supported"));
      }
    } else if (key == "routing") {
      out.routing = String(entry, key);
      if (out.routing.starts_with('=')) {
        Fail(absl::StrCat("[routing] [", out.routing, "] is not supported"));
      }
    } else if (key == "pipeline") {
      RefuseKey(key, "dest");
    } else {
      Fail(absl::StrCat("[dest] unknown field [", key, "]"),
           "x_content_parse_exception");
    }
  }
}

[[noreturn]] void FailValidation(const std::vector<std::string>& problems) {
  std::string reason = "Validation Failed: ";
  for (size_t i = 0; i != problems.size(); ++i) {
    absl::StrAppend(&reason, i + 1, ": ", problems[i], ";");
  }
  Fail(reason, "action_request_validation_exception");
}

void Validate(const ReindexRequest& request) {
  std::vector<std::string> problems;
  if (request.source.empty()) {
    problems.emplace_back(
      "use _all if you really want to copy from all existing indexes");
  }
  if (request.options.batch <= 0) {
    problems.push_back(absl::StrCat("[size] cannot be [", request.options.batch,
                                    "] in a scroll context"));
  }
  if (!request.filter.fetch) {
    problems.emplace_back("_source:false is not supported in this context");
  }
  if (request.destination.empty()) {
    problems.emplace_back("index must be specified");
  }
  if (!request.routing.empty() && request.routing != "keep" &&
      request.routing != "discard") {
    problems.emplace_back(
      "routing must be unset, [keep], [discard] or [=<some new value>]");
  }
  if (!problems.empty()) {
    FailValidation(problems);
  }
}

bool ReadRequest(std::string_view body, ReindexRequest& out,
                 HttpResponseWriter& writer) {
  return ParseBody(body, writer, [&](JsonObject object) {
    for (auto field : object) {
      const auto key = Key(field);
      auto value = Value(field);
      if (key == "source") {
        ReadSource(value, out);
      } else if (key == "dest") {
        ReadDestination(value, out);
      } else if (key == "max_docs") {
        out.max_docs = Number(value, key);
      } else if (key == "conflicts") {
        const auto conflicts = String(value, key);
        if (const auto error = ConflictsError(conflicts); !error.empty()) {
          Fail(error);
        }
        out.proceeds = conflicts == "proceed";
      } else if (key == "script") {
        Fail("[script] is not supported");
      } else {
        Fail(absl::StrCat("[reindex] unknown field [", key, "]"),
             "x_content_parse_exception");
      }
    }
    Validate(out);
  });
}

// (documents written, documents replaced)
std::string CopySql(std::string_view index, std::string_view documents,
                    std::string_view insert, bool replaces) {
  return absl::StrCat(
    "WITH written AS (", insert, " INTO \"es\".", SqlIdentifier(index),
    " BY NAME SELECT d.* FROM (SELECT ", connector::kEsDocumentFunction,
    "(\"_id\", source) AS d FROM (", documents, ")) RETURNING ",
    replaces ? "merge_action = 'UPDATE'" : "false",
    " AS replaced) SELECT count(*), count(*) FILTER (WHERE replaced) FROM "
    "written");
}

// Each index is copied by one statement, so either all of its documents are
// written or none.
class ReindexHandler final : public HttpHandler {
 public:
  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    const auto body = FlattenBody(request.body);
    if (body.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "parse_exception",
                 "request body is required");
      co_return {};
    }
    const auto start = std::chrono::steady_clock::now();
    ReindexRequest reindex;
    if (!ReadRequest(body, reindex, writer) ||
        !reindex.options.Read(request, writer) ||
        !reindex.options.Limit(reindex.max_docs, writer)) {
      co_return {};
    }
    const bool require_alias = request.Query("require_alias") == "true";
    IndexReader reader{ctx, reindex.source, writer};
    reader.LimitReruns();
    ByQueryOutcome outcome;
    int64_t matched = 0;
    bool done = false;
    do {
      done = co_await Copy(ctx, reindex, require_alias, reader, writer, outcome,
                           matched);
    } while (reader.TakeRestart());
    if (!done || (reindex.options.refresh &&
                  !co_await RefreshIndices(ctx, outcome.indices, writer))) {
      co_return {};
    }
    outcome.Write(Endpoint::Reindex, reindex.options, matched, start, writer);
    co_return {};
  }

 private:
  static std::optional<connector::EsDestination> Destination(
    RequestContext& ctx, const ReindexRequest& request, bool require_alias,
    http::HttpResponseWriter& writer) {
    connector::EsDestination destination;
    try {
      auto& context = *ctx.Connection().context;
      context.RunFunctionInTransaction([&] {
        destination = connector::FindEsDestination(
          catalog::SessionLookup(context), request.destination, require_alias);
      });
    } catch (const std::exception& ex) {
      WriteSqlError(writer, duckdb::ErrorData{ex}, request.destination);
      return std::nullopt;
    }
    return destination;
  }

  yaclib::Task<bool> Copy(RequestContext& ctx, const ReindexRequest& request,
                          bool require_alias, IndexReader& reader,
                          http::HttpResponseWriter& writer,
                          ByQueryOutcome& outcome, int64_t& matched) {
    std::vector<SearchTarget> targets;
    if (!co_await FetchTargets(ctx, {request.source, {}, {}}, reader, targets,
                               writer, [&](SearchTarget& target) {
                                 return TranslateStoredQuery(
                                   request.query, *target.fields, target.spec,
                                   writer);
                               })) {
      co_return false;
    }
    const auto max_docs = request.options.max_docs;
    DocumentCopier copier{ctx, reader, writer, outcome, &request.filter};
    for (const auto& target : targets) {
      const auto left =
        max_docs ? std::optional{*max_docs - outcome.Total()} : std::nullopt;
      if (left && *left <= 0) {
        break;
      }
      auto destination = Destination(ctx, request, require_alias, writer);
      if (!destination) {
        co_return false;
      }
      if (absl::c_any_of(targets, [&](const SearchTarget& source) {
            return source.index == destination->index;
          })) {
        WriteError(
          writer, HttpStatus::BadRequest, "action_request_validation_exception",
          absl::StrCat("Validation Failed: 1: reindex cannot write into an "
                       "index its reading from [",
                       destination->index, "];"));
        co_return false;
      }
      const auto documents = DocumentsSql(target, left, request.Filtered());
      bool failed = false;
      if (!destination->exists) {
        failed = !co_await copier.Map(destination->index, documents);
        if (!failed) {
          destination = Destination(ctx, request, require_alias, writer);
          if (!destination) {
            co_return false;
          }
          if (!destination->exists && copier.Documents() == 0) {
            continue;
          }
          if (!destination->exists) {
            // The role has no right on it.
            WriteError(
              writer, HttpStatus::BadRequest,
              "resource_already_exists_exception",
              absl::StrCat("index [", destination->index, "] already exists"));
            co_return false;
          }
        }
      }
      if (failed || !co_await CopyIndex(copier, reader, request, *destination,
                                        documents, writer, outcome)) {
        if (outcome.failures.empty()) {
          co_return false;
        }
        const auto count = co_await CountMatched(reader, targets, max_docs);
        matched = count.value_or(0);
        co_return count.has_value();
      }
    }
    co_return true;
  }

  // False = failures, or the error is written, or the request starts over.
  static yaclib::Task<bool> CopyIndex(
    DocumentCopier& copier, IndexReader& reader, const ReindexRequest& request,
    const connector::EsDestination& destination, std::string_view documents,
    http::HttpResponseWriter& writer, ByQueryOutcome& outcome) {
    const std::string_view index = destination.index;
    bool replaces = !request.creates && !destination.empty;
    std::unique_ptr<duckdb::QueryResult> result;
    constexpr int kAttempts = 8;
    for (int attempt = 1;; ++attempt) {
      result = co_await copier.Run(index, documents, [&] {
        return CopySql(index, documents,
                       replaces ? "INSERT OR REPLACE"
                       : request.creates && request.proceeds
                         ? "INSERT OR IGNORE"
                         : "INSERT",
                       replaces);
      });
      if (!result || !result->HasError() || attempt == kAttempts ||
          connector::ResultErrcode(*result) != ERRCODE_UNIQUE_VIOLATION) {
        break;
      }
      if (request.creates &&
          !co_await FindConflicts(reader, index, documents, request.options,
                                  outcome)) {
        co_return false;
      }
      replaces = !request.creates;
    }
    result = copier.Accept(std::move(result), index);
    if (!result) {
      co_return false;
    }
    const auto written = ColumnValues<int64_t>(*result, 0).front();
    const auto replaced = ColumnValues<int64_t>(*result, 1).front();
    outcome.created += written - replaced;
    outcome.updated += replaced;
    if (request.proceeds && request.creates) {
      outcome.conflicts += copier.Documents() - written;
    }
    outcome.indices.emplace_back(index);
    co_return true;
  }

  // Lists the first of the documents that exist in the index. True = there are
  // none any more.
  static yaclib::Task<bool> FindConflicts(IndexReader& reader,
                                          std::string_view index,
                                          std::string_view documents,
                                          const ByQueryOptions& options,
                                          ByQueryOutcome& outcome) {
    const auto result = co_await reader.Run(
      absl::StrCat("SELECT \"_id\", count(*) OVER () FROM \"es\".",
                   SqlIdentifier(index),
                   " WHERE \"_id\" IN (SELECT \"_id\" FROM (", documents,
                   ")) ORDER BY \"_id\" LIMIT ", options.batch),
      index);
    if (!result) {
      co_return false;
    }
    const ColumnTexts ids{*result, 0, CellText::kSqlText};
    if (ids.size() == 0) {
      co_return true;
    }
    outcome.conflicts += ColumnValues<int64_t>(*result, 1).front();
    for (size_t row = 0; row < ids.size(); ++row) {
      const std::string_view id = ids[row];
      outcome.failures.push_back(
        {std::string{index},
         std::string{id},
         {HttpStatus::Conflict, "version_conflict_engine_exception",
          absl::StrCat("[", id,
                       "]: version conflict, document already exists (current "
                       "version [1])")}});
    }
    co_return false;
  }
};

}  // namespace

std::unique_ptr<HttpHandler> MakeReindex() {
  return std::make_unique<ReindexHandler>();
}

}  // namespace sdb::network::http::es
