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

#include "network/http/es/by_query.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <simdjson.h>

#include <algorithm>
#include <array>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <utility>

#include "catalog/lookup.hpp"
#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_copy.hpp"
#include "connector/functions/es_mapping.hpp"
#include "connector/functions/es_vector.hpp"
#include "connector/functions/es_write.hpp"
#include "network/http/common.hpp"
#include "network/http/es/condition.hpp"
#include "network/http/es/dsl.hpp"
#include "network/http/es/targets.hpp"
#include "network/http/result_texts.hpp"
#include "pg/connection_context.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {
namespace {

using connector::EsCopy;

std::string WholeSource() {
  return absl::StrCat(connector::kEsWholeSourceFunction, "(",
                      SqlIdentifier(connector::kEsRow), ")");
}

std::string WhereSql(const SearchTarget& target) {
  const auto& where = target.spec.where;
  return where.MatchesAll()
           ? std::string{}
           : absl::StrCat(" WHERE ", where.Sql(Condition::Use::Filter));
}

std::string LimitSql(std::optional<int64_t> limit) {
  return limit ? absl::StrCat(" LIMIT ", *limit) : std::string{};
}

// The documents of the target's query, for a statement that changes the index.
std::string MatchesSql(const SearchTarget& target,
                       std::optional<int64_t> limit) {
  if (!target.spec.uses_match && !limit) {
    return WhereSql(target);
  }
  return absl::StrCat(" WHERE \"_id\" IN (SELECT \"_id\" FROM ",
                      SearchRelation(target), WhereSql(target), LimitSql(limit),
                      ")");
}

std::string DeleteSql(const SearchTarget& target,
                      std::optional<int64_t> limit) {
  return absl::StrCat("DELETE FROM \"es\".", SqlIdentifier(target.index),
                      MatchesSql(target, limit));
}

std::string UpdateSql(RequestContext& ctx, const SearchTarget& target,
                      std::optional<int64_t> limit) {
  std::vector<std::string> columns;
  auto& context = *ctx.Connection().context;
  context.RunFunctionInTransaction([&] {
    columns = connector::EsDerivedColumns(catalog::SessionLookup(context),
                                          target.index);
  });
  const auto document = absl::StrCat(connector::kEsDocumentFunction,
                                     "(\"_id\", ", WholeSource(), ")");
  return absl::StrCat(
    "UPDATE \"es\".", SqlIdentifier(target.index), " AS ",
    SqlIdentifier(connector::kEsRow), " SET ",
    absl::StrJoin(columns, ", ",
                  [&](std::string* out, std::string_view name) {
                    absl::StrAppend(out, SqlIdentifier(name),
                                    " = struct_extract(", document, ", ",
                                    SqlLiteral(name), ")");
                  }),
    MatchesSql(target, limit));
}

// Each index is written by one statement, so it either takes every document or
// none, and runs again when it collides with another write.
class ByQueryHandler final : public HttpHandler {
 public:
  explicit ByQueryHandler(Endpoint endpoint) : _endpoint{endpoint} {}

  yaclib::Task<> Handle(RequestContext& ctx, const HttpRequest& request,
                        http::HttpResponseWriter& writer) final {
    const auto body = FlattenBody(request.body);
    IndicesRead read{request.Param("index"), body};
    const auto start = std::chrono::steady_clock::now();
    ByQueryOptions options;
    if (!ReadIndicesOptions(request, read.options, writer) ||
        !options.Read(request, writer)) {
      co_return {};
    }
    IndexReader reader{ctx, read.index, writer};
    ByQueryOutcome outcome;
    int64_t matched = 0;
    bool done = false;
    do {
      done = co_await Write(ctx, request, read, options, reader, writer,
                            outcome, matched);
    } while (reader.TakeRestart());
    if (!done || (options.refresh &&
                  !co_await RefreshIndices(ctx, outcome.indices, writer))) {
      co_return {};
    }
    outcome.Write(_endpoint, options, matched, start, writer);
    co_return {};
  }

 private:
  // What a run writes before it starts over still counts.
  yaclib::Task<bool> Write(RequestContext& ctx, const HttpRequest& request,
                           const IndicesRead& read, ByQueryOptions options,
                           IndexReader& reader,
                           http::HttpResponseWriter& writer,
                           ByQueryOutcome& outcome, int64_t& matched) {
    const bool deletes = _endpoint == Endpoint::DeleteByQuery;
    std::vector<SearchTarget> targets;
    std::optional<int64_t> body_max_docs;
    if (!co_await FetchTargets(
          ctx, read, reader, targets, writer, [&](SearchTarget& target) {
            return ParseByQueryBody(read.body, request.query, deletes,
                                    *target.fields, target.spec, body_max_docs,
                                    writer);
          })) {
      co_return false;
    }
    if (!options.Limit(body_max_docs, writer)) {
      co_return false;
    }
    const auto max_docs = options.max_docs;
    DocumentCopier copier{ctx, reader, writer, outcome};
    for (const auto& target : targets) {
      const auto& index = target.index;
      const auto left =
        max_docs ? std::optional{*max_docs - outcome.Total()} : std::nullopt;
      if (left && *left <= 0) {
        break;
      }
      std::unique_ptr<duckdb::QueryResult> result;
      if (deletes) {
        result = co_await reader.Run(
          DeleteSql(target, left),
          targets.size() == 1 ? std::string_view{index} : std::string_view{},
          true);
      } else {
        const auto documents = DocumentsSql(target, left, /*filtered=*/false);
        result = copier.Accept(
          co_await copier.Run(index, documents,
                              [&] { return UpdateSql(ctx, target, left); }),
          index);
      }
      if (!result) {
        if (outcome.failures.empty()) {
          co_return false;
        }
        const auto count = co_await CountMatched(reader, targets, max_docs);
        matched = count.value_or(0);
        co_return count.has_value();
      }
      (deletes ? outcome.deleted : outcome.updated) +=
        ColumnValues<int64_t>(*result, 0).front();
      outcome.indices.push_back(index);
    }
    co_return true;
  }

  Endpoint _endpoint;
};

}  // namespace

bool ByQueryOptions::Read(const HttpRequest& request,
                          HttpResponseWriter& writer) {
  const auto refuse = [&](std::string_view reason) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               reason);
    return false;
  };
  for (const auto& [name, value] : request.query) {
    if (name == "refresh") {
      refresh = value.empty() || value == "true";
      if (!refresh && value != "false") {
        return refuse(absl::StrCat("Failed to parse value [", value,
                                   "] as only [true] or [false] are allowed."));
      }
    } else if (name == "conflicts") {
      if (const auto error = ConflictsError(value); !error.empty()) {
        return refuse(error);
      }
    } else if (name == "max_docs" || name == "scroll_size") {
      int64_t number = 0;
      if (!absl::SimpleAtoi(value, &number)) {
        return refuse(absl::StrCat("Failed to parse int parameter [", name,
                                   "] with value [", value, "]"));
      }
      if (name == "max_docs") {
        max_docs = number;
      } else if (number <= 0) {
        return refuse("[scroll_size] must be greater than 0");
      } else {
        batch = number;
      }
    }
  }
  return true;
}

bool ByQueryOptions::Limit(std::optional<int64_t> body_max_docs,
                           HttpResponseWriter& writer) {
  const auto refuse = [&](std::string_view reason) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               reason);
    return false;
  };
  if (max_docs && body_max_docs && *max_docs != *body_max_docs) {
    return refuse(absl::StrCat("[max_docs] set to two different values [",
                               *max_docs, "] and [", *body_max_docs, "]"));
  }
  max_docs = max_docs ? max_docs : body_max_docs;
  if (max_docs && *max_docs <= 0) {
    return refuse(
      *max_docs == 0
        ? "[max_docs] should be >= [slices]"
        : absl::StrCat("[max_docs] parameter cannot be negative, found [",
                       *max_docs, "]"));
  }
  return true;
}

void ByQueryOutcome::Fail(std::string_view index, std::string_view id,
                          const duckdb::ErrorData& error) {
  failures.emplace_back(std::string{index}, std::string{id},
                        DescribeWriteError(error, index));
}

void ByQueryOutcome::Write(Endpoint endpoint, const ByQueryOptions& options,
                           int64_t matched,
                           std::chrono::steady_clock::time_point start,
                           HttpResponseWriter& writer) const {
  const auto total = failures.empty() ? Total() : matched;
  const auto batch = options.batch;
  sdb::utils::JsonBuilder sb;
  const auto append = [&](std::string_view key, int64_t value) {
    sb.AppendRaw(key);
    sb.Append(value);
  };
  append(R"({"took":)", TookMs(start));
  append(R"(,"timed_out":false,"total":)", total);
  if (endpoint != Endpoint::DeleteByQuery) {
    append(R"(,"updated":)", updated);
  }
  if (endpoint == Endpoint::Reindex) {
    append(R"(,"created":)", created);
  }
  append(R"(,"deleted":)", deleted);
  append(R"(,"batches":)", total / batch + (total % batch != 0));
  append(R"(,"version_conflicts":)", conflicts);
  sb.AppendRaw(
    R"(,"noops":0,"retries":{"bulk":0,"search":0},"throttled_millis":0,)"
    R"("requests_per_second":-1.0,"throttled_until_millis":0,"failures":[)");
  auto status = HttpStatus::Ok;
  for (const auto& failure : failures) {
    const auto& error = failure.error;
    status = std::max(status, error.status);
    if (&failure != &failures.front()) {
      sb.Comma();
    }
    sb.AppendRaw(R"({"index":)");
    sb.AppendQuoted(std::string_view{failure.index});
    sb.AppendRaw(R"(,"id":)");
    sb.AppendQuoted(std::string_view{failure.id});
    sb.AppendRaw(R"(,"cause":)");
    AppendError(sb, error.type, error.reason);
    append(R"(,"status":)", std::to_underlying(error.status));
    sb.AppendRaw("}");
  }
  sb.AppendRaw("]}");
  WriteJson(writer, status, sb.View());
}

yaclib::Task<bool> RefreshIndices(RequestContext& ctx,
                                  const std::vector<std::string>& indices,
                                  HttpResponseWriter& writer) {
  if (indices.empty()) {
    co_return true;
  }
  // An index that is gone by now needs none.
  const connector::EsIndicesOptions options{.ignore_unavailable = true};
  const auto result = co_await RunSql(
    ctx,
    absl::StrCat("CALL es_refresh(", SqlLiteral(absl::StrJoin(indices, ",")),
                 OptionArguments(options), ")"),
    writer);
  co_return result != nullptr;
}

yaclib::Task<std::optional<int64_t>> CountMatched(
  IndexReader& reader, const std::vector<SearchTarget>& targets,
  std::optional<int64_t> max_docs) {
  const auto result = co_await reader.Run(CountSql(targets), {});
  if (!result) {
    co_return std::nullopt;
  }
  const auto count = ColumnValues<int64_t>(*result, 0).front();
  co_return std::min(count, max_docs.value_or(count));
}

std::string DocumentsSql(const SearchTarget& target,
                         std::optional<int64_t> limit, bool filtered) {
  const auto source = WholeSource();
  return absl::StrCat(
    "SELECT \"_id\", ",
    filtered
      ? absl::StrCat(connector::kEsFilterSourceFunction, "(", source, ")")
      : source,
    " AS source, rowid AS r FROM ", SearchRelation(target), " AS ",
    SqlIdentifier(connector::kEsRow), WhereSql(target), LimitSql(limit));
}

QueryTask DocumentCopier::Run(std::string_view index,
                              std::string_view documents,
                              absl::FunctionRef<std::string()> statement) {
  auto& connection = ConnectionContext::Get(*_ctx.Connection().context);
  constexpr int kAttempts = 8;
  for (int attempt = 1;; ++attempt) {
    std::optional<EsCopy> copy;
    std::string sql;
    absl::Cleanup detach = [&] { connection.SetSideChannel<EsCopy>(nullptr); };
    auto result = co_await _reader.Retry(
      [&] {
        copy.emplace(index, _filter);
        connection.SetSideChannel(&*copy);
        sql = statement();
        return _ctx.RunQuery(sql, true);
      },
      index);
    std::move(detach).Invoke();
    _documents = copy->Documents();
    if (!result->HasError()) {
      co_return result;
    }
    if (const auto failure = copy->TakeFailure()) {
      _outcome.Fail(index, failure->id, failure->error);
      co_return nullptr;
    }
    if (attempt == kAttempts ||
        connector::ResultErrcode(*result) != ERRCODE_UNDEFINED_COLUMN) {
      co_return result;
    }
    if (!co_await Map(index, documents)) {
      co_return nullptr;
    }
  }
}

yaclib::Task<bool> DocumentCopier::Map(std::string_view index,
                                       std::string_view documents) {
  auto& context = *_ctx.Connection().context;
  auto& connection = ConnectionContext::Get(context);
  // The first document of each field, whose value decides the type.
  const auto sql = absl::StrCat(
    "SELECT arg_min(\"_id\", r), arg_min(source, r) FROM (SELECT *, unnest(",
    connector::kEsNewFieldsFunction, "(source)) AS field FROM (", documents,
    ")) GROUP BY field ORDER BY min(r)");
  std::optional<EsCopy> copy;
  absl::Cleanup detach = [&] { connection.SetSideChannel<EsCopy>(nullptr); };
  const auto result = Accept(co_await _reader.Retry(
                               [&] {
                                 copy.emplace(index, _filter);
                                 connection.SetSideChannel(&*copy);
                                 return _ctx.RunQuery(sql, false);
                               },
                               index),
                             index);
  std::move(detach).Invoke();
  if (!result) {
    co_return false;
  }
  const ColumnTexts ids{*result, 0, CellText::kSqlText};
  const ColumnTexts texts{*result, 1, CellText::kSqlText};
  _documents = static_cast<int64_t>(ids.size());
  if (ids.size() == 0) {
    co_return true;
  }
  std::vector<std::string> sources;
  std::vector<connector::EsWriteItem> items;
  sources.reserve(ids.size());
  items.reserve(ids.size());
  for (size_t row = 0; row < ids.size(); ++row) {
    if (items.empty() || items.back().id != ids[row]) {
      items.push_back({.index = index, .id = ids[row]});
      auto& source = sources.emplace_back(texts[row]);
      source.append(simdjson::SIMDJSON_PADDING, ' ');
    }
  }
  std::vector<connector::EsUnmappedDoc> docs;
  docs.reserve(items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    const std::string_view source{sources[i]};
    docs.push_back(
      {.item = &items[i],
       .source = source.substr(0, source.size() - simdjson::SIMDJSON_PADDING),
       .limit = source.data() + source.size()});
  }
  try {
    connector::ChangeEsMapping(context, std::array{std::string{index}},
                               [&](const catalog::RunScope* scope) {
                                 connector::MapEsFields(context, scope, index,
                                                        docs, /*create=*/true);
                               });
  } catch (const std::exception& ex) {
    const duckdb::ErrorData error{ex};
    // Run() finds out whether the other request mapped everything.
    if (connector::IsEsMappingRace(irs::pg::ToSqlError(error).errcode) &&
        connector::AwaitEsConflict(context, index, _reader.WaitLeft())) {
      connector::AwaitEsCommits();
      co_return true;
    }
    WriteSqlError(_writer, error, index);
    co_return false;
  }
  for (const auto& item : items) {
    if (item.error) {
      _outcome.Fail(index, item.id, *item.error);
    }
  }
  co_return _outcome.failures.empty();
}

std::unique_ptr<duckdb::QueryResult> DocumentCopier::Accept(
  std::unique_ptr<duckdb::QueryResult> result, std::string_view index) {
  if (!result || !result->HasError()) {
    return result;
  }
  // Nothing is written twice.
  if (_outcome.indices.empty()) {
    return _reader.Accept(std::move(result), index);
  }
  WriteSqlError(_writer, result->GetErrorObject(), index);
  return nullptr;
}

std::unique_ptr<HttpHandler> MakeByQuery(Endpoint endpoint) {
  return std::make_unique<ByQueryHandler>(endpoint);
}

}  // namespace sdb::network::http::es
