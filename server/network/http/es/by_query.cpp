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

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "connector/functions/es_alias.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/condition.hpp"
#include "network/http/es/dsl.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/es/targets.hpp"
#include "network/http/result_texts.hpp"

namespace sdb::network::http::es {
namespace {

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
            return ParseDeleteBody(read.body, request.query, *target.fields,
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
      const auto where =
        spec.where.MatchesAll()
          ? std::string{}
          : absl::StrCat(" WHERE ", spec.where.Sql(Condition::Use::Filter));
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

}  // namespace

std::unique_ptr<HttpHandler> MakeDeleteByQuery() {
  return std::make_unique<DeleteByQueryHandler>();
}

}  // namespace sdb::network::http::es
