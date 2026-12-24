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

#include <iresearch/main/query_result.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "connector/functions/es_alias.h"
#include "network/http/es/dsl.h"
#include "network/http/handler.h"
#include "network/http/request.h"
#include "network/http/response_writer.h"
#include "utils/json_builder.h"

namespace sdb::network::http::es {

using QueryTask = yaclib::Task<std::unique_ptr<duckdb::QueryResult>>;

// A failed statement has already been written out as an ES error envelope when
// this resolves null.
QueryTask RunSql(RequestContext& ctx, std::string_view sql,
                 HttpResponseWriter& writer, std::string_view index = {});

// Leaves `out` alone when the request has no such parameter. False = the error
// is written.
bool ReadFlag(const HttpRequest& request, std::string_view name, bool& out,
              HttpResponseWriter& writer);

struct FoundIndex {
  std::string index;
  std::string mappings;
};

// The indices the request's path names. False = the error is written.
yaclib::Task<bool> FetchIndices(RequestContext& ctx, const HttpRequest& request,
                                std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer);

// The arguments of the functions that take an index expression.
bool IndicesOptions(const HttpRequest& request, std::string& out,
                    HttpResponseWriter& writer);

// What an alias stands for; empty = the error is written.
std::string ResolveReadIndex(RequestContext& ctx, std::string_view name,
                             HttpResponseWriter& writer);

// Reads the indices a request resolved to. An index that is gone although the
// request didn't name it was replaced behind its alias: the request starts
// over instead of failing.
class IndexReader {
 public:
  IndexReader(RequestContext& ctx, const HttpRequest& request,
              HttpResponseWriter& writer)
    : _ctx{ctx}, _writer{writer}, _name{request.Param("index")} {}

  // Resolves null after an error, or with Restarts() set.
  QueryTask Run(std::string_view sql, std::string_view index);
  bool Restarts() const { return _restarts; }
  bool TakeRestart();

 private:
  RequestContext& _ctx;
  HttpResponseWriter& _writer;
  std::string_view _name;
  int _left = 8;
  bool _restarts = false;
};

struct SearchTarget {
  std::string index;
  FieldTypes fields;
  SearchRequest spec;
};

std::string SearchRelation(const SearchTarget& target);

// The targets a statement has to read: not those whose query matches nothing.
std::vector<const SearchTarget*> Matching(
  const std::vector<SearchTarget>& targets);

// Refuses what the indices can't answer together. True = the error is written.
bool RefusesTogether(const std::vector<SearchTarget>& targets,
                     HttpResponseWriter& writer);

std::string RankSql(const std::vector<SearchTarget>& targets);
std::string CountSql(const std::vector<SearchTarget>& targets);

struct AggregationSource {
  std::string relation;
  std::string where;
};

AggregationSource AggregationInput(const std::vector<SearchTarget>& targets,
                                   const Aggregation& agg);

}  // namespace sdb::network::http::es
