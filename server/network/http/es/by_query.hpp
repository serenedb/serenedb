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

#include <absl/functional/function_ref.h>

#include <chrono>
#include <cstdint>
#include <iresearch/common/error_data.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "network/http/es/common.hpp"
#include "network/http/es/handlers.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/handler.hpp"
#include "network/http/request.hpp"
#include "network/http/response_writer.hpp"

namespace sdb::network::http::es {

// What the requests that write the result of a query have in common.
struct ByQueryOptions {
  bool refresh = false;
  int64_t batch = 1000;  // of the documents that `batches` counts
  std::optional<int64_t> max_docs;

  // False = the error is written.
  bool Read(const HttpRequest& request, HttpResponseWriter& writer);
  bool Limit(std::optional<int64_t> body_max_docs, HttpResponseWriter& writer);
};

struct ByQueryOutcome {
  struct Failure {
    std::string index;
    std::string id;
    EsError error;
  };

  int64_t updated = 0;
  int64_t deleted = 0;
  std::vector<std::string> indices;  // that were written
  std::vector<Failure> failures;

  int64_t Total() const { return updated + deleted; }
  void Fail(std::string_view index, std::string_view id,
            const duckdb::ErrorData& error);
  // `matched` counts the documents of a request with failures.
  void Write(Endpoint endpoint, const ByQueryOptions& options, int64_t matched,
             std::chrono::steady_clock::time_point start,
             HttpResponseWriter& writer) const;
};

// False = the error is written.
yaclib::Task<bool> RefreshIndices(RequestContext& ctx,
                                  const std::vector<std::string>& indices,
                                  HttpResponseWriter& writer);

// Runs the statements that write documents with sdb_es_document().
class DocumentCopier {
 public:
  DocumentCopier(RequestContext& ctx, IndexReader& reader,
                 HttpResponseWriter& writer, ByQueryOutcome& outcome)
    : _ctx{ctx}, _reader{reader}, _writer{writer}, _outcome{outcome} {}

  // Runs statement() after it mapped the fields of the documents that the index
  // lacks. The result can be an error; null = it is written, or a document
  // failed, or the request starts over.
  QueryTask Run(std::string_view index, std::string_view documents,
                absl::FunctionRef<std::string()> statement);
  // Maps the new fields of the documents, and creates the index if it is
  // missing. False like a null of Run().
  yaclib::Task<bool> Map(std::string_view index, std::string_view documents);
  // Null like Run().
  std::unique_ptr<duckdb::QueryResult> Accept(
    std::unique_ptr<duckdb::QueryResult> result, std::string_view index);

 private:
  RequestContext& _ctx;
  IndexReader& _reader;
  HttpResponseWriter& _writer;
  ByQueryOutcome& _outcome;
};

std::unique_ptr<HttpHandler> MakeByQuery(Endpoint endpoint);

}  // namespace sdb::network::http::es
