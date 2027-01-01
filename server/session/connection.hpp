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

#include <absl/strings/str_cat.h>

#include <concepts>
#include <memory>
#include <string_view>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/query_parameters.hpp"
#include "server/session/result/format.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace sdb {

struct SessionIdentity;

}  // namespace sdb
namespace duckdb {

class Connection {
 public:
  Connection();
  explicit Connection(const sdb::SessionIdentity& identity);

  void Interrupt() { context->Interrupt(); }

  std::unique_ptr<QueryResult> Query(std::string_view query) {
    return context->Query(query, QueryParameters{});
  }
  std::unique_ptr<QueryResult> Query(
    std::unique_ptr<SQLStatement> statement,
    std::shared_ptr<ResultFormat> format = nullptr) {
    return context->Query(std::move(statement), std::move(format));
  }
  template<typename... Args>
  std::unique_ptr<QueryResult> Query(std::string_view query, Args... args) {
    identifier_map_t<BoundParameterData> values;
    (values.emplace(
       Identifier{absl::StrCat(values.size() + 1)},
       BoundParameterData{Value::CreateValue<Args>(std::move(args))}),
     ...);
    QueryParameters parameters;
    parameters.statement_args = values;
    return context->Query(query, std::move(parameters));
  }
  template<std::derived_from<ResultFormat> Format>
  std::unique_ptr<QueryResult> Query(std::string_view query,
                                     std::shared_ptr<Format> format) {
    return context->Query(query, QueryParameters{.format = std::move(format)});
  }

  std::unique_ptr<QueryResult> Submit(std::string_view query,
                                      const QueryParameters& parameters = {}) {
    return context->Submit(query, parameters);
  }
  std::unique_ptr<QueryResult> Submit(std::unique_ptr<SQLStatement> statement,
                                      const QueryParameters& parameters = {}) {
    return context->Submit(std::move(statement), parameters);
  }

  std::unique_ptr<PreparedStatement> Prepare(
    std::string_view query,
    sdb::ConnectionContext::ParameterTypes types = nullptr) {
    return context->Prepare(query, types);
  }
  std::unique_ptr<PreparedStatement> Prepare(
    std::unique_ptr<SQLStatement> statement,
    sdb::ConnectionContext::ParameterTypes types = nullptr,
    optional_ptr<const Identifier> name = nullptr) {
    return context->Prepare(std::move(statement), types, name);
  }

  std::vector<std::unique_ptr<SQLStatement>> ExtractStatements(
    std::string_view query);

  void BeginTransaction();
  void Commit();
  void Rollback();

  std::shared_ptr<sdb::ConnectionContext> context;
};

}  // namespace duckdb
