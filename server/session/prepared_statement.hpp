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

#include <absl/strings/ascii.h>

#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/statement_type.hpp"
#include "server/planner/bound_parameter_data.hpp"
#include "server/planner/column_origin.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/query_parameters.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

class PreparedStatement final {
 public:
  PreparedStatement(const std::shared_ptr<sdb::ConnectionContext>& context,
                    std::string name,
                    std::shared_ptr<PreparedStatementData> plan);
  explicit PreparedStatement(irs::pg::SqlErrorData error,
                             std::string_view failed_query = {});
  ~PreparedStatement();

  PreparedStatement(const PreparedStatement&) = delete;
  PreparedStatement& operator=(const PreparedStatement&) = delete;

  bool HasError() const { return !_plan; }
  void ThrowIfError() const;
  std::string GetError() const {
    return irs::pg::FullMessage(_error, _failed_query);
  }
  const irs::pg::SqlErrorData& GetErrorObject() const { return _error; }

  bool IsCurrent() const;
  const PreparedStatementData* Plan() const { return _plan.get(); }
  std::shared_ptr<const PreparedStatementData> Describe(
    const std::vector<Value>& values) const;

  std::string_view GetName() const { return _name; }
  std::string_view GetQuery() const { return GetStatement().query; }
  const SQLStatement& GetStatement() const { return *_plan->unbound_statement; }
  StatementType GetStatementType() const { return _plan->statement_type; }
  const StatementProperties& GetStatementProperties() const {
    return _plan->properties;
  }
  size_t ColumnCount() const { return GetTypes().size(); }
  const std::vector<LogicalType>& GetTypes() const { return _plan->types; }
  const std::vector<Identifier>& GetNames() const { return _plan->names; }
  const std::vector<sdb::pg::ColumnOrigin>& GetOrigins() const {
    return _plan->origins;
  }
  const identifier_map_t<idx_t>& GetNamedParameterMap() const {
    return GetStatement().named_param_map;
  }
  bool TryGetParameterType(std::string_view name, LogicalType& type) const {
    return _plan->TryGetType(name, type);
  }

  std::unique_ptr<QueryResult> Submit(const std::vector<Value>& values,
                                      const QueryParameters& parameters = {});
  std::unique_ptr<QueryResult> Execute(const std::vector<Value>& values,
                                       const QueryParameters& parameters = {});

  struct Missing {
    idx_t position = 0;
    std::string_view name;
  };

  [[noreturn]] static void ThrowMissing(std::vector<Missing> parameters);

  static bool AllowsUserVariableFallback(const Identifier& parameter) {
    const auto& name = parameter.GetIdentifierName();
    return !name.empty() && !absl::ascii_isdigit(name.front());
  }

  template<typename Payload, typename Expected>
  static void VerifyParameters(const identifier_map_t<Payload>& given,
                               const identifier_map_t<Expected>& expected,
                               ClientContext* context = nullptr) {
    std::vector<std::string_view> excess;
    for (const auto& [parameter, _] : given) {
      if (!expected.contains(parameter)) {
        excess.push_back(parameter);
      }
    }
    if (!excess.empty()) {
      ThrowExcess(std::move(excess));
    }
    if (given.size() == expected.size()) {
      return;
    }
    std::vector<Missing> missing;
    for (const auto& [parameter, position] : expected) {
      if (!given.contains(parameter) &&
          !(context && AllowsUserVariableFallback(parameter) &&
            context->config.user_variables.contains(parameter))) {
        if constexpr (std::is_same_v<Expected, idx_t>) {
          missing.emplace_back(position, parameter);
        } else {
          missing.emplace_back(missing.size(), parameter);
        }
      }
    }
    if (!missing.empty()) {
      ThrowMissing(std::move(missing));
    }
  }

 private:
  [[noreturn]] static void ThrowExcess(std::vector<std::string_view> names);

  std::shared_ptr<sdb::ConnectionContext> RequireContext() const;
  std::unique_ptr<SQLStatement> ExecuteWith(
    const std::vector<Value>& values) const;

  std::weak_ptr<sdb::ConnectionContext> _context;
  std::string _name;
  std::shared_ptr<PreparedStatementData> _plan;
  irs::pg::SqlErrorData _error;
  std::string _failed_query;
};

}  // namespace duckdb
