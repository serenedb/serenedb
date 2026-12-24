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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/query_parameters.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class PreparedStatementData;
class SQLStatement;

class PreparedStatement final {
 public:
  PreparedStatement(const std::shared_ptr<ClientContext>& context,
                    std::string name,
                    std::shared_ptr<PreparedStatementData> plan);
  explicit PreparedStatement(ErrorData error);
  ~PreparedStatement();

  PreparedStatement(const PreparedStatement&) = delete;
  PreparedStatement& operator=(const PreparedStatement&) = delete;

  bool HasError() const { return !_plan; }
  const std::string& GetError() { return _error.Message(); }
  ErrorData& GetErrorObject() { return _error; }

  bool IsCurrent() const;

  const std::string& GetName() const { return _name; }
  const std::string& GetQuery() const { return GetStatement().query; }
  const SQLStatement& GetStatement() const;
  StatementType GetStatementType() const;
  const StatementProperties& GetStatementProperties() const;
  size_t ColumnCount() const { return GetTypes().size(); }
  const std::vector<LogicalType>& GetTypes() const;
  const std::vector<Identifier>& GetNames() const;
  const identifier_map_t<idx_t>& GetNamedParameterMap() const;
  bool TryGetParameterType(std::string_view name, LogicalType& type) const;

  std::unique_ptr<QueryResult> Submit(const std::vector<Value>& values,
                                      const QueryParameters& parameters = {});
  std::unique_ptr<QueryResult> Execute(const std::vector<Value>& values,
                                       const QueryParameters& parameters = {});

  static bool AllowsUserVariableFallback(const Identifier& parameter) {
    const auto& name = parameter.GetIdentifierName();
    return !name.empty() && !absl::ascii_isdigit(name.front());
  }

  template<typename Payload>
  static void VerifyParameters(const identifier_map_t<Payload>& given,
                               const identifier_map_t<idx_t>& expected,
                               ClientContext* context = nullptr) {
    std::vector<std::string_view> excess;
    for (const auto& [parameter, _] : given) {
      if (!expected.contains(parameter)) {
        excess.push_back(parameter.GetIdentifierName());
      }
    }
    if (!excess.empty()) {
      absl::c_sort(excess);
      throw InvalidInputException(absl::StrCat(
        "Parameter argument/count mismatch, identifiers of the excess "
        "parameters: ",
        absl::StrJoin(excess, ", ")));
    }
    std::vector<std::pair<idx_t, std::string_view>> missing;
    for (const auto& [parameter, position] : expected) {
      Value variable;
      if (!given.contains(parameter) &&
          !(context && AllowsUserVariableFallback(parameter) &&
            ClientConfig::GetConfig(*context).GetUserVariable(parameter,
                                                              variable))) {
        missing.emplace_back(position, parameter.GetIdentifierName());
      }
    }
    if (!missing.empty()) {
      absl::c_sort(missing);
      throw InvalidInputException(absl::StrCat(
        "Values were not provided for the following parameters: ",
        absl::StrJoin(missing, ", ", [](std::string* out, const auto& entry) {
          absl::StrAppend(out, entry.second);
        })));
    }
  }

 private:
  std::shared_ptr<ClientContext> RequireContext() const;
  std::unique_ptr<SQLStatement> ExecuteWith(
    const std::vector<Value>& values) const;

  std::weak_ptr<ClientContext> _context;
  std::string _name;
  std::shared_ptr<PreparedStatementData> _plan;
  ErrorData _error;
};

}  // namespace duckdb
