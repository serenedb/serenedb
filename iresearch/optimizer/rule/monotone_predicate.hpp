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

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

class MonotonePredicateRule final : public Rule {
 public:
  using zone_transitions_t = bool (*)(ClientContext& context,
                                      const std::vector<std::string>& zones,
                                      int64_t from, int64_t to,
                                      std::vector<int64_t>& transitions);

  constexpr MonotonePredicateRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

  static zone_transitions_t zone_transitions;

 private:
  static constexpr ExpressionType kTypes[] = {
    ExpressionType::COMPARE_EQUAL,
    ExpressionType::COMPARE_NOTEQUAL,
    ExpressionType::COMPARE_LESSTHAN,
    ExpressionType::COMPARE_GREATERTHAN,
    ExpressionType::COMPARE_LESSTHANOREQUALTO,
    ExpressionType::COMPARE_GREATERTHANOREQUALTO,
    ExpressionType::COMPARE_DISTINCT_FROM,
    ExpressionType::COMPARE_NOT_DISTINCT_FROM,
    ExpressionType::COMPARE_BETWEEN,
    ExpressionType::COMPARE_IN,
    ExpressionType::CONJUNCTION_AND,
    ExpressionType::CONJUNCTION_OR};
  static constexpr ExpressionPattern kPattern{
    .classes =
      Classes(ExpressionClass::BOUND_FUNCTION, ExpressionClass::BOUND_OPERATOR,
              ExpressionClass::BOUND_CONJUNCTION),
    .types = kTypes,
  };
};

}  // namespace duckdb
