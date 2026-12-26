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

#include "iresearch/parser/expression_depth_check.hpp"

#include <algorithm>

#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void ExpressionDepthCheck::Verify(const ParsedExpression& expression,
                                  idx_t depth) {
  deepest = std::max(deepest, depth);
  ParsedExpressionIterator::EnumerateChildren(
    expression,
    [&](const ParsedExpression& child) { Verify(child, depth + 1); });
  if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
    Verify(*downCast<SubqueryExpression>(expression).Subquery()->node,
           depth + 1);
  }
}

void ExpressionDepthCheck::Verify(const QueryNode& query, idx_t depth) {
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
    const_cast<QueryNode&>(query),
    [&](std::unique_ptr<ParsedExpression>& child) {
      if (child) {
        Verify(*child, depth);
      }
    });
}

}  // namespace duckdb
