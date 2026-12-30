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

#include "server/parser/tree_delete.hpp"

#include "iresearch/utils/memory/iterative_delete.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/tableref.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

void DeleteTree(Expression* node) noexcept { DeleteNode(node); }

void DeleteTree(LogicalOperator* node) noexcept { DeleteNode(node); }

void DeleteTree(ParsedExpression* node) noexcept { DeleteNode(node); }

void DeleteTree(QueryNode* node) noexcept { DeleteNode(node); }

void DeleteTree(TableRef* node) noexcept { DeleteNode(node); }

}  // namespace duckdb
