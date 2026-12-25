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

#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"

namespace duckdb {

template<typename Statement, typename Visit>
void VisitQuery(Statement& statement, Visit&& visit) {
  switch (statement.type) {
    using enum StatementType;
    case SELECT_STATEMENT:
      visit(statement.template Cast<SelectStatement>().node);
      break;
    case INSERT_STATEMENT:
      visit(statement.template Cast<InsertStatement>().node);
      break;
    case UPDATE_STATEMENT:
      visit(statement.template Cast<UpdateStatement>().node);
      break;
    case DELETE_STATEMENT:
      visit(statement.template Cast<DeleteStatement>().node);
      break;
    case MERGE_INTO_STATEMENT:
      visit(statement.template Cast<MergeIntoStatement>().node);
      break;
    default:
      break;
  }
}

}  // namespace duckdb
