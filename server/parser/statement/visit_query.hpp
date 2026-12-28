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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/statement_type.hpp"

namespace duckdb {

template<typename Statement, typename Visit>
void VisitQuery(Statement& statement, Visit&& visit) {
  switch (statement.type) {
    using enum StatementType;
    case SELECT_STATEMENT:
      visit(downCast<SelectStatement>(statement).node);
      break;
    case INSERT_STATEMENT:
      visit(downCast<InsertStatement>(statement).node);
      break;
    case UPDATE_STATEMENT:
      visit(downCast<UpdateStatement>(statement).node);
      break;
    case DELETE_STATEMENT:
      visit(downCast<DeleteStatement>(statement).node);
      break;
    case MERGE_INTO_STATEMENT:
      visit(downCast<MergeIntoStatement>(statement).node);
      break;
    default:
      break;
  }
}

}  // namespace duckdb
