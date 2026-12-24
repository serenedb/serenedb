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

#include <string_view>

#include "catalog/session.h"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/statement/deallocate_statement.hpp"
#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "pg/connection_context.h"

namespace duckdb {
namespace {

void DeallocateAll(ClientContext& context) {
  absl::erase_if(ClientData::Get(context).prepared_statements,
                 [](const auto& statement) {
                   return !ClientContext::IsPreparedStatementHandle(
                     statement.first);
                 });
}

}  // namespace

BoundStatement Binder::Bind(DeallocateStatement& statement) {
  return BindRun(*this, "DEALLOCATE",
                 [name = statement.name](ClientContext& context) {
                   if (name.empty()) {
                     DeallocateAll(context);
                   } else if (ClientData::Get(context)
                                .prepared_statements.erase(name) == 0) {
                     ClientContext::ThrowPreparedMissing(name);
                   }
                 });
}

BoundStatement Binder::Bind(DiscardStatement& statement) {
  return BindRun(
    *this, "DISCARD", [target = statement.target](ClientContext& context) {
      auto& session = context.Session();
      switch (target) {
        case DiscardTarget::ALL:
          sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
            "DISCARD ALL");
          DeallocateAll(context);
          Settings::ResetAll(context, SetScope::AUTOMATIC, true);
          session.ResetPlace();
          session.Discard(context);
          session.Sequences().Clear();
          break;
        case DiscardTarget::PLANS:
          break;
        case DiscardTarget::SEQUENCES:
          session.Sequences().Clear();
          break;
        case DiscardTarget::TEMP:
          session.Discard(context);
          break;
      }
    });
}

}  // namespace duckdb
