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

#include "server/parser/statement/discard.hpp"

#include <string_view>

#include "iresearch/runtime/set_scope.hpp"
#include "server/catalog/session.hpp"
#include "server/parser/statement/deallocate.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

void DeallocateAll(ClientContext& context) {
  absl::erase_if(sdb::ConnectionContext::Get(context).prepared_statements,
                 [](const auto& statement) {
                   return !sdb::ConnectionContext::IsPreparedStatementHandle(
                     statement.first);
                 });
}

}  // namespace

BoundStatement Binder::Bind(DeallocateStatement& statement) {
  return BindRun(
    *this, "DEALLOCATE", [name = statement.name](ClientContext& context) {
      if (name.empty()) {
        DeallocateAll(context);
      } else if (sdb::ConnectionContext::Get(context).prepared_statements.erase(
                   name) == 0) {
        sdb::ConnectionContext::ThrowPreparedMissing(name);
      }
    });
}

BoundStatement Binder::Bind(DiscardStatement& statement) {
  return BindRun(
    *this, "DISCARD", [target = statement.target](ClientContext& context) {
      auto& session = sdb::ConnectionContext::Get(context).Session();
      switch (target) {
        case DiscardTarget::ALL:
          sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
            "DISCARD ALL");
          DeallocateAll(context);
          sdb::SessionSettings::ResetAll(context, SetScope::AUTOMATIC, true);
          session.ResetPlace();
          session.Discard(context);
          session.Sequences().Clear();
          sdb::catalog::AdvisoryLocks::Get().ReleaseAll(
            session.Advisory(), sdb::catalog::AdvisoryUntil::Unlocked);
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
