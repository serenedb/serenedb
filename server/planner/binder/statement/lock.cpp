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

#include "server/parser/statement/lock.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kLock = "LOCK TABLE";

void RequireSnapshot(ClientContext& context) {
  const auto& connection = sdb::ConnectionContext::Get(context);
  if (!connection.Session().InTransactionBlock()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
                    ERR_MSG(kLock, " can only be used in transaction blocks"));
  }
  if (connection.Transaction().GetIsolation() !=
      sdb::catalog::Isolation::RepeatableRead) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(kLock, " is supported only in REPEATABLE READ transactions"));
  }
}

}  // namespace

BoundStatement Binder::Bind(LockStatement& statement) {
  using sdb::catalog::Kind;
  for (const auto& name : statement.relations) {
    const ObjectName written{name};
    const auto found = FindTarget(*this, {
                                           .type = ObjectType::Table,
                                           .any_relation = true,
                                           .name = written,
                                           .use = sdb::catalog::AclMode::Select,
                                         });
    if (found.server) {
      sdb::catalog::ThrowRemoteCannot(*found.server, "lock a table");
    }
    const auto& header = found.object->header;
    if (header.kind != Kind::Table && header.kind != Kind::View &&
        header.kind != Kind::SystemTable) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("cannot lock relation \"", header.name, "\""),
                      ERR_DETAIL(sdb::catalog::NotSupportedFor(header.kind)));
    }
  }
  return BindRun(*this, kLock, RequireSnapshot);
}

}  // namespace duckdb
