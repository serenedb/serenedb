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

#include "server/execution/command/set.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "server/catalog/session.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

SourceResultType PhysicalSet::GetDataInternal(ExecutionContext& context,
                                              DataChunk&,
                                              OperatorSourceInput&) const {
  WarnOutsideTransaction(context.client, _scope, _statement);
  for (const auto& [name, value] : _values) {
    sdb::SessionSettings::Change(context.client, name.GetIdentifierName(),
                                 _scope, value);
  }
  return SourceResultType::FINISHED;
}

void PhysicalSet::WarnOutsideTransaction(ClientContext& context, SetScope scope,
                                         std::string_view statement) {
  if (scope == SetScope::LOCAL &&
      !sdb::ConnectionContext::Get(context).Session().InTransactionBlock()) {
    context.WarnUser(
      absl::StrCat(statement, " can only be used in transaction blocks"),
      ERRCODE_NO_ACTIVE_SQL_TRANSACTION);
  }
}

}  // namespace duckdb
