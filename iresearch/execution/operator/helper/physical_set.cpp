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

#include "iresearch/execution/operator/helper/physical_set.hpp"

#include <absl/strings/str_cat.h>

#include <utility>

#include "catalog/session.h"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

PhysicalSet::PhysicalSet(PhysicalPlan& physical_plan, std::string_view name,
                         Value value, SetScope scope,
                         idx_t estimated_cardinality)
  : PhysicalOperator{physical_plan, TYPE, {LogicalType::BOOLEAN},
                     estimated_cardinality},
    _name{physical_plan.ArenaRef().MakeString(name)},
    _value{std::move(value)},
    _scope{scope} {}

SourceResultType PhysicalSet::GetDataInternal(ExecutionContext& context,
                                              DataChunk&,
                                              OperatorSourceInput&) const {
  WarnOutsideTransaction(context.client, _scope, "SET LOCAL");
  Settings::Change(context.client, _name.AsView(), _scope, _value);
  return SourceResultType::FINISHED;
}

void PhysicalSet::WarnOutsideTransaction(ClientContext& context,
                                         SetScope scope,
                                         std::string_view statement) {
  if (scope != SetScope::LOCAL || context.Session().InTransactionBlock()) {
    return;
  }
  const auto message =
    absl::StrCat(statement, " can only be used in transaction blocks");
  if (!context.EmitWarning(message, "NO_ACTIVE_SQL_TRANSACTION")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NO_ACTIVE_SQL_TRANSACTION),
                    ERR_MSG(message));
  }
}

}  // namespace duckdb
