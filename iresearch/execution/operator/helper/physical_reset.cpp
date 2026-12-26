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

#include "iresearch/execution/operator/helper/physical_reset.hpp"

#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

PhysicalReset::PhysicalReset(PhysicalPlan& physical_plan,
                             std::string_view name, SetScope scope,
                             std::string_view statement,
                             idx_t estimated_cardinality)
  : PhysicalOperator{physical_plan, TYPE, {LogicalType::BOOLEAN},
                     estimated_cardinality},
    _name{physical_plan.ArenaRef().MakeString(name)},
    _scope{scope},
    _statement{statement} {}

SourceResultType PhysicalReset::GetDataInternal(ExecutionContext& context,
                                                DataChunk&,
                                                OperatorSourceInput&) const {
  auto& client = context.client;
  const auto name = _name.AsView();
  PhysicalSet::WarnOutsideTransaction(client, _scope, _statement);
  if (_scope == SetScope::VARIABLE) {
    client.config.user_variables.erase(name);
  } else if (name.empty()) {
    Settings::ResetAll(client, _scope, false);
  } else {
    Settings::Reset(client, name, _scope);
  }
  return SourceResultType::FINISHED;
}

}  // namespace duckdb
