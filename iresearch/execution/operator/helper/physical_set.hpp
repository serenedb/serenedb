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

#include <absl/container/inlined_vector.h>

#include <string_view>
#include <utility>

#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/operator/logical_set.hpp"

namespace duckdb {

class PhysicalSet final : public PhysicalOperator {
 public:
  static constexpr auto TYPE = PhysicalOperatorType::SET;

  PhysicalSet(PhysicalPlan& physical_plan,
              absl::InlinedVector<SettingValue, 1> values, SetScope scope,
              std::string_view statement, idx_t estimated_cardinality)
    : PhysicalOperator{physical_plan, TYPE, {LogicalType::BOOLEAN},
                       estimated_cardinality},
      _values{std::move(values)},
      _statement{statement},
      _scope{scope} {}

  bool IsSource() const final { return true; }
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const final;

  static void WarnOutsideTransaction(ClientContext& context, SetScope scope,
                                     std::string_view statement);

 private:
  absl::InlinedVector<SettingValue, 1> _values;
  std::string_view _statement;
  SetScope _scope;
};

}  // namespace duckdb
