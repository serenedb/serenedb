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
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

struct SettingValue {
  Identifier name;
  Value value;
};

class LogicalSet final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_SET;

  LogicalSet(absl::InlinedVector<SettingValue, 1> values, SetScope scope,
             std::string_view statement)
    : LogicalOperator{TYPE},
      scope{scope},
      values{std::move(values)},
      statement{statement} {}

  bool SupportSerialization() const final { return false; }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }

  SetScope scope;
  absl::InlinedVector<SettingValue, 1> values;
  std::string_view statement;

 protected:
  void ResolveTypes() final { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
