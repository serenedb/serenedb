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

#include <memory>
#include <string>
#include <utility>

#include "catalog/statement/create.h"
#include "iresearch/common/types.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalBuildIndex final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_BUILD_INDEX;

  LogicalBuildIndex(sdb::catalog::NewObject index,
                    std::unique_ptr<LogicalOperator> rows)
    : LogicalOperator{TYPE}, index{std::move(index)} {
    children.push_back(std::move(rows));
  }

  std::string GetName() const final { return "CREATE_INDEX"; }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }
  bool SupportSerialization() const final { return false; }

  sdb::catalog::NewObject index;

 private:
  void ResolveTypes() final { types.emplace_back(LogicalType::BIGINT); }
};

}  // namespace duckdb
