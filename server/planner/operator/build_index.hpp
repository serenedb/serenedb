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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/oid.hpp"
#include "server/planner/operator/command.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct IndexInput {
  std::vector<sdb::connector::ColumnId> columns;
  uint32_t key_parts = 0;
  LogicalType key_struct = LogicalType::INVALID;
  std::vector<irs::field_id> expressions;
};

class LogicalBuildIndex final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_BUILD_INDEX;

  LogicalBuildIndex(sdb::catalog::Oid index, IndexInput input,
                    std::unique_ptr<LogicalOperator> rows)
    : LogicalOperator{TYPE}, index{index}, input{std::move(input)} {
    children.push_back(std::move(rows));
  }

  std::string GetName() const final {
    return std::string{command ? command->Name() : "BUILD_INDEX"};
  }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }
  bool SupportSerialization() const final { return false; }

  sdb::catalog::Oid index;
  IndexInput input;
  std::unique_ptr<const Command> command;

 private:
  void ResolveTypes() final { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
