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
#include <string_view>
#include <utility>

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class Command {
 public:
  virtual ~Command() = default;

  virtual std::string_view Name() const noexcept = 0;
  virtual bool TakesInOrder() const noexcept { return true; }
  virtual std::unique_ptr<GlobalSinkState> Begin(ClientContext&) const {
    return std::make_unique<GlobalSinkState>();
  }
  virtual void Take(GlobalSinkState&, DataChunk&) const {}
  virtual void Run(ClientContext& context, GlobalSinkState* taken) const = 0;
};

class LogicalCommand final : public LogicalOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_COMMAND;

  explicit LogicalCommand(std::unique_ptr<const Command> command)
    : LogicalOperator{TYPE}, command{std::move(command)} {}
  LogicalCommand(std::unique_ptr<const Command> command,
                 std::unique_ptr<LogicalOperator> rows)
    : LogicalCommand{std::move(command)} {
    children.push_back(std::move(rows));
  }

  std::string GetName() const final { return std::string{command->Name()}; }
  idx_t EstimateCardinality(ClientContext&) final { return 1; }
  bool RequireOptimizer() const final { return !children.empty(); }
  bool SupportSerialization() const final { return false; }

  std::unique_ptr<const Command> command;

 private:
  void ResolveTypes() final { types.emplace_back(LogicalType::BOOLEAN); }
};

}  // namespace duckdb
