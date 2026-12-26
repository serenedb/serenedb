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

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/operator/logical_command.hpp"

namespace duckdb {

class PhysicalCommand final : public PhysicalOperator {
 public:
  static constexpr auto TYPE = PhysicalOperatorType::COMMAND;

  PhysicalCommand(PhysicalPlan& plan, std::unique_ptr<const Command> command)
    : PhysicalOperator{plan, TYPE, {LogicalType::BOOLEAN}, 1},
      _command{std::move(command)} {}

  std::string GetName() const final { return std::string{_command->Name()}; }

  bool IsSink() const final { return !children.empty(); }
  bool ParallelSink() const final { return !_command->TakesInOrder(); }
  bool SinkOrderDependent() const final { return _command->TakesInOrder(); }
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const final {
    return _command->Begin(context);
  }
  SinkResultType Sink(ExecutionContext&, DataChunk& chunk,
                      OperatorSinkInput& input) const final {
    _command->Take(input.global_state, chunk);
    return SinkResultType::NEED_MORE_INPUT;
  }

  bool IsSource() const final { return true; }
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk&,
                                   OperatorSourceInput&) const final {
    _command->Run(context.client, sink_state.get());
    return SourceResultType::FINISHED;
  }

 private:
  std::unique_ptr<const Command> _command;
};

}  // namespace duckdb
