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

#include "server/catalog/sdb/functions/stack_trace.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/app/thread_stacks.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::connector {
namespace {

constexpr char kSdbStackTrace[] = "sdb_stack_trace";

struct StackTraceState final : duckdb::GlobalTableFunctionState {
  std::vector<ThreadStack> stacks;
  size_t offset = 0;
};

std::unique_ptr<duckdb::FunctionData> StackTraceBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto add = [&](std::string_view name, duckdb::LogicalType type) {
    names.emplace_back(name);
    return_types.emplace_back(std::move(type));
  };
  add("tid", duckdb::LogicalType::INTEGER);
  add("thread_name", duckdb::LogicalType::VARCHAR);
  add("frames", duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT));
  add("symbols", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR));
  return nullptr;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> StackTraceInit(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto result = std::make_unique<StackTraceState>();
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    result->stacks = CollectStacks(
      context,
      std::chrono::milliseconds{
        duckdb::Settings::Get<duckdb::SdbStackTraceTimeoutSetting>(context)});
  }
  context.InterruptCheck();
  return result;
}

void StackTraceExecute(duckdb::ClientContext& context,
                       duckdb::TableFunctionInput& input,
                       duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<StackTraceState>(*input.global_state);
  const auto count =
    std::min<size_t>(state.stacks.size() - state.offset, STANDARD_VECTOR_SIZE);
  auto tids = duckdb::FlatVector::Writer<int32_t>(output.data[0], count);
  auto names =
    duckdb::FlatVector::Writer<duckdb::string_t>(output.data[1], count);
  auto frames = duckdb::FlatVector::Writer<duckdb::VectorListType<int64_t>>(
    output.data[2], count);
  auto symbols =
    duckdb::FlatVector::Writer<duckdb::VectorListType<duckdb::string_t>>(
      output.data[3], count);
  for (const auto& stack :
       std::span{state.stacks}.subspan(state.offset, count)) {
    tids.WriteValue(stack.tid);
    names.WriteValue(duckdb::string_t{stack.name});
    size_t i = 0;
    for (auto& frame : frames.WriteList(stack.frames.size())) {
      frame.WriteValue(static_cast<int64_t>(stack.frames[i++]));
    }
    symbols.WriteNull();
  }
  state.offset += count;
  output.CheckCardinality(count);
}

}  // namespace

void RegisterStackTraceFunction(duckdb::BuiltinFunctions& loader) {
  duckdb::TableFunction function{
    kSdbStackTrace, {}, StackTraceExecute, StackTraceBind, StackTraceInit};
  function.required_capability = duckdb::RoleCapability::Superuser;
  loader.AddFunction(std::move(function));
}

}  // namespace sdb::connector
