////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "iresearch/spatial/geometry/geometry_local_state.hpp"

#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

GeometryLocalState::GeometryLocalState(ClientContext& context)
  : arena(BufferAllocator::Get(context)), allocator(arena) {}

std::unique_ptr<FunctionLocalState> GeometryLocalState::Init(
  ExpressionState& state, const BoundFunctionExpression&, FunctionData*) {
  return std::make_unique<GeometryLocalState>(state.GetContext());
}

std::unique_ptr<FunctionLocalState> GeometryLocalState::InitCast(
  CastLocalStateParameters& parameters) {
  return std::make_unique<GeometryLocalState>(*parameters.context);
}

GeometryLocalState& GeometryLocalState::ResetAndGet(ExpressionState& state) {
  auto& local_state = downCast<GeometryLocalState>(
    *ExecuteFunctionState::GetFunctionState(state));
  local_state.arena.Reset();
  return local_state;
}

GeometryLocalState& GeometryLocalState::ResetAndGet(
  CastParameters& parameters) {
  auto& local_state = downCast<GeometryLocalState>(*parameters.local_state);
  local_state.arena.Reset();
  return local_state;
}

sgl::geometry* GeometryLocalState::DeserializeToHeap(const string_t& blob) {
  auto* geom = allocator.make<sgl::geometry>();
  Deserialize(blob, *geom);
  return geom;
}

}  // namespace duckdb
