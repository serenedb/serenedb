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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {

struct RandomState final : duckdb::FunctionLocalState {
  explicit RandomState(uint64_t seed) { random.SetSeed(seed); }

  duckdb::RandomEngine random;
};

inline std::unique_ptr<duckdb::FunctionLocalState> InitRandomState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData*) {
  auto& random = ConnectionContext::Get(state.GetContext()).random_engine;
  absl::MutexLock guard{random.lock};
  return std::make_unique<RandomState>(random.NextRandomInteger64());
}

}  // namespace sdb::connector
