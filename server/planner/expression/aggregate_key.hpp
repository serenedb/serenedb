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
#include <span>

#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

inline std::unique_ptr<Expression>* VolatileAggregateKey(
  const BoundAggregateFunction& function,
  std::span<std::unique_ptr<Expression>> arguments) {
  if (arguments.size() < 2 ||
      arguments.size() != function.GetLogicalArguments().size() + 1 ||
      !arguments.front()->IsVolatile()) {
    return nullptr;
  }
  const auto& name = function.GetName();
  return name == ArgMinFun::Name || name == ArgMaxFun::Name ? &arguments[1]
                                                            : &arguments.back();
}

inline std::unique_ptr<Expression> BindAggregateKey(
  ClientContext& context, const BoundAggregateFunction& function,
  const Expression& value) {
  auto key = value.Copy();
  ExpressionBinder::PushCollation(context, key, value.GetReturnType(),
                                  function.GetName() == ApproxTopKFun::Name
                                    ? CollationType::EQUALITY_COLLATIONS
                                    : CollationType::ALL_COLLATIONS);
  return key;
}

}  // namespace duckdb
