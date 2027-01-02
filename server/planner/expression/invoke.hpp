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

#include <absl/functional/function_ref.h>

#include <memory>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

std::unique_ptr<Expression> BindInvoke(
  ClientContext& context, std::shared_ptr<Expression> body,
  std::vector<Identifier> names,
  std::vector<std::unique_ptr<Expression>> parameters,
  std::vector<std::unique_ptr<Expression>> captures);

std::unique_ptr<Expression> ComputeOnce(
  ClientContext& context, std::unique_ptr<Expression> value,
  absl::FunctionRef<std::unique_ptr<Expression>(const Expression& value)>
    make_body);

}  // namespace duckdb
