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
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct SerializedExpression {
  static SerializedExpression Of(const Expression& expression);
  std::unique_ptr<Expression> Read(ClientContext& context) const;

  bool Empty() const noexcept { return bytes.empty(); }
  bool operator==(const SerializedExpression& other) const;

  template<typename H>
  friend H AbslHashValue(H h, const SerializedExpression& expression) {
    return H::combine(std::move(h), expression.bytes);
  }

  std::string bytes;
  std::vector<LogicalType> types;
};

}  // namespace duckdb
