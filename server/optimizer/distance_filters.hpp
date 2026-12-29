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

#include <optional>

#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb::optimizer {

struct ShapeDistance {
  static std::optional<ShapeDistance> Of(const duckdb::Expression& expression);

  const duckdb::Expression& first;
  const duckdb::Expression& second;
  const duckdb::Expression* use_spheroid;
  bool on_globe;
  bool is_rounded;
};

void SimplifyDistanceFilters(duckdb::ClientContext& context,
                             duckdb::LogicalOperator& op);

}  // namespace sdb::optimizer
