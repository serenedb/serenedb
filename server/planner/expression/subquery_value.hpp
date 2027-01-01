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

#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct SubqueryValue {
  using table_set_t = irs::containers::FlatHashSet<TableIndex>;

  static constexpr const char* NAME = "__internal_subquery_value";

  static bool IsValue(const Expression& expr);
  static std::unique_ptr<Expression> Wrap(std::unique_ptr<Expression> expr);
  static std::unique_ptr<Expression> Unwrap(Expression& expr);
  static void Visit(const Expression& expr,
                    absl::FunctionRef<void(const Expression& value)> callback);
  static bool CanThrow(const Expression& expr);
  static bool ReadsSeveralTables(const Expression& expr,
                                 const table_set_t& subqueries);
};

}  // namespace duckdb
