////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/planner/bound_parameter_data.hpp"

namespace duckdb {

class ParameterExpression;
class BoundParameterExpression;

using bound_parameter_map_t =
  identifier_map_t<std::shared_ptr<BoundParameterData>>;

struct BoundParameterMap {
  const identifier_map_t<BoundParameterData>& arguments;
  const identifier_map_t<LogicalType>& hints;
  bound_parameter_map_t bindings;
  bool rebind = false;
  bool assumes_result_types = false;

  LogicalType GetReturnType(const Identifier& identifier) const;
  LogicalType Hint(const Identifier& identifier) const;
  std::unique_ptr<BoundParameterExpression> BindParameterExpression(
    ParameterExpression& expr);
};

}  // namespace duckdb
