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

#include <span>

#include "server/planner/expression/expression.hpp"
#include "server/remote/iceberg/rest/list.hpp"

namespace duckdb {

class IcebergExpression {
 public:
  static rest_api_objects::Term ReferenceExpression(
    std::string_view column_name);
  static std::unique_ptr<rest_api_objects::Expression> LiteralExpression(
    std::string_view type, std::string_view column_name, const Value& value);
  static std::unique_ptr<rest_api_objects::Expression> UnaryExpression(
    std::string_view type, std::string_view column_name);
  static std::unique_ptr<rest_api_objects::Expression> SetExpression(
    std::string_view type, std::string_view column_name,
    std::span<const std::reference_wrapper<const Value>> values);
  static std::unique_ptr<rest_api_objects::Expression> JoinExpressions(
    std::string_view type, std::unique_ptr<rest_api_objects::Expression> left,
    std::unique_ptr<rest_api_objects::Expression> right);
  static std::string_view GetComparisonType(ExpressionType type, bool flip);
  static std::unique_ptr<rest_api_objects::Expression> TryConvertFilter(
    const Expression& expr, std::string_view column_name);
};

}  // namespace duckdb
