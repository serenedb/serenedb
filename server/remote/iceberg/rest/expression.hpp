
#pragma once

#include "server/planner/expression/expression.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {

class IcebergExpression {
public:
	static rest_api_objects::Term ReferenceExpression(const std::string &column_name);
	static std::unique_ptr<rest_api_objects::Expression> LiteralExpression(const std::string &type, const std::string &column_name,
	                                                                  const Value &value);
	static std::unique_ptr<rest_api_objects::Expression> UnaryExpression(const std::string &type, const std::string &column_name);
	static std::unique_ptr<rest_api_objects::Expression> SetExpression(const std::string &type, const std::string &column_name,
	                                                              const std::vector<std::reference_wrapper<const Value>> &values);
	static std::unique_ptr<rest_api_objects::Expression> AndExpression(std::unique_ptr<rest_api_objects::Expression> left,
	                                                              std::unique_ptr<rest_api_objects::Expression> right);
	static std::optional<std::string> GetComparisonType(ExpressionType type, bool flip);
	static std::unique_ptr<rest_api_objects::Expression> TryConvertFilter(const Expression &expr, const std::string &column_name);
};

} // namespace duckdb
