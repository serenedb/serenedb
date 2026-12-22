#pragma once

#include "iresearch/types/value.hpp"
#include "server/planner/binder.hpp"
#include "server/session/client_context.hpp"
#include "server/planner/expression_binder/constant.hpp"

namespace duckdb {

struct IcebergDefault {
	static bool &InterpretStructNullAsEmpty();
};

class IcebergDefaultBinder {
public:
	IcebergDefaultBinder(ClientContext &context);

public:
	Value Evaluate(optional_ptr<const ParsedExpression> expr, const LogicalType &type);

private:
	ClientContext &context;
	std::shared_ptr<Binder> binder;
	ConstantBinder constant_binder;
};

struct IcebergDefaultProjectionResolver {
	static std::unique_ptr<Expression> ResolveDefault(ClientContext &context, const LogicalType &input_type,
	                                             const LogicalType &result_type, ColumnBinding binding,
	                                             const Expression &default_expr);
};

} // namespace duckdb
