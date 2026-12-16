#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/enums/sql_compatibility.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"

#include <absl/strings/match.h>

namespace duckdb {

BindResult ExpressionBinder::BindExpression(CollateExpression &expr, idx_t depth) {
	// first try to bind the child of the cast expression
	auto result = Bind(expr.ChildMutable(), depth);
	if (result.HasError()) {
		return result;
	}
	auto child = std::move(result.expression);
	if (child->HasParameter()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}
	if (child->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH), ERR_MSG("collations are only supported for type varchar"),
		                CURSOR_POS(child->GetQueryLocation()));
	}
	// Validate the collation, but don't use it
	std::unique_ptr<Expression> collation_test = std::make_unique<BoundConstantExpression>(Value(child->GetReturnType()));
	auto &collation = expr.Collation();
	auto collation_type = LogicalType::VARCHAR_COLLATION(collation);
	PushCollation(context, collation_test, collation_type);
	const bool apply_default_collation =
	    (absl::EqualsIgnoreCase(collation, "default") || absl::EqualsIgnoreCase(collation, "pg_catalog.default")) &&
	    Catalog::GetCatalog(context, DatabaseManager::GetDefaultDatabase(context)).Compatibility() ==
	        SqlCompatibility::POSTGRES;
	if (apply_default_collation) {
		if (!StringType::GetCollation(child->GetReturnType()).empty()) {
			child->SetReturnType(LogicalType::VARCHAR_COLLATION(child->GetReturnType(), {}));
		}
		return BindResult(std::move(child));
	}
	child->SetReturnType(LogicalType::VARCHAR_COLLATION(child->GetReturnType(), collation));
	return BindResult(std::move(child));
}

} // namespace duckdb
