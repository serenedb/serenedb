#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/common/type_visitor.hpp"

namespace duckdb {

static void ReplaceTypeFunction(DataChunk &, ExpressionState &, Vector &) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("ReplaceTypeFunction function cannot be executed directly"));
}

static std::unique_ptr<Expression> BindReplaceTypeFunction(FunctionBindExpressionInput &input) {
	const auto &from = input.children[1]->GetReturnType();
	const auto &to = input.children[2]->GetReturnType();
	if (from.id() == LogicalTypeId::UNKNOWN || to.id() == LogicalTypeId::UNKNOWN) {
		// parameters - unknown return type
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}
	if (to.id() == LogicalTypeId::SQLNULL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("replace_type cannot be used to replace type with NULL"));
	}
	const auto return_type = TypeVisitor::VisitReplace(
	    input.children[0]->GetReturnType(), [&from, &to](const LogicalType &type) { return type == from ? to : type; });
	return BoundCastExpression::AddCastToType(input.context, std::move(input.children[0]), return_type);
}

ScalarFunction ReplaceTypeFun::GetFunction() {
	auto fun = ScalarFunction({}, LogicalType::ANY, ReplaceTypeFunction);
	fun.GetSignature()
	    .AddParameter("param", LogicalType::ANY)
	    .AddParameter("type1", LogicalType::ANY)
	    .AddParameter("type2", LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetBindExpressionCallback(BindReplaceTypeFunction);
	return fun;
}

} // namespace duckdb
