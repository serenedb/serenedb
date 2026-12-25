#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"

namespace duckdb {

CaseExpression::CaseExpression() : ParsedExpression(ExpressionType::CASE_EXPR, ExpressionClass::CASE) {
}

std::string CaseExpression::ToString() const {
	return ToString<CaseExpression, ParsedExpression>(*this, operand.get());
}

void CaseExpression::Serialize(Serializer &serializer) const {
	ParsedExpression::Serialize(serializer);
	const auto keeps_operand = serializer.ShouldSerialize(StorageVersion::SDB_V1);
	if (operand && !keeps_operand) {
		std::vector<CaseCheck> checks;
		checks.reserve(case_checks.size());
		const auto row_operand = ComparisonExpression::IsRowConstructor(*operand);
		for (auto &check : case_checks) {
			const auto type = row_operand || ComparisonExpression::IsRowConstructor(*check.when_expr)
			                      ? ExpressionType::COMPARE_NOT_DISTINCT_FROM
			                      : ExpressionType::COMPARE_EQUAL;
			checks.push_back({std::make_unique<ComparisonExpression>(type, operand->Copy(), check.when_expr->Copy()),
			                  check.then_expr->Copy()});
		}
		serializer.WritePropertyWithDefault<std::vector<CaseCheck>>(200, "case_checks", checks);
	} else {
		serializer.WritePropertyWithDefault<std::vector<CaseCheck>>(200, "case_checks", case_checks);
	}
	serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(201, "else_expr", else_expr);
	if (keeps_operand) {
		serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(16586, "operand", operand);
	}
}

std::unique_ptr<ParsedExpression> CaseExpression::Deserialize(Deserializer &deserializer) {
	auto result = std::unique_ptr<CaseExpression>(new CaseExpression());
	deserializer.ReadPropertyWithDefault<std::vector<CaseCheck>>(200, "case_checks", result->case_checks);
	deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(201, "else_expr", result->else_expr);
	deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(16586, "operand", result->operand);
	return std::move(result);
}

} // namespace duckdb
