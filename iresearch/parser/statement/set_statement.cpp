#include "iresearch/parser/statement/set_statement.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/catalog/catalog_search_path.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

SetStatement::SetStatement(Identifier name_p, SetScope scope_p, SetType type_p)
    : SQLStatement(StatementType::SET_STATEMENT), name(std::move(name_p)), scope(scope_p), set_type(type_p) {
}

// Set Variable

SetVariableStatement::SetVariableStatement(Identifier name_p, std::unique_ptr<ParsedExpression> value_p, SetScope scope_p)
    : SetStatement(std::move(name_p), scope_p, SetType::SET), value(std::move(value_p)) {
}

SetVariableStatement::SetVariableStatement(const SetVariableStatement &other)
    : SetStatement(other), value(other.value->Copy()) {
}

std::unique_ptr<SQLStatement> SetVariableStatement::Copy() const {
	return std::unique_ptr<SetVariableStatement>(new SetVariableStatement(*this));
}

static std::string_view ScopePrefix(SetScope scope) {
	switch (scope) {
	case SetScope::AUTOMATIC:
		return "";
	case SetScope::LOCAL:
		return "LOCAL ";
	case SetScope::SESSION:
		return "SESSION ";
	case SetScope::GLOBAL:
		return "GLOBAL ";
	case SetScope::VARIABLE:
		return "VARIABLE ";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("ToString not implemented for SetScope of type: ", magic_enum::enum_name(scope)));
	}
}

static bool IsSearchPathList(const Identifier &name, const ParsedExpression &value) {
	if (name != "search_path" || value.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
		return false;
	}
	auto &literal = value.Cast<ConstantExpression>().GetLiteral();
	return literal.kind == LiteralKind::STRING && !literal.text.empty();
}

std::string SetVariableStatement::ToString() const {
	return absl::StrCat("SET ", ScopePrefix(scope), SQLIdentifier::ToString(name), " TO ",
	                    IsSearchPathList(name, *value)
	                        ? CatalogSearchEntry::ListToString(
	                              CatalogSearchEntry::ParseList(value->Cast<ConstantExpression>().GetLiteral().text))
	                        : value->ToString(),
	                    ";");
}

// Reset Variable

ResetVariableStatement::ResetVariableStatement(Identifier name_p, SetScope scope_p)
    : SetStatement(std::move(name_p), scope_p, SetType::RESET) {
}

std::unique_ptr<SQLStatement> ResetVariableStatement::Copy() const {
	return std::unique_ptr<ResetVariableStatement>(new ResetVariableStatement(*this));
}

std::string ResetVariableStatement::ToString() const {
	return absl::StrCat("RESET ", ScopePrefix(scope), name.empty() ? "ALL" : SQLIdentifier::ToString(name), ";");
}

} // namespace duckdb
