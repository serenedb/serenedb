#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/common/enums/subquery_type.hpp"
#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

void PEGTransformerFactory::RegisterDefaultTransforms(ParsedGrammar &grammar) {
	for (auto &generated : GeneratedTransforms()) {
		grammar.SetTransform(generated.rule_name, generated.transform, generated.collapsible);
	}
}

std::span<std::reference_wrapper<ParseResult>> PEGTransformerFactory::ExtractParseResultsFromList(ParseResult &parse_result) {
	// List(D) <- D (',' D)* ','?
	return parse_result.Cast<ListParseResult>().GetChildren();
}

ParseResult &PEGTransformerFactory::ExtractResultFromParens(ParseResult &parse_result) {
	// Parens(D) <- '(' D ')'
	auto &list_pr = parse_result.Cast<ListParseResult>();
	return list_pr.GetChild(1);
}

bool PEGTransformerFactory::ExpressionIsEmptyStar(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::STAR) {
		return false;
	}
	auto &star = expr.Cast<StarExpression>();
	if (star.IsColumns() || star.Expression()) {
		return false;
	}
	if (!star.ExcludeList().empty()) {
		return false;
	}
	if (!star.ReplaceList().empty()) {
		return false;
	}
	if (!star.RenameList().empty()) {
		return false;
	}
	return true;
}

QualifiedName PEGTransformerFactory::StringToQualifiedName(std::span<const std::string> input) {
	if (input.empty()) {
		throw InternalException("QualifiedName cannot be made with an empty input.");
	}
	std::vector<Identifier> path;
	path.reserve(input.size());
	for (auto &part : input) {
		path.emplace_back(part);
	}
	return QualifiedName::FromPath(std::move(path));
}

QualifiedName PEGTransformerFactory::QualifyName(const Identifier &catalog, std::span<const Identifier> schemas,
                                                 const Identifier &name) {
	std::vector<Identifier> path;
	path.reserve(schemas.size() + 2);
	path.push_back(catalog);
	path.insert(path.end(), schemas.begin(), schemas.end());
	path.push_back(name);
	return QualifiedName::FromPath(std::move(path));
}

QualifiedColumnName PEGTransformerFactory::StringToQualifiedColumnName(const std::vector<std::string> &input) {
	if (input.empty()) {
		throw InternalException("QualifiedColumnName cannot be made with an empty input.");
	}
	auto identifiers = StringsToIdentifiers(input);
	if (identifiers.size() == 1) {
		return QualifiedColumnName(std::move(identifiers[0]));
	} else if (identifiers.size() == 2) {
		return QualifiedColumnName(std::move(identifiers[0]), std::move(identifiers[1]));
	} else if (identifiers.size() == 3) {
		QualifiedColumnName result;
		result.schema = std::move(identifiers[0]);
		result.table = std::move(identifiers[1]);
		result.column = std::move(identifiers[2]);
		return result;
	} else if (identifiers.size() == 4) {
		QualifiedColumnName result;
		result.catalog = std::move(identifiers[0]);
		result.schema = std::move(identifiers[1]);
		result.table = std::move(identifiers[2]);
		result.column = std::move(identifiers[3]);
		return result;
	}
	throw ParserException("Expected at most 4 entries (catalog.schema.table.column), but found %zu entries (input: %s)",
	                      input.size(), absl::StrJoin(input, "."));
}

LogicalType PEGTransformerFactory::GetIntervalTargetType(DatePartSpecifier date_part) {
	switch (date_part) {
	case DatePartSpecifier::YEAR:
	case DatePartSpecifier::MONTH:
	case DatePartSpecifier::DAY:
	case DatePartSpecifier::WEEK:
	case DatePartSpecifier::QUARTER:
	case DatePartSpecifier::DECADE:
	case DatePartSpecifier::CENTURY:
	case DatePartSpecifier::MILLENNIUM:
		return LogicalType::INTEGER;
	case DatePartSpecifier::HOUR:
	case DatePartSpecifier::MINUTE:
	case DatePartSpecifier::MICROSECONDS:
		return LogicalType::BIGINT;
	case DatePartSpecifier::MILLISECONDS:
	case DatePartSpecifier::SECOND:
		return LogicalType::DOUBLE;
	default:
		throw InternalException("Unsupported interval post-fix");
	}
}

LogicalType PEGTransformerFactory::ApplyColumnCollation(const std::optional<LogicalType> &type,
                                                        std::unique_ptr<ParsedExpression> collation) {
	if (!type) {
		throw ParserException("Specify the VARCHAR type to set a collation");
	}
	if (!type->IsUnbound()) {
		throw InternalException("Expected only unbound types here");
	}
	auto &expr = UnboundType::GetTypeExpression(*type);
	if (expr->GetExpressionClass() != ExpressionClass::TYPE) {
		throw InternalException("Expected a type expression");
	}
	auto &type_expr = expr->Cast<TypeExpression>();
	if (DefaultTypeGenerator::GetDefaultType(type_expr.GetTypeName()) != LogicalTypeId::VARCHAR) {
		throw ParserException("Only VARCHAR columns can have collations!");
	}
	std::vector<std::unique_ptr<ParsedExpression>> type_children;
	type_children.push_back(std::move(collation));
	return LogicalType::UNBOUND(std::make_unique<TypeExpression>(Identifier("VARCHAR"), std::move(type_children)));
}

} // namespace duckdb
