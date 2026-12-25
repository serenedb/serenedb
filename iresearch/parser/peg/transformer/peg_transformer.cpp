#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/parser/expression_depth_check.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string_view ParseResult::Name() const {
	if (rule) {
		return rule->name;
	}
	switch (type) {
	case ParseResultType::CHOICE:
		return static_cast<const ChoiceParseResult &>(*this).GetResult().Name();
	case ParseResultType::OPTIONAL: {
		auto &optional = static_cast<const OptionalParseResult &>(*this);
		return optional.HasResult() ? optional.GetResult().Name() : std::string_view();
	}
	default:
		return std::string_view();
	}
}

void ParseResult::ThrowCastError(ParseResultType target) const {
	throw InternalException("Failed to cast parse result of type %s to type %s for rule %s",
	                        ParseResultToString(type), ParseResultToString(target), Name());
}

void ParseResult::ThrowChildIndexError() {
	throw InternalException("Child index out of bounds");
}

std::unique_ptr<ParsedExpression> StringLiteralParseResult::ToExpression() {
	switch (string_type) {
	case SpecialStringCharacter::STANDARD:
	case SpecialStringCharacter::ESCAPE_STRING:
		return ConstantExpression::String(std::string(result));
	case SpecialStringCharacter::NATIONAL_STRING:
		return std::make_unique<CastExpression>(LogicalType::VARCHAR, ConstantExpression::String(std::string(result)));
	case SpecialStringCharacter::HEXADECIMAL_STRING:
		// result contains raw hex digits (e.g. "FF" for X'FF')
		return ConstantExpression::Hex(std::string(result));
	case SpecialStringCharacter::BIT_STRING:
		return ConstantExpression::Bit(std::string(result));
	}
	return ConstantExpression::String(std::string(result));
}

void ParseResult::ThrowEmptyOptionalError() {
	throw InternalException("OptionalParseResult is null");
}

void PEGTransformer::ThrowMissingTransform(const ParseResult &parse_result) {
	throw InternalException("No transform is registered for rule '%s'", parse_result.Name());
}

void PEGTransformer::ThrowUnexpectedResult(const ParseResult &parse_result) {
	throw InternalException("Transformer for rule '%s' returned an unexpected type.", parse_result.Name());
}

#ifdef D_ASSERT_IS_ENABLED
void PEGTransformer::VerifyHeight(const ParseResult &parse_result, ParsedExpression &expr) const {
	DUCKDB_DEBUG_VERIFY_GUARD();
	ExpressionDepthCheck measure;
	measure.Verify(expr);
	if (measure.deepest > height) {
		throw InternalException("Rule %s built an expression %llu levels deep at height %llu", parse_result.Name(),
		                        measure.deepest, height);
	}
}
#endif

void PEGTransformer::ParamTypeCheck(PreparedParamType last_type, PreparedParamType new_type) {
	// Mixing positional/auto-increment and named parameters is not supported
	if (last_type == PreparedParamType::INVALID) {
		return;
	}
	if (last_type == PreparedParamType::NAMED) {
		if (new_type != PreparedParamType::NAMED) {
			throw NotImplementedException("Mixing named and positional parameters is not supported yet");
		}
	}
	if (last_type != PreparedParamType::NAMED) {
		if (new_type == PreparedParamType::NAMED) {
			throw NotImplementedException("Mixing named and positional parameters is not supported yet");
		}
	}
}

bool PEGTransformer::GetParam(const Identifier &identifier, idx_t &index, PreparedParamType type) {
	ParamTypeCheck(last_param_type, type);
	auto entry = named_parameter_map.find(identifier);
	if (entry == named_parameter_map.end()) {
		return false;
	}
	index = entry->second;
	return true;
}

void PEGTransformer::SetParam(const Identifier &identifier, idx_t index, PreparedParamType type) {
	ParamTypeCheck(last_param_type, type);
	last_param_type = type;
	D_ASSERT(!named_parameter_map.count(identifier));
	named_parameter_map[identifier] = index;
}

void PEGTransformer::ClearParameters() {
	prepared_statement_parameter_index = 0;
	last_param_type = PreparedParamType::INVALID;
	named_parameter_map.clear();
	has_anonymous_parameters = false;
}

idx_t PEGTransformer::ParamCount() const {
	return prepared_statement_parameter_index;
}

void PEGTransformer::SetParamCount(idx_t new_count) {
	prepared_statement_parameter_index = new_count;
}

std::unique_ptr<SQLStatement> PEGTransformer::GenerateCreateEnumStmt(std::unique_ptr<CreatePivotEntry> entry) {
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateTypeInfo>();
	info->temporary = true;
	info->internal = false;
	info->SetQualifiedName(QualifiedName(Identifier(std::move(entry->enum_name))));
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;

	// generate the query that will result in the enum creation
	auto select_node = std::move(entry->base);
	if (!entry->subquery) {
		auto columnref = entry->column->Copy();
		auto cast = std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(columnref));
		select_node->select_list.push_back(std::move(cast));

		auto is_not_null =
		    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(entry->column));
		select_node->where_clause = std::move(is_not_null);

		// order by the column
		select_node->modifiers.push_back(std::make_unique<DistinctModifier>());
		auto modifier = std::make_unique<OrderModifier>();
		modifier->orders.emplace_back(OrderType::ASCENDING, OrderByNullType::ORDER_DEFAULT,
		                              ConstantExpression::Integer(1));
		select_node->modifiers.push_back(std::move(modifier));
	} else {
		auto inner = std::make_unique<SelectStatement>();
		inner->node = std::move(entry->subquery);
		select_node->from_table = std::make_unique<SubqueryRef>(std::move(inner));
		select_node->select_list.push_back(std::make_unique<StarExpression>());
	}

	auto select = std::make_unique<SelectStatement>();
	select->node = std::move(select_node);
	info->query = std::move(select);
	info->type = LogicalType::INVALID;

	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformer::CreatePivotStatement(std::unique_ptr<SQLStatement> statement) {
	auto result = std::make_unique<MultiStatement>();
	for (auto &pivot : pivot_entries) {
		if (pivot->has_parameters) {
			throw ParserException(
			    "PIVOT statements with pivot elements extracted from the data cannot have parameters in their source.\n"
			    "In order to use parameters the PIVOT values must be manually specified, e.g.:\n"
			    "PIVOT ... ON %s IN (val1, val2, ...)",
			    pivot->column->ToString());
		}
		auto enum_stmt = GenerateCreateEnumStmt(std::move(pivot));
		enum_stmt->query = enum_stmt->ToString();
		result->statements.push_back(std::move(enum_stmt));
	}
	statement->query = statement->ToString();
	result->written_statement = result->statements.size();
	result->statements.push_back(std::move(statement));
	return std::move(result);
}

void PEGTransformer::PivotEntryCheck(const std::string &type) {
	if (!pivot_entries.empty()) {
		throw ParserException(
		    "PIVOT statements with pivot elements extracted from the data cannot be used in %ss.\nIn order to use "
		    "PIVOT in a %s the PIVOT values must be manually specified, e.g.:\nPIVOT ... ON %s IN (val1, val2, ...)",
		    type, type, pivot_entries[0]->column->ToString());
	}
}

void PEGTransformer::ExtractCTEsRecursive(CommonTableExpressionMap &cte_map) {
	// Traverse the stack from the most recent scope back to the global scope
	// Use reverse iterator if you push new scopes to the back
	for (auto it = stored_cte_map.rbegin(); it != stored_cte_map.rend(); ++it) {
		auto &current_scope = it->get();
		for (auto &entry : current_scope.map) {
			// Check if this CTE name is already in our result map
			if (cte_map.map.find(entry.first) == cte_map.map.end()) {
				auto copy = entry.second->Copy();
				copy->is_pivot_copy = true;
				cte_map.map[entry.first] = std::move(copy);
			}
		}
	}
}

bool PEGTransformer::IsWindowFrameDefault(WindowBoundary start, WindowBoundary end) {
	bool start_is_default = (start == WindowBoundary::UNBOUNDED_PRECEDING);
	bool end_is_default = (end == WindowBoundary::CURRENT_ROW_RANGE);
	return start_is_default && end_is_default;
}

void PEGTransformer::RegisterWindowClause(const Identifier &window_name, const WindowExpression &window) {
	D_ASSERT(named_windows);
	if (named_windows->contains(window_name)) {
		throw ParserException("window %s is already defined", window_name);
	}
	(*named_windows)[window_name] = {irs::utils::downCast<WindowExpression>(window.Copy()), height};
}

std::unique_ptr<WindowExpression> PEGTransformer::GetWindowClause(const Identifier &window_name) {
	if (!named_windows || !named_windows->contains(window_name)) {
		throw ParserException("window %s does not exist", window_name);
	}
	auto &named_window = named_windows->at(window_name);
	height = std::max(height, named_window.height);
	return irs::utils::downCast<WindowExpression>(named_window.window->Copy());
}

} // namespace duckdb
