#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/enums/merge_action_type.hpp"
#include "iresearch/common/enums/subquery_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

static std::unique_ptr<SQLStatement> ExtractAndTransformStatement(PEGTransformer &transformer,
                                                             const TokenIterator &token_iterator, ParseResult &stmt_pr,
                                                             optional_idx terminator_offset) {
	auto stmt = transformer.Transform<std::unique_ptr<SQLStatement>>(stmt_pr);

	if (!transformer.named_parameter_map.empty()) {
		stmt->named_param_map = transformer.named_parameter_map;
	}
	if (!transformer.pivot_entries.empty()) {
		stmt = transformer.CreatePivotStatement(std::move(stmt));
		// Unpacking discards the wrapper, so the parts keep their map; the wrapper carries it for introspection.
		stmt->named_param_map = transformer.named_parameter_map;
	}
	transformer.Clear();

	// Calculate location and length cleanly
	if (stmt_pr.location.IsValid()) {
		idx_t start = stmt_pr.location.Start();
		idx_t end_index = terminator_offset.IsValid() ? terminator_offset.GetIndex() : token_iterator.EndOffset();
		stmt->stmt_location = QueryLocation(start, end_index - start);
	}

	return stmt;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformTopLevelStatement(TokenIterator &token_iterator,
                                                                           ParserOptions &options,
                                                                           const CompiledGrammar &grammar,
                                                                           ParseResultAllocator &parse_result_allocator,
                                                                           idx_t &height) {
	if (!token_iterator.Current()) {
		return nullptr;
	}
	std::vector<MatcherSuggestion> suggestions;
	parse_result_allocator.Reset();
	ParserPackratCache packrat_cache(parse_result_allocator.GetArena(), token_iterator.Position(),
	                                 grammar.PackratSlotCount());
	idx_t max_token_index = token_iterator.Position();
	MatchContext match_context(suggestions, parse_result_allocator, max_token_index, MatchMode::BUILD_PARSE_RESULT,
	                           options.identifier_case_mode, &packrat_cache);
	MatchState state(token_iterator, match_context);
	auto match_result = grammar.TopLevelStatementMatcher().MatchParseResult(state);
	match_context.processes.FreeAll();
	if (!match_result.IsSuccess()) {
		// syntax error — surface as a parser exception in the same shape as Transform()
		auto token_stream = token_iterator.ToString();
		idx_t error_token_idx = state.GetMaxTokenIndex();
		if (error_token_idx >= token_iterator.Size()) {
			error_token_idx = token_iterator.Size() - 1;
		}
		// Walk back past the EOI sentinel so the error message names a real token.
		if (error_token_idx > 0 &&
		    (token_iterator.GetToken(error_token_idx).type == TokenType::END_OF_INPUT ||
		     token_iterator.GetToken(error_token_idx).type == TokenType::END_OF_INPUT_AUTOCOMPLETE)) {
			error_token_idx--;
		}
		auto &error_token = token_iterator.GetToken(error_token_idx);
		auto error_message = absl::StrCat("syntax error at or near \"", error_token.text, "\"");
		throw ParserException::SyntaxError(token_stream, error_message,
		                                   QueryLocation(error_token.offset, error_token.text.size()));
	}
	D_ASSERT(match_result.HasParseResult());

	// Advance the caller's cursor past the consumed tokens.
	token_iterator.SetPosition(state.token_iterator);

	// TopLevelStatement <- Statement? (';'+ / EndOfInput)
	//   child 0: Optional<Statement>
	//   child 1: bracket-wrapper list around Choice<';'+ | EndOfInput>
	auto &tls = match_result.GetParseResult()->Cast<ListParseResult>();
	auto &stmt_opt = tls.Child<OptionalParseResult>(0);
	if (!stmt_opt.HasResult()) {
		// separator-only or EOI-only TopLevelStatement — no statement to yield
		return nullptr;
	}
	auto &term_wrapper = tls.Child<ListParseResult>(1);
	auto &term_inner = term_wrapper.Child<ChoiceParseResult>(0).GetResult();
	optional_idx terminator_offset;
	if (term_inner.type != ParseResultType::END_OF_INPUT) {
		auto semi_children = term_inner.Cast<RepeatParseResult>().GetChildren();
		if (!semi_children.empty()) {
			terminator_offset = semi_children[0].get().location.GetOffset();
		}
	}

	PEGTransformer transformer(parse_result_allocator.GetArena(), token_iterator, options, grammar);
	auto statement = ExtractAndTransformStatement(transformer, token_iterator, stmt_opt.GetResult(), terminator_offset);
	height = transformer.StatementHeight();
	return statement;
}

PEGTransformerFactory::PEGTransformerFactory(ParsedGrammar &grammar_p) : grammar(grammar_p) {
	auto generated_ops = GeneratedTransformFrameOps();
	for (idx_t i = 0; i < generated_ops.size(); i++) {
		auto process_info = generated_ops[i].second;
		grammar.SetTransformProcess(
		    generated_ops[i].first,
		    [process_info](PEGTransformer &transformer, ParseResult &parse_result) -> arena_ptr<TransformProcess> {
			    return transformer.MakeProcess<GeneratedTransformProcess>(transformer, TransformInput {parse_result},
			                                                              *process_info);
		    },
		    process_info->collapsible, i);
	}
}

void PEGTransformerFactory::RegisterDefaultTransforms(ParsedGrammar &grammar) {
	PEGTransformerFactory factory(grammar);
}

std::vector<std::reference_wrapper<ParseResult>> PEGTransformerFactory::ExtractParseResultsFromList(ParseResult &parse_result) {
	// List(D) <- D (',' D)* ','?
	std::vector<std::reference_wrapper<ParseResult>> result;
	auto &list_pr = parse_result.Cast<ListParseResult>();
	result.push_back(list_pr.GetChild(0));
	auto &opt_child = list_pr.Child<OptionalParseResult>(1);
	if (opt_child.HasResult()) {
		auto &repeat_result = opt_child.GetResult().Cast<RepeatParseResult>();
		for (auto &child : repeat_result.GetChildren()) {
			auto &list_child = child.get().Cast<ListParseResult>();
			result.push_back(list_child.GetChild(1));
		}
	}
	return result;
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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("QualifiedName cannot be made with an empty input."));
	}
	if (input.size() == 1) {
		return QualifiedName(Identifier(input[0]));
	} else if (input.size() == 2) {
		return QualifiedName({Identifier(input[0])}, Identifier(input[1]));
	} else if (input.size() == 3) {
		return QualifiedName(Identifier(input[0]), Identifier(input[1]), Identifier(input[2]));
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Too many qualifications found - expected [catalog.schema.name] or [schema.name]"));
	}
}

QualifiedColumnName PEGTransformerFactory::StringToQualifiedColumnName(const std::vector<std::string> &input) {
	if (input.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("QualifiedColumnName cannot be made with an empty input."));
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
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
	                ERR_MSG("Expected at most 4 entries (catalog.schema.table.column), but found ", input.size(),
	                        " entries (input: ", absl::StrJoin(input, "."), ")"));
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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported interval post-fix"));
	}
}

LogicalType PEGTransformerFactory::ApplyColumnCollation(const std::optional<LogicalType> &type,
                                                        std::unique_ptr<ParsedExpression> collation) {
	if (!type) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH), ERR_MSG("Specify the VARCHAR type to set a collation"));
	}
	if (!type->IsUnbound()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Expected only unbound types here"));
	}
	auto &expr = UnboundType::GetTypeExpression(*type);
	if (expr->GetExpressionClass() != ExpressionClass::TYPE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Expected a type expression"));
	}
	auto &type_expr = expr->Cast<TypeExpression>();
	if (DefaultTypeGenerator::GetDefaultType(type_expr.GetTypeName()) != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH), ERR_MSG("Only VARCHAR columns can have collations!"));
	}
	std::vector<std::unique_ptr<ParsedExpression>> type_children;
	type_children.push_back(std::move(collation));
	return LogicalType::UNBOUND(std::make_unique<TypeExpression>(Identifier("VARCHAR"), std::move(type_children)));
}

} // namespace duckdb
