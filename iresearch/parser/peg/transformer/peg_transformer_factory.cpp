#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

void AppendKeywords(ParseResult& parse_result, std::string& out) {
  switch (parse_result.type) {
    case ParseResultType::KEYWORD:
      absl::StrAppend(
        &out, out.empty() ? "" : " ",
        absl::AsciiStrToUpper(parse_result.Cast<KeywordParseResult>().keyword));
      return;
    case ParseResultType::CHOICE:
      return AppendKeywords(parse_result.Cast<ChoiceParseResult>().GetResult(),
                            out);
    case ParseResultType::OPTIONAL:
      if (auto& optional = parse_result.Cast<OptionalParseResult>();
          optional.HasResult()) {
        AppendKeywords(optional.GetResult(), out);
      }
      return;
    case ParseResultType::LIST:
      for (auto child : parse_result.Cast<ListParseResult>().GetChildren()) {
        AppendKeywords(child.get(), out);
      }
      return;
    default:
      return;
  }
}

const ParsedExpression& WithoutPlus(const ParsedExpression& expression) {
  if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
    return expression;
  }
  const auto& call = expression.Cast<FunctionExpression>();
  const auto& operands = call.GetArguments();
  if (!call.IsOperator() || call.FunctionName() != "+" ||
      operands.size() != 1) {
    return expression;
  }
  const auto& number = operands.front().GetExpression();
  return number.GetExpressionClass() == ExpressionClass::CONSTANT &&
             !number.Cast<ConstantExpression>()
                .GetLiteral()
                .ToString()
                .starts_with('-')
           ? number
           : expression;
}

}  // namespace

static std::unique_ptr<SQLStatement> ExtractAndTransformStatement(PEGTransformer &transformer,
                                                             const TokenIterator &token_iterator, ParseResult &stmt_pr,
                                                             QueryLocation terminator) {
	auto stmt = transformer.Transform<std::unique_ptr<SQLStatement>>(stmt_pr);
	transformer.RequireNoInto();

	if (!transformer.named_parameter_map.empty()) {
		stmt->named_param_map = transformer.named_parameter_map;
	}
	transformer.Clear();

	// Calculate location and length cleanly
	if (stmt_pr.location.IsValid()) {
		idx_t start = stmt_pr.location.Start();
		idx_t end_index = terminator.IsValid() ? terminator.Start() : token_iterator.EndOffset();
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
	                           &packrat_cache);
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
	QueryLocation terminator;
	if (term_inner.type != ParseResultType::END_OF_INPUT) {
		auto semi_children = term_inner.Cast<RepeatParseResult>().GetChildren();
		if (!semi_children.empty()) {
			terminator = semi_children[0].get().location;
		}
	}

	PEGTransformer transformer(parse_result_allocator.GetArena(), token_iterator, options, grammar);
	auto statement = ExtractAndTransformStatement(transformer, token_iterator, stmt_opt.GetResult(), terminator);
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

void PEGTransformerFactory::ThrowRedundantOptions() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("conflicting or redundant options"));
}

void PEGTransformerFactory::RequireName(std::string_view name) {
  if (name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("zero-length delimited identifier"));
  }
}

std::string PEGTransformerFactory::KeywordsOf(ParseResult& parse_result) {
  std::string keywords;
  AppendKeywords(parse_result, keywords);
  return keywords;
}

ObjectType PEGTransformerFactory::ObjectTypeOf(ParseResult& parse_result) {
  const auto keywords = KeywordsOf(parse_result);
  std::string_view noun = keywords;
  if (noun == "FOREIGN SERVER") {
    return ObjectType::Server;
  }
  absl::ConsumeSuffix(&noun, "S");
  const auto type = magic_enum::enum_cast<ObjectType>(noun);
  SDB_ASSERT(type);
  return *type;
}

QualifiedName PEGTransformerFactory::JoinParts(
  const std::optional<Identifier>& place, std::span<const Identifier> schemas,
  const Identifier& name) {
  std::vector<Identifier> parts;
  parts.reserve(schemas.size() + 2);
  if (place) {
    parts.push_back(*place);
  }
  parts.append_range(schemas);
  parts.push_back(name);
  return QualifiedName::FromParts(std::move(parts));
}

std::string PEGTransformerFactory::ConstantText(
  const ParsedExpression& expression) {
  if (expression.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    const auto& literal = expression.Cast<ConstantExpression>().GetLiteral();
    return literal.IsNull() ? std::string{} : literal.ToValue().ToString();
  }
  if (expression.GetExpressionType() == ExpressionType::COLUMN_REF) {
    return expression.Cast<ColumnRefExpression>()
      .GetColumnName()
      .GetIdentifierName();
  }
  return {};
}

int64_t PEGTransformerFactory::IntegerOf(const ParsedExpression& expression) {
  const auto& constant = WithoutPlus(expression);
  if (constant.GetExpressionClass() != ExpressionClass::CONSTANT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Expected an integer constant instead of ",
                            expression.ToString()));
  }
  const auto& literal = constant.Cast<ConstantExpression>().GetLiteral();
  const auto text =
    literal.kind == LiteralKind::STRING ? literal.text : literal.ToString();
  int64_t value = 0;
  const auto* end = text.data() + text.size();
  const auto [parsed, error] = fast_float::from_chars(text.data(), end, value);
  if (error == std::errc::result_out_of_range) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("value \"", text, "\" is out of range for type bigint"));
  }
  if (error != std::errc{} || parsed != end) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("invalid input syntax for type bigint: \"", text, "\""));
  }
  return value;
}

sdb::catalog::Options PEGTransformerFactory::ValuesOf(
  const ParsedOptions& options) {
  sdb::catalog::Options values;
  for (const auto& [name, expression] : options) {
    values.emplace(name, [&] -> Value {
      if (!expression) {
        return Value::BOOLEAN(true);
      }
      if (expression->GetExpressionClass() == ExpressionClass::CONSTANT) {
        return expression->Cast<ConstantExpression>().GetLiteral().ToValue();
      }
      if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
          !expression->Cast<ColumnRefExpression>().IsQualified()) {
        return Value{ConstantText(*expression)};
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("invalid value for parameter \"", name, "\": \"",
                              expression->ToString(), "\""),
                      ERR_DETAIL("The value has to be a constant."));
    }());
  }
  return values;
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

} // namespace duckdb
