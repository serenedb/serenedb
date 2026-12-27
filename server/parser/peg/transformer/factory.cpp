////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <limits>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {
namespace {

void AppendKeywords(ParseResult& parse_result, std::string& out) {
  switch (parse_result.type) {
    case ParseResultType::KEYWORD:
      absl::StrAppend(&out, out.empty() ? "" : " ",
                      absl::AsciiStrToUpper(
                        downCast<KeywordParseResult>(parse_result).keyword));
      return;
    case ParseResultType::CHOICE:
      return AppendKeywords(
        downCast<ChoiceParseResult>(parse_result).GetResult(), out);
    case ParseResultType::OPTIONAL:
      if (auto& optional = downCast<OptionalParseResult>(parse_result);
          optional.HasResult()) {
        AppendKeywords(optional.GetResult(), out);
      }
      return;
    case ParseResultType::LIST:
      for (auto child : downCast<ListParseResult>(parse_result).GetChildren()) {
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
  const auto& call = downCast<FunctionExpression>(expression);
  const auto& operands = call.GetArguments();
  if (!call.IsOperator() || call.FunctionName() != "+" ||
      operands.size() != 1) {
    return expression;
  }
  const auto& number = operands.front().GetExpression();
  return number.GetExpressionClass() == ExpressionClass::CONSTANT &&
             !downCast<ConstantExpression>(number)
                .GetLiteral()
                .ToString()
                .starts_with('-')
           ? number
           : expression;
}

}  // namespace

void PEGTransformerFactory::RegisterDefaultTransforms(ParsedGrammar& grammar) {
  for (auto& generated : GeneratedTransforms()) {
    grammar.SetTransform(generated.rule_name, generated.transform,
                         generated.collapsible);
  }
}

std::span<std::reference_wrapper<ParseResult>>
PEGTransformerFactory::ExtractParseResultsFromList(ParseResult& parse_result) {
  // List(D) <- D (',' D)* ','?
  return downCast<ListParseResult>(parse_result).GetChildren();
}

ParseResult& PEGTransformerFactory::ExtractResultFromParens(
  ParseResult& parse_result) {
  // Parens(D) <- '(' D ')'
  auto& list_pr = downCast<ListParseResult>(parse_result);
  return list_pr.GetChild(1);
}

bool PEGTransformerFactory::ExpressionIsEmptyStar(
  const ParsedExpression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::STAR) {
    return false;
  }
  auto& star = downCast<StarExpression>(expr);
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
  if (IsMarkedName(name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("a name can't start with U+FFFE or U+FFFF"));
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
    const auto& literal = downCast<ConstantExpression>(expression).GetLiteral();
    return literal.IsNull() ? std::string{} : literal.ToValue().ToString();
  }
  if (expression.GetExpressionType() == ExpressionType::COLUMN_REF) {
    return downCast<ColumnRefExpression>(expression)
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
  const auto& literal = downCast<ConstantExpression>(constant).GetLiteral();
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

idx_t PEGTransformerFactory::QuantifierBound(const ParsedExpression& number) {
  const auto& literal = downCast<ConstantExpression>(number).GetLiteral();
  if (!literal.holds_magnitude ||
      literal.magnitude > std::numeric_limits<int32_t>::max()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("syntax error at or near \"", literal.ToString(), "\""));
  }
  return literal.magnitude;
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
        return downCast<ConstantExpression>(*expression).GetLiteral().ToValue();
      }
      if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
          !downCast<ColumnRefExpression>(*expression).IsQualified()) {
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

LogicalType PEGTransformerFactory::GetIntervalTargetType(
  DatePartSpecifier date_part) {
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

}  // namespace duckdb
