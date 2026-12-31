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

#include "server/parser/peg/transformer/transformer.hpp"

#include <algorithm>
#include <utility>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/expression_depth_check.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/query_node/select.hpp"

namespace duckdb {

std::string_view ParseResult::Name() const {
  if (rule) {
    return rule->name;
  }
  switch (type) {
    case ParseResultType::CHOICE:
      return static_cast<const ChoiceParseResult&>(*this).GetResult().Name();
    case ParseResultType::OPTIONAL: {
      auto& optional = static_cast<const OptionalParseResult&>(*this);
      return optional.HasResult() ? optional.GetResult().Name()
                                  : std::string_view();
    }
    default:
      return std::string_view();
  }
}

void ParseResult::ThrowChildIndexError() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Child index out of bounds"));
}

std::unique_ptr<ParsedExpression> StringLiteralParseResult::ToExpression() {
  switch (string_type) {
    case SpecialStringCharacter::STANDARD:
    case SpecialStringCharacter::ESCAPE_STRING:
    case SpecialStringCharacter::UNICODE_STRING:
      return ConstantExpression::String(std::string(result));
    case SpecialStringCharacter::NATIONAL_STRING:
      return std::make_unique<CastExpression>(
        LogicalType::VARCHAR, ConstantExpression::String(std::string(result)));
    case SpecialStringCharacter::HEXADECIMAL_STRING:
      // result contains raw hex digits (e.g. "FF" for X'FF')
      return ConstantExpression::Hex(std::string(result));
    case SpecialStringCharacter::BIT_STRING:
      return ConstantExpression::Bit(std::string(result));
  }
  return ConstantExpression::String(std::string(result));
}

void ParseResult::ThrowEmptyOptionalError() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("OptionalParseResult is null"));
}

void PEGTransformer::ThrowMissingTransform(const ParseResult& parse_result) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("No transform is registered for rule '", parse_result.Name(), "'"));
}

void PEGTransformer::ThrowUnexpectedResult(const ParseResult& parse_result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Transformer for rule '", parse_result.Name(),
                          "' returned an unexpected type."));
}

#ifdef DEBUG
void PEGTransformer::VerifyHeight(const ParseResult& parse_result,
                                  ParsedExpression& expr) const {
  DUCKDB_DEBUG_VERIFY_GUARD();
  ExpressionDepthCheck measure;
  measure.VerifyPartial(expr);
  if (measure.deepest > height) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Rule ", parse_result.Name(), " built an expression ",
              measure.deepest, " levels deep at height ", height));
  }
}
#endif

std::unique_ptr<ParsedExpression> PEGTransformer::Parameter(
  Identifier name, idx_t new_index, PreparedParamType type) {
  if (last_param_type != PreparedParamType::INVALID &&
      (last_param_type == PreparedParamType::NAMED) !=
        (type == PreparedParamType::NAMED)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Mixing named and positional parameters is not supported yet"));
  }
  last_param_type = type;
  const auto index =
    named_parameter_map.try_emplace(name, new_index).first->second;
  prepared_statement_parameter_index =
    std::max(prepared_statement_parameter_index, index);
  auto parameter = std::make_unique<ParameterExpression>();
  parameter->IdentifierMutable() = std::move(name);
  return parameter;
}

void PEGTransformer::ClearParameters() {
  prepared_statement_parameter_index = 0;
  last_param_type = PreparedParamType::INVALID;
  named_parameter_map.clear();
  has_anonymous_parameters = false;
}

void PEGTransformer::PivotEntryCheck(std::string_view type) const {
  if (!pivot_on_data.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("PIVOT statements with pivot elements extracted from the data "
              "cannot be used in ",
              type, "s.\nIn order to use PIVOT in a ", type,
              " the PIVOT values must be manually specified, e.g.:\n"
              "PIVOT ... ON ",
              pivot_on_data, " IN (val1, val2, ...)"));
  }
}

std::unique_ptr<CreateTableInfo> PEGTransformer::TakeInto(
  const QueryNode& query) {
  const auto* first = &query;
  while (first->type == QueryNodeType::SET_OPERATION_NODE) {
    first = downCast<SetOperationNode>(*first).children.front().get();
  }
  return first == into_of ? std::move(into) : nullptr;
}

void PEGTransformer::RequireNoInto() const {
  if (into) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("SELECT ... INTO is not allowed here"));
  }
}

bool PEGTransformer::IsWindowFrameDefault(WindowBoundary start,
                                          WindowBoundary end) {
  bool start_is_default = (start == WindowBoundary::UNBOUNDED_PRECEDING);
  bool end_is_default = (end == WindowBoundary::CURRENT_ROW_RANGE);
  return start_is_default && end_is_default;
}

void PEGTransformer::RegisterWindowClause(const Identifier& window_name,
                                          const WindowExpression& window) {
  D_ASSERT(named_windows);
  const auto [entry, is_new] = named_windows->try_emplace(window_name);
  if (!is_new) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WINDOWING_ERROR),
      ERR_MSG("window ", SQLQuotedIdentifier::ToString(window_name),
              " is already defined"));
  }
  entry->second = {downCast<WindowExpression>(window.Copy()), height};
}

std::unique_ptr<WindowExpression> PEGTransformer::GetWindowClause(
  const Identifier& window_name) {
  if (named_windows) {
    if (const auto entry = named_windows->find(window_name);
        entry != named_windows->end()) {
      height = std::max(height, entry->second.height);
      return downCast<WindowExpression>(entry->second.window->Copy());
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("window ", SQLQuotedIdentifier::ToString(window_name),
                          " does not exist"));
}

}  // namespace duckdb
