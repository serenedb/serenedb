////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/expression_depth_check.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {
namespace {

using Expressions = std::vector<std::unique_ptr<ParsedExpression>>;

std::unique_ptr<ParsedExpression> TypeNamed(
  std::string_view name, std::optional<Expressions> children = {}) {
  auto type = std::make_unique<TypeExpression>(
    QualifiedName{Identifier{name}},
    children ? std::move(*children) : Expressions{});
  type->reference.builtin = sdb::catalog::Kind::Type;
  return type;
}

int64_t PrecisionOf(std::string_view type, const Expressions& modifiers) {
  const auto refuse = [&](std::string_view reason) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(type, " ", reason));
  };
  if (modifiers.size() > 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(type, " only supports a single modifier"));
  }
  const auto& literal =
    downCast<ConstantExpression>(*modifiers.front()).GetLiteral();
  int64_t precision = 0;
  if (literal.IsNull()) {
    refuse("precision cannot be NULL");
  }
  if (!literal.TryGetInt64(precision)) {
    refuse("precision must be an integral type");
  }
  if (precision > 10) {
    refuse("only supports until nano-second precision (9)");
  }
  if (precision < 0) {
    refuse("precision should be between 0 and 10 (inclusive)");
  }
  return precision;
}

[[noreturn]] void ThrowIntervalRange(DatePartSpecifier from,
                                     DatePartSpecifier to) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(magic_enum::enum_name(from), " TO ",
                          magic_enum::enum_name(to), " is not supported"));
}

}  // namespace

Identifier PEGTransformerFactory::TransformAnalyzeKeyword(
  PEGTransformer& transformer) {
  return Identifier{"analyze"};
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformStatement(
  PEGTransformer& transformer, ParseResult& parse_result) {
  auto statement =
    transformer.Transform<std::unique_ptr<SQLStatement>>(parse_result);
  if (!transformer.named_parameter_map.empty()) {
    statement->named_param_map = transformer.named_parameter_map;
  }
  statement->has_anonymous_parameters = transformer.has_anonymous_parameters;
  return statement;
}

LogicalType PEGTransformerFactory::TransformType(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> type) {
  if (!downCast<TypeExpression>(*type).GetChildren().empty()) {
    ExpressionDepthCheck check;
    check.Verify(*type);
  }
  return UnboundType::Of(std::move(type));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformTypeExpression(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> type,
  const std::optional<std::vector<int64_t>>& bounds) {
  if (bounds) {
    transformer.AddDepth(bounds->size());
    for (const auto size : *bounds) {
      Expressions children;
      children.push_back(std::move(type));
      if (size >= 0) {
        children.push_back(ConstantExpression::Integer(size));
      }
      type = TypeNamed(size < 0 ? "list" : "array", std::move(children));
    }
  }
  return type;
}

int64_t PEGTransformerFactory::TransformArrayKeyword(
  PEGTransformer& transformer) {
  return -1;
}

int64_t PEGTransformerFactory::TransformSquareBracketsArray(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> size) {
  if (!size) {
    return -1;
  }
  const auto& expression = **size;
  int64_t result = 0;
  if (expression.GetExpressionClass() != ExpressionClass::CONSTANT ||
      !downCast<ConstantExpression>(expression)
         .GetLiteral()
         .TryGetInt64(result)) {
    const auto text = ConstantText(expression);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Expected an integer as array bound instead of ",
                            text.empty() ? expression.ToString() : text));
  }
  if (result < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Array size must be greater than 0"));
  }
  return result;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformTimeType(
  PEGTransformer& transformer, const LogicalTypeId& type,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers,
  const std::optional<bool>& time_zone) {
  const bool with_time_zone = time_zone.value_or(false);
  const bool is_time = type == LogicalTypeId::TIME;
  const auto precision =
    modifiers && !modifiers->empty()
      ? PrecisionOf(is_time ? "TIME" : "TIMESTAMP", *modifiers)
      : 6;
  if (is_time) {
    return TypeNamed(with_time_zone   ? "time with time zone"
                     : precision <= 6 ? "time"
                                      : "time_ns");
  }
  return TypeNamed(with_time_zone   ? "timestamp with time zone"
                   : precision == 0 ? "timestamp_s"
                   : precision <= 3 ? "timestamp_ms"
                   : precision <= 6 ? "timestamp"
                                    : "timestamp_ns");
}

bool PEGTransformerFactory::TransformWithRule(PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformWithoutRule(PEGTransformer& transformer) {
  return false;
}

LogicalTypeId PEGTransformerFactory::TransformTimeTypeId(
  PEGTransformer& transformer) {
  return LogicalTypeId::TIME;
}

LogicalTypeId PEGTransformerFactory::TransformTimestampTypeId(
  PEGTransformer& transformer) {
  return LogicalTypeId::TIMESTAMP;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformSimpleNumericType(PEGTransformer& transformer,
                                                  std::string_view name) {
  return TypeNamed(name);
}

std::string PEGTransformerFactory::TransformIntType(
  PEGTransformer& transformer) {
  return "integer";
}

std::string PEGTransformerFactory::TransformIntegerType(
  PEGTransformer& transformer) {
  return "integer";
}

std::string PEGTransformerFactory::TransformSmallintType(
  PEGTransformer& transformer) {
  return "smallint";
}

std::string PEGTransformerFactory::TransformBigintType(
  PEGTransformer& transformer) {
  return "bigint";
}

std::string PEGTransformerFactory::TransformRealType(
  PEGTransformer& transformer) {
  return "real";
}

std::string PEGTransformerFactory::TransformBooleanType(
  PEGTransformer& transformer) {
  return "boolean";
}

std::string PEGTransformerFactory::TransformDoubleType(
  PEGTransformer& transformer) {
  return "double";
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformFloatType(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> precision) {
  Expressions modifiers;
  if (precision) {
    transformer.AddDepth(1);
    modifiers.push_back(std::move(*precision));
  }
  return TypeNamed("float", std::move(modifiers));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDecimalType(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return TypeNamed("decimal", std::move(modifiers));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDecType(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return TypeNamed("decimal", std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformNumericModType(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return TypeNamed("decimal", std::move(modifiers));
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformTypeModifiers(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  if (!modifiers) {
    return {};
  }
  if (absl::c_any_of(*modifiers, [](const auto& modifier) {
        return modifier->GetExpressionClass() != ExpressionClass::CONSTANT;
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Expected a constant as type modifier"));
  }
  return std::move(*modifiers);
}

std::string PEGTransformerFactory::TransformVaryingCharacterType(
  PEGTransformer& transformer) {
  return "varchar";
}

std::string PEGTransformerFactory::TransformFixedCharacterType(
  PEGTransformer& transformer) {
  return "bpchar";
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformCharacterSimpleType(
  PEGTransformer& transformer, std::string_view name,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return TypeNamed(name, std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformQualifiedSimpleType(
  PEGTransformer& transformer, QualifiedName name,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return std::make_unique<TypeExpression>(
    std::move(name), modifiers ? std::move(*modifiers) : Expressions{});
}

QualifiedName PEGTransformerFactory::TransformTypeNameAsQualifiedName(
  PEGTransformer& transformer, Identifier name) {
  return name;
}

QualifiedName PEGTransformerFactory::TransformSchemaReservedTypeName(
  PEGTransformer& transformer, Identifier schema, Identifier name) {
  return QualifiedName::FromParts({std::move(schema), std::move(name)});
}

QualifiedName PEGTransformerFactory::TransformCatalogReservedSchemaTypeName(
  PEGTransformer& transformer, const Identifier& place,
  const std::vector<Identifier>& schemas, const Identifier& name) {
  return JoinParts(place, schemas, name);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformMapType(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> types) {
  return TypeNamed("map", std::move(types));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformTupleType(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<ParsedExpression>> types) {
  return TypeNamed("tuple", std::move(types));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::NestedType(
  std::string_view name,
  child_list_t<std::unique_ptr<ParsedExpression>> members) {
  Expressions types;
  types.reserve(members.size());
  for (auto& [member, type] : members) {
    type->SetAlias(std::move(member));
    types.push_back(std::move(type));
  }
  return TypeNamed(name, std::move(types));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformRowType(
  PEGTransformer& transformer,
  std::optional<child_list_t<std::unique_ptr<ParsedExpression>>> fields) {
  return fields ? NestedType("struct", std::move(*fields))
                : TypeNamed("struct");
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformUnionType(
  PEGTransformer& transformer,
  child_list_t<std::unique_ptr<ParsedExpression>> members) {
  return NestedType("union", std::move(members));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformGeometryType(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> crs) {
  Expressions modifiers;
  if (crs) {
    if ((*crs)->GetExpressionClass() != ExpressionClass::CONSTANT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Expected a constant as type modifier"));
    }
    modifiers.push_back(std::move(*crs));
  }
  return TypeNamed("geometry", std::move(modifiers));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformVariantType(
  PEGTransformer& transformer) {
  return TypeNamed("variant");
}

std::pair<Identifier, std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformColIdType(
  PEGTransformer& transformer, Identifier name,
  std::unique_ptr<ParsedExpression> type) {
  return {std::move(name), std::move(type)};
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformBitType(
  PEGTransformer& transformer, const bool& varying,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  return TypeNamed(!varying    ? "bit"
                   : modifiers ? "bitstring"
                               : "varbit",
                   std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalWithoutSpecifier(
  PEGTransformer& transformer,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> modifiers) {
  if (modifiers && !modifiers->empty()) {
    PrecisionOf("INTERVAL", *modifiers);
  }
  return TypeNamed("interval");
}

DatePartSpecifier PEGTransformerFactory::TransformIntervalToIntervalAsType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return DatePartSpecifier::INVALID;
}

DatePartSpecifier PEGTransformerFactory::TransformIntervalToSeconds(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return DatePartSpecifier::SECOND;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalWithRangeSpecifier(
  PEGTransformer& transformer, const DatePartSpecifier& range) {
  return TypeNamed("interval");
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalWithSimpleSpecifier(
  PEGTransformer& transformer, const DatePartSpecifier& unit) {
  return TypeNamed("interval");
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalOfPreciseSeconds(
  PEGTransformer& transformer, const DatePartSpecifier& seconds,
  std::vector<std::unique_ptr<ParsedExpression>> modifiers) {
  return TransformIntervalWithoutSpecifier(transformer, std::move(modifiers));
}

DatePartSpecifier PEGTransformerFactory::TransformYearKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::YEAR;
}

DatePartSpecifier PEGTransformerFactory::TransformMonthKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::MONTH;
}

DatePartSpecifier PEGTransformerFactory::TransformDayKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::DAY;
}

DatePartSpecifier PEGTransformerFactory::TransformHourKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::HOUR;
}

DatePartSpecifier PEGTransformerFactory::TransformMinuteKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::MINUTE;
}

DatePartSpecifier PEGTransformerFactory::TransformSecondKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::SECOND;
}

DatePartSpecifier PEGTransformerFactory::TransformMillisecondKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::MILLISECONDS;
}

DatePartSpecifier PEGTransformerFactory::TransformMicrosecondKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::MICROSECONDS;
}

DatePartSpecifier PEGTransformerFactory::TransformWeekKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::WEEK;
}

DatePartSpecifier PEGTransformerFactory::TransformQuarterKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::QUARTER;
}

DatePartSpecifier PEGTransformerFactory::TransformDecadeKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::DECADE;
}

DatePartSpecifier PEGTransformerFactory::TransformCenturyKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::CENTURY;
}

DatePartSpecifier PEGTransformerFactory::TransformMillenniumKeyword(
  PEGTransformer& transformer) {
  return DatePartSpecifier::MILLENNIUM;
}

DatePartSpecifier PEGTransformerFactory::TransformYearToMonth(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToHour(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToMinute(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToSecond(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformHourToMinute(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformHourToSecond(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

DatePartSpecifier PEGTransformerFactory::TransformMinuteToSecond(
  PEGTransformer& transformer, const DatePartSpecifier& from,
  const DatePartSpecifier& to) {
  ThrowIntervalRange(from, to);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformNumberLiteral(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ConstantExpression::Number(
    downCast<NumberParseResult>(parse_result).number);
}

std::string PEGTransformerFactory::TransformStringLiteral(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return std::string{downCast<StringLiteralParseResult>(parse_result).result};
}

}  // namespace duckdb
