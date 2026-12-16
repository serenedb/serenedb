#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/expression_depth_check.hpp"

namespace duckdb {

Identifier PEGTransformerFactory::TransformAnalyzeKeyword(PEGTransformer &transformer) {
	return Identifier("analyze");
}

std::string PEGTransformerFactory::TransformIdentifierOrKeyword(PEGTransformer &transformer, ParseResult &parse_result) {
	if (parse_result.type == ParseResultType::IDENTIFIER) {
		return parse_result.Cast<IdentifierParseResult>().identifier.GetIdentifierName();
	}
	if (parse_result.type == ParseResultType::KEYWORD) {
		return std::string(parse_result.Cast<KeywordParseResult>().keyword);
	}
	if (parse_result.type == ParseResultType::CHOICE) {
		auto &choice_pr = parse_result.Cast<ChoiceParseResult>();
		return TransformIdentifierOrKeyword(transformer, choice_pr.GetResult());
	}
	if (parse_result.type == ParseResultType::LIST) {
		auto &list_pr = parse_result.Cast<ListParseResult>();
		for (auto child : list_pr.GetChildren()) {
			if (child.get().type == ParseResultType::LIST &&
			    child.get().Cast<ListParseResult>().GetChildren().empty()) {
				continue;
			}
			if (child.get().type == ParseResultType::CHOICE) {
				auto &choice_result = child.get().Cast<ChoiceParseResult>().GetResult();
				return TransformIdentifierOrKeyword(transformer, choice_result);
			}
			if (child.get().type == ParseResultType::LIST) {
				return TransformIdentifierOrKeyword(transformer, child.get());
			}
			if (child.get().type == ParseResultType::IDENTIFIER) {
				return child.get().Cast<IdentifierParseResult>().identifier.GetIdentifierName();
			}
			if (child.get().type == ParseResultType::KEYWORD) {
				return std::string(child.get().Cast<KeywordParseResult>().keyword);
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Unexpected IdentifierOrKeyword type encountered ",
			                        ParseResultToString(child.get().type), "."));
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unexpected ParseResult type in identifier transformation."));
}

LogicalType PEGTransformerFactory::TransformType(PEGTransformer &transformer,
                                                 std::unique_ptr<ParsedExpression> type_variations,
                                                 const std::optional<std::vector<int64_t>> &array_bounds) {
	transformer.AddDepth(array_bounds ? array_bounds->size() : 0);
	auto type = std::move(type_variations);
	if (array_bounds) {
		for (auto array_size : *array_bounds) {
			std::vector<std::unique_ptr<ParsedExpression>> children_types;
			children_types.push_back(std::move(type));

			if (array_size < 0) {
				type = std::make_unique<TypeExpression>(Identifier("list"), std::move(children_types));
			} else {
				children_types.push_back(ConstantExpression::Integer(array_size));
				type = std::make_unique<TypeExpression>(Identifier("array"), std::move(children_types));
			}
		}
	}
	if (!type->Cast<TypeExpression>().GetChildren().empty()) {
		ExpressionDepthCheck check;
		check.Verify(*type);
	}
	return LogicalType::UNBOUND(std::move(type));
}

int64_t PEGTransformerFactory::TransformArrayKeyword(PEGTransformer &transformer) {
	return -1;
}

int64_t PEGTransformerFactory::TransformArrayKeywordWithBounds(PEGTransformer &transformer,
                                                               const int64_t &square_brackets_array) {
	return square_brackets_array;
}

int64_t PEGTransformerFactory::TransformSquareBracketsArray(PEGTransformer &transformer,
                                                            std::optional<std::unique_ptr<ParsedExpression>> expression) {
	if (!expression) {
		// Empty array so we return -1 to signify it's a list
		return -1;
	}
	auto &array_size = *expression;
	if (array_size->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected a constant number as array size"));
	}
	auto &const_number = array_size->Cast<ConstantExpression>();
	int64_t number_val;
	if (!const_number.GetLiteral().TryGetInt64(number_val)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Expected an integer as array bound instead of ",
		                        const_number.GetLiteral().ToValue().ToString()));
	}
	if (number_val < 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Array size must be greater than 0"));
	}
	return number_val;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformTimeType(PEGTransformer &transformer, const LogicalTypeId &time_or_timestamp,
                                         std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers,
                                         const std::optional<bool> &time_zone) {
	auto type = time_or_timestamp;
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	if (type_modifiers) {
		modifiers = std::move(*type_modifiers);
	}
	auto with_timezone = time_zone && *time_zone;
	if (type == LogicalTypeId::TIME) {
		if (!modifiers.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Type TIME does not allow any modifiers"));
		}
		if (with_timezone) {
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIME_TZ)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIME)),
		                                 std::vector<std::unique_ptr<ParsedExpression>> {});
	}
	if (type == LogicalTypeId::TIMESTAMP) {
		if (modifiers.empty()) {
			if (with_timezone) {
				return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP_TZ)),
				                                 std::vector<std::unique_ptr<ParsedExpression>> {});
			}
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		if (modifiers.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("TIMESTAMP only supports a single modifier"));
		}
		if (modifiers[0]->GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Expected a constant expression for timestamp precision"));
		}
		auto &precision_literal = modifiers[0]->Cast<ConstantExpression>().GetLiteral();
		if (precision_literal.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("TIMESTAMP precision cannot be NULL"));
		}
		int64_t timestamp_precision;
		if (!precision_literal.TryGetInt64(timestamp_precision)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("syntax error at or near \"", precision_literal.ToString(), "\""));
		}
		if (timestamp_precision > 10) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("TIMESTAMP only supports until nano-second precision (9)"));
		}
		if (timestamp_precision < 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("TIMESTAMP precision should be between 0 and 10 (inclusive)"));
		}
		if (with_timezone) {
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP_TZ)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		if (timestamp_precision == 0) {
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP_S)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		if (timestamp_precision <= 3) {
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP_MS)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		if (timestamp_precision <= 6) {
			// Corresponds to microseconds, which is the default TIMESTAMP
			return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP)),
			                                 std::vector<std::unique_ptr<ParsedExpression>> {});
		}
		return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(LogicalType::TIMESTAMP_NS)),
		                                 std::vector<std::unique_ptr<ParsedExpression>> {});
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unexpected time type encountered"));
}

bool PEGTransformerFactory::TransformTimeZone(PEGTransformer &transformer, const bool &with_or_without) {
	return with_or_without;
}

bool PEGTransformerFactory::TransformWithRule(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformWithoutRule(PEGTransformer &transformer) {
	return false;
}

LogicalTypeId PEGTransformerFactory::TransformTimeTypeId(PEGTransformer &transformer) {
	return LogicalTypeId::TIME;
}

LogicalTypeId PEGTransformerFactory::TransformTimestampTypeId(PEGTransformer &transformer) {
	return LogicalTypeId::TIMESTAMP;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSimpleNumericType(PEGTransformer &transformer,
                                                                               const LogicalTypeId &child) {
	return std::make_unique<TypeExpression>(Identifier(magic_enum::enum_name(child)), std::vector<std::unique_ptr<ParsedExpression>> {});
}

LogicalTypeId PEGTransformerFactory::TransformIntType(PEGTransformer &transformer) {
	return LogicalTypeId::INTEGER;
}

LogicalTypeId PEGTransformerFactory::TransformIntegerType(PEGTransformer &transformer) {
	return LogicalTypeId::INTEGER;
}

LogicalTypeId PEGTransformerFactory::TransformSmallintType(PEGTransformer &transformer) {
	return LogicalTypeId::SMALLINT;
}

LogicalTypeId PEGTransformerFactory::TransformBigintType(PEGTransformer &transformer) {
	return LogicalTypeId::BIGINT;
}

LogicalTypeId PEGTransformerFactory::TransformRealType(PEGTransformer &transformer) {
	return LogicalTypeId::FLOAT;
}

LogicalTypeId PEGTransformerFactory::TransformBooleanType(PEGTransformer &transformer) {
	return LogicalTypeId::BOOLEAN;
}

LogicalTypeId PEGTransformerFactory::TransformDoubleType(PEGTransformer &transformer) {
	return LogicalTypeId::DOUBLE;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformFloatType(PEGTransformer &transformer,
                                          std::optional<std::unique_ptr<ParsedExpression>> number_literal) {
	if (!number_literal) {
		return std::make_unique<TypeExpression>(Identifier("FLOAT"), std::vector<std::unique_ptr<ParsedExpression>> {});
	}
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	modifiers.push_back(std::move(number_literal.value()));
	transformer.AddDepth(1);
	return std::make_unique<TypeExpression>(Identifier("FLOAT"), std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformDecimalType(PEGTransformer &transformer,
                                            std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers) {
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	if (type_modifiers) {
		modifiers = std::move(*type_modifiers);
	}
	return std::make_unique<TypeExpression>(Identifier("DECIMAL"), std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformDecType(PEGTransformer &transformer,
                                        std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers) {
	return TransformDecimalType(transformer, std::move(type_modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformNumericModType(PEGTransformer &transformer,
                                               std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers) {
	return TransformDecimalType(transformer, std::move(type_modifiers));
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformTypeModifiers(PEGTransformer &transformer,
                                              std::optional<std::vector<std::unique_ptr<ParsedExpression>>> expression) {
	if (!expression) {
		return std::vector<std::unique_ptr<ParsedExpression>> {};
	}
	for (auto &expr : *expression) {
		if (expr->GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected a constant as type modifier"));
		}
	}
	return std::move(*expression);
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformCharacterSimpleType(PEGTransformer &transformer,
                                                    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers) {
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	if (type_modifiers) {
		modifiers = std::move(*type_modifiers);
	}
	return std::make_unique<TypeExpression>(Identifier("VARCHAR"), std::move(modifiers));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformQualifiedSimpleType(PEGTransformer &transformer,
                                                    const QualifiedName &qualified_type_name,
                                                    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> type_modifiers) {
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	if (type_modifiers) {
		modifiers = std::move(*type_modifiers);
	}
	return std::make_unique<TypeExpression>(qualified_type_name, std::move(modifiers));
}

QualifiedName PEGTransformerFactory::TransformTypeNameAsQualifiedName(PEGTransformer &transformer,
                                                                      const Identifier &type_name) {
	QualifiedName result(type_name);
	return result;
}

QualifiedName PEGTransformerFactory::TransformSchemaReservedTypeName(PEGTransformer &transformer,
                                                                     const Identifier &schema_qualification,
                                                                     const Identifier &reserved_type_name) {
	QualifiedName result({schema_qualification}, reserved_type_name);
	return result;
}

QualifiedName PEGTransformerFactory::TransformCatalogReservedSchemaTypeName(
    PEGTransformer &transformer, const Identifier &catalog_qualification,
    const std::vector<Identifier> &reserved_schema_qualification, const Identifier &reserved_type_name) {
	std::vector<Identifier> qualification;
	qualification.push_back(catalog_qualification);
	for (auto &schema : reserved_schema_qualification) {
		qualification.push_back(schema);
	}
	return QualifiedName(std::move(qualification), reserved_type_name);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformMapType(PEGTransformer &transformer,
                                                                     const std::optional<std::vector<LogicalType>> &type) {
	std::vector<std::unique_ptr<ParsedExpression>> map_children;
	if (type) {
		for (auto &child_type : *type) {
			map_children.push_back(UnboundType::GetTypeExpression(child_type)->Copy());
		}
	}
	return std::make_unique<TypeExpression>(Identifier("MAP"), std::move(map_children));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformTupleType(PEGTransformer &transformer,
                                                                       const std::vector<LogicalType> &type) {
	std::vector<std::unique_ptr<ParsedExpression>> tuple_children;
	for (auto &child : type) {
		tuple_children.push_back(UnboundType::GetTypeExpression(child)->Copy());
	}
	return std::make_unique<TypeExpression>(Identifier("TUPLE"), std::move(tuple_children));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformRowType(PEGTransformer &transformer,
                                        const std::optional<child_list_t<LogicalType>> &col_id_type_list) {
	std::vector<std::unique_ptr<ParsedExpression>> struct_children;
	if (col_id_type_list) {
		for (auto &child : *col_id_type_list) {
			auto &type_expr = UnboundType::GetTypeExpression(child.second);
			auto new_type_expr = type_expr->Copy();
			new_type_expr->SetAlias(child.first);
			struct_children.push_back(std::move(new_type_expr));
		}
	}
	return std::make_unique<TypeExpression>(Identifier("STRUCT"), std::move(struct_children));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformGeometryType(PEGTransformer &transformer,
                                             std::optional<std::unique_ptr<ParsedExpression>> expression) {
	if (!expression) {
		return std::make_unique<TypeExpression>(Identifier("GEOMETRY"), std::vector<std::unique_ptr<ParsedExpression>> {});
	}
	auto geo_modifier = std::move(*expression);
	std::vector<std::unique_ptr<ParsedExpression>> geo_children;
	if (geo_modifier->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected a constant as type modifier"));
	}
	geo_children.push_back(std::move(geo_modifier));
	return std::make_unique<TypeExpression>(Identifier("GEOMETRY"), std::move(geo_children));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformVariantType(PEGTransformer &transformer) {
	return std::make_unique<TypeExpression>(Identifier("VARIANT"), std::vector<std::unique_ptr<ParsedExpression>> {});
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformUnionType(PEGTransformer &transformer,
                                          const child_list_t<LogicalType> &col_id_type_list) {
	identifier_set_t union_names;
	std::vector<std::unique_ptr<ParsedExpression>> union_children;
	for (auto &colid : col_id_type_list) {
		union_names.insert(colid.first);
		auto &type_expr = UnboundType::GetTypeExpression(colid.second);
		auto new_type_expr = type_expr->Copy();
		new_type_expr->SetAlias(colid.first);
		union_children.push_back(std::move(new_type_expr));
	}
	return std::make_unique<TypeExpression>(Identifier("UNION"), std::move(union_children));
}

child_list_t<LogicalType>
PEGTransformerFactory::TransformColIdTypeList(PEGTransformer &transformer,
                                              const std::vector<std::pair<Identifier, LogicalType>> &col_id_type) {
	return col_id_type;
}

std::pair<Identifier, LogicalType> PEGTransformerFactory::TransformColIdType(PEGTransformer &transformer,
                                                                        const Identifier &col_id,
                                                                        const LogicalType &type) {
	return std::make_pair(Identifier(col_id), type);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformBitType(
    PEGTransformer &transformer, const bool &has_result,
    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> expression) { // NOLINT(performance-unnecessary-value-param)
	std::vector<std::unique_ptr<ParsedExpression>> modifiers;
	if (expression) {
		modifiers = std::move(*expression);
	}
	return std::make_unique<TypeExpression>(Identifier("BIT"), std::move(modifiers));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformIntervalWithoutSpecifier(PEGTransformer &transformer) {
	return std::make_unique<TypeExpression>(Identifier("INTERVAL"), std::vector<std::unique_ptr<ParsedExpression>> {});
}

DatePartSpecifier PEGTransformerFactory::TransformIntervalToIntervalAsType(PEGTransformer &transformer,
                                                                           ParseResult &parse_result) {
	return DatePartSpecifier::INVALID;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalWithRangeSpecifier(PEGTransformer &transformer,
                                                           const DatePartSpecifier &interval_to_interval_as_type) {
	return std::make_unique<TypeExpression>(Identifier("INTERVAL"), std::vector<std::unique_ptr<ParsedExpression>> {});
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformIntervalWithSimpleSpecifier(PEGTransformer &transformer,
                                                            const DatePartSpecifier &interval) {
	return std::make_unique<TypeExpression>(Identifier("INTERVAL"), std::vector<std::unique_ptr<ParsedExpression>> {});
}

DatePartSpecifier PEGTransformerFactory::TransformYearKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::YEAR;
}

DatePartSpecifier PEGTransformerFactory::TransformMonthKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::MONTH;
}

DatePartSpecifier PEGTransformerFactory::TransformDayKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::DAY;
}

DatePartSpecifier PEGTransformerFactory::TransformHourKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::HOUR;
}

DatePartSpecifier PEGTransformerFactory::TransformMinuteKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::MINUTE;
}

DatePartSpecifier PEGTransformerFactory::TransformSecondKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::SECOND;
}

DatePartSpecifier PEGTransformerFactory::TransformMillisecondKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::MILLISECONDS;
}

DatePartSpecifier PEGTransformerFactory::TransformMicrosecondKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::MICROSECONDS;
}

DatePartSpecifier PEGTransformerFactory::TransformWeekKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::WEEK;
}

DatePartSpecifier PEGTransformerFactory::TransformQuarterKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::QUARTER;
}

DatePartSpecifier PEGTransformerFactory::TransformDecadeKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::DECADE;
}

DatePartSpecifier PEGTransformerFactory::TransformCenturyKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::CENTURY;
}

DatePartSpecifier PEGTransformerFactory::TransformMillenniumKeyword(PEGTransformer &transformer) {
	return DatePartSpecifier::MILLENNIUM;
}

static DatePartSpecifier UnsupportedIntervalRange(DatePartSpecifier first_interval, DatePartSpecifier second_interval) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
	                ERR_MSG(magic_enum::enum_name(first_interval), " TO ", magic_enum::enum_name(second_interval),
	                        " is not supported"));
}

DatePartSpecifier PEGTransformerFactory::TransformYearToMonth(PEGTransformer &transformer,
                                                              const DatePartSpecifier &year_keyword,
                                                              const DatePartSpecifier &month_keyword) {
	return UnsupportedIntervalRange(year_keyword, month_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToHour(PEGTransformer &transformer,
                                                            const DatePartSpecifier &day_keyword,
                                                            const DatePartSpecifier &hour_keyword) {
	return UnsupportedIntervalRange(day_keyword, hour_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToMinute(PEGTransformer &transformer,
                                                              const DatePartSpecifier &day_keyword,
                                                              const DatePartSpecifier &minute_keyword) {
	return UnsupportedIntervalRange(day_keyword, minute_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformDayToSecond(PEGTransformer &transformer,
                                                              const DatePartSpecifier &day_keyword,
                                                              const DatePartSpecifier &second_keyword) {
	return UnsupportedIntervalRange(day_keyword, second_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformHourToMinute(PEGTransformer &transformer,
                                                               const DatePartSpecifier &hour_keyword,
                                                               const DatePartSpecifier &minute_keyword) {
	return UnsupportedIntervalRange(hour_keyword, minute_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformHourToSecond(PEGTransformer &transformer,
                                                               const DatePartSpecifier &hour_keyword,
                                                               const DatePartSpecifier &second_keyword) {
	return UnsupportedIntervalRange(hour_keyword, second_keyword);
}

DatePartSpecifier PEGTransformerFactory::TransformMinuteToSecond(PEGTransformer &transformer,
                                                                 const DatePartSpecifier &minute_keyword,
                                                                 const DatePartSpecifier &second_keyword) {
	return UnsupportedIntervalRange(minute_keyword, second_keyword);
}

// NumberLiteral <- < [+-]?[0-9]*([.][0-9]*)? >
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformNumberLiteral(PEGTransformer &transformer,
                                                                           ParseResult &parse_result) {
	auto &literal_pr = parse_result.Cast<NumberParseResult>();
	return ConstantExpression::Number(literal_pr.number);
}

LogicalType PEGTransformerFactory::TransformSetofType(PEGTransformer &transformer, const LogicalType &type) {
	return type;
}

// StringLiteral <- '\'' [^\']* '\''
std::string PEGTransformerFactory::TransformStringLiteral(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &string_literal_pr = parse_result.Cast<StringLiteralParseResult>();
	return std::string(string_literal_pr.result);
}

Identifier PEGTransformerFactory::TransformConstraintName(PEGTransformer &transformer,
                                                          const Identifier &col_id_or_string) {
	return Identifier(col_id_or_string);
}
} // namespace duckdb
