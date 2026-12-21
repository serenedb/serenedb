#include "iresearch/parser/peg/ast/sequence_option.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateSequenceStmt(
    PEGTransformer &transformer, const std::optional<bool> &if_not_exists, const QualifiedName &qualified_name,
    std::optional<std::vector<std::pair<std::string, std::unique_ptr<SequenceOption>>>> sequence_option) {
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateSequenceInfo>();
	info->SetQualifiedName(qualified_name);
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	case_insensitive_map_t<std::unique_ptr<SequenceOption>> sequence_options;
	if (sequence_option) {
		for (auto &seq_option : *sequence_option) {
			if (sequence_options.find(seq_option.first) != sequence_options.end()) {
				auto seq_option_capital = absl::AsciiStrToLower(seq_option.first);
				seq_option_capital[0] = absl::ascii_toupper(seq_option_capital[0]);
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG(seq_option_capital, " should be passed at most once"));
			}
			sequence_options.insert(std::move(seq_option));
		}
	}
	bool no_min = false;
	bool no_max = false;
	if (sequence_options.find("nominvalue") != sequence_options.end()) {
		no_min = true;
		sequence_options.erase("nominvalue");
	}
	if (no_min && sequence_options.find("minvalue") != sequence_options.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Minvalue should be passed at most once"));
	}
	if (sequence_options.find("nomaxvalue") != sequence_options.end()) {
		no_max = true;
		sequence_options.erase("nomaxvalue");
	}
	if (no_max && sequence_options.find("maxvalue") != sequence_options.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Maxvalue should be passed at most once"));
	}
	bool has_start_value = false;
	bool min_value_set = false;
	bool max_value_set = false;
	auto type_min = NumericLimits<int64_t>::Minimum();
	auto type_max = NumericLimits<int64_t>::Maximum();
	std::string type_name;
	auto as_type = sequence_options.find("as");
	if (as_type != sequence_options.end()) {
		auto type = irs::utils::downCast<ValueSequenceOption>(std::move(as_type->second))->value.type();
		type_min = Value::MinimumValue(type).GetValue<int64_t>();
		type_max = Value::MaximumValue(type).GetValue<int64_t>();
		type_name = absl::AsciiStrToLower(type.ToString());
		info->max_value = type_max;
		sequence_options.erase(as_type);
	}

	for (auto &option : sequence_options) {
		if (option.first == "increment") {
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			if (seq_val_option->value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("INCREMENT must not be NULL"));
			}
			info->increment = seq_val_option->value.GetValue<int64_t>();
			if (info->increment == 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Increment must not be zero"));
			} else if (info->increment < 0) {
				if (!min_value_set) {
					info->min_value = type_min;
				}
				if (!max_value_set) {
					info->max_value = -1;
				}
			} else {
				if (!max_value_set) {
					info->max_value = type_max;
				}
				if (!min_value_set) {
					info->min_value = 1;
				}
			}
		} else if (option.first == "minvalue") {
			if (no_min) {
				continue;
			}
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			if (seq_val_option->value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("MINVALUE must not be NULL"));
			}
			info->min_value = seq_val_option->value.GetValue<int64_t>();
			min_value_set = true;
		} else if (option.first == "maxvalue") {
			if (no_max) {
				continue;
			}
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			if (seq_val_option->value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("MAXVALUE must not be NULL"));
			}
			info->max_value = seq_val_option->value.GetValue<int64_t>();
			max_value_set = true;
		} else if (option.first == "start") {
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			if (seq_val_option->value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("START value must not be NULL"));
			}
			info->start_value = seq_val_option->value.GetValue<int64_t>();
			has_start_value = true;
		} else if (option.first == "cycle") {
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			info->cycle = seq_val_option->value.GetValue<bool>();
		} else if (option.first == "cache") {
			auto seq_val_option = irs::utils::downCast<ValueSequenceOption>(std::move(option.second));
			auto cache = seq_val_option->value.GetValue<int64_t>();
			if (cache <= 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("CACHE (", cache, ") must be greater than zero"));
			}
			info->cache = static_cast<uint64_t>(cache);
		} else if (option.first == "owned") {
			auto owned_by = irs::utils::downCast<QualifiedSequenceOption>(std::move(option.second));
			auto &owner = owned_by->qualified_name;
			for (auto &part : owner.Path()) {
				if (!part.empty()) {
					info->owned_by.push_back(part);
				}
			}
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Unrecognized option \"", option.first, "\" for CREATE SEQUENCE"));
		}
	}
	if (info->min_value < type_min) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("MINVALUE (", info->min_value, ") is out of range for sequence data type ", type_name));
	}
	if (info->max_value > type_max) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("MAXVALUE (", info->max_value, ") is out of range for sequence data type ", type_name));
	}
	if (!has_start_value) {
		if (info->increment < 0) {
			info->start_value = info->max_value;
		} else {
			info->start_value = info->min_value;
		}
	}
	if (info->max_value <= info->min_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("MINVALUE (", info->min_value, ") must be less than MAXVALUE (", info->max_value, ")"));
	}
	if (info->start_value < info->min_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("START value (", info->start_value, ") cannot be less than MINVALUE (", info->min_value,
		                        ")"));
	}
	if (info->start_value > info->max_value) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("START value (", info->start_value, ") cannot be greater than MAXVALUE (",
		                        info->max_value, ")"));
	}
	result->info = std::move(info);
	return result;
}

std::pair<std::string, std::unique_ptr<SequenceOption>> PEGTransformerFactory::TransformSeqCycle(PEGTransformer &transformer) {
	return std::make_pair("cycle", std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_CYCLE, Value(true)));
}

std::pair<std::string, std::unique_ptr<SequenceOption>> PEGTransformerFactory::TransformSeqNoCycle(PEGTransformer &transformer) {
	return std::make_pair("cycle", std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_CYCLE, Value(false)));
}

std::pair<std::string, std::unique_ptr<SequenceOption>>
PEGTransformerFactory::TransformSeqSetIncrement(PEGTransformer &transformer, const bool &has_result,
                                                std::unique_ptr<ParsedExpression> expression) {
	if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto func_expr = irs::utils::downCast<FunctionExpression>(std::move(expression));
		if (func_expr->FunctionName() != "-") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected a minus function instead of ", SQLQuotedIdentifier::ToString(func_expr->FunctionName())));
		}
		D_ASSERT(!func_expr->GetArguments().empty());
		if (func_expr->GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression as child of minus function"));
		}
		auto &literal = func_expr->GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral();
		if (!literal.IsNumeric()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression as child of minus function"));
		}
		expression = ConstantExpression::FromLiteral(literal.Negate());
	}
	if (expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	auto &const_expr = expression->Cast<ConstantExpression>();
	return std::make_pair("increment",
	                 std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_INC, const_expr.GetLiteral().ToValue()));
}

std::pair<std::string, std::unique_ptr<SequenceOption>>
PEGTransformerFactory::TransformSeqSetMinMax(PEGTransformer &transformer, const std::string &seq_min_or_max,
                                             std::unique_ptr<ParsedExpression> expression) {
	if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto func_expr = irs::utils::downCast<FunctionExpression>(std::move(expression));
		if (func_expr->FunctionName() != "-") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected a minus function instead of ", SQLQuotedIdentifier::ToString(func_expr->FunctionName())));
		}
		D_ASSERT(!func_expr->GetArguments().empty());
		if (func_expr->GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression as child of minus function"));
		}
		auto &literal = func_expr->GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral();
		if (!literal.IsNumeric()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression as child of minus function"));
		}
		expression = ConstantExpression::FromLiteral(literal.Negate());
	}

	if (expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	auto &const_expr = expression->Cast<ConstantExpression>();
	auto seq_info = seq_min_or_max == "minvalue" ? SequenceInfo::SEQ_MIN : SequenceInfo::SEQ_MAX;
	return std::make_pair(seq_min_or_max, std::make_unique<ValueSequenceOption>(seq_info, const_expr.GetLiteral().ToValue()));
}

std::pair<std::string, std::unique_ptr<SequenceOption>> PEGTransformerFactory::TransformSeqNoMinMax(PEGTransformer &transformer,
                                                                                     const std::string &seq_min_or_max) {
	auto seq_info = seq_min_or_max == "minvalue" ? SequenceInfo::SEQ_MIN : SequenceInfo::SEQ_MAX;
	return std::make_pair(absl::StrCat("no", seq_min_or_max), std::make_unique<ValueSequenceOption>(seq_info, true));
}

std::pair<std::string, std::unique_ptr<SequenceOption>>
PEGTransformerFactory::TransformSeqStartWith(PEGTransformer &transformer, const bool &has_result,
                                             std::unique_ptr<ParsedExpression> expression) {
	if (expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	auto &const_expr = expression->Cast<ConstantExpression>();
	return std::make_pair("start",
	                 std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_START, const_expr.GetLiteral().ToValue()));
}

std::pair<std::string, std::unique_ptr<SequenceOption>>
PEGTransformerFactory::TransformSeqCache(PEGTransformer &transformer, std::unique_ptr<ParsedExpression> expression) {
	if (expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	auto &const_expr = expression->Cast<ConstantExpression>();
	return std::make_pair("cache",
	                 std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_CACHE, const_expr.GetLiteral().ToValue()));
}

std::pair<std::string, std::unique_ptr<SequenceOption>> PEGTransformerFactory::TransformSeqAsType(PEGTransformer &transformer,
                                                                                   const LogicalType &parsed_type) {
	const auto type = parsed_type.IsUnbound() ? UnboundType::TryDefaultBind(parsed_type) : parsed_type;
	switch (type.id()) {
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("sequence type must be smallint, integer, or bigint"));
	}
	return std::make_pair("as", std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_MAX, Value(type)));
}

std::pair<std::string, std::unique_ptr<SequenceOption>> PEGTransformerFactory::TransformSeqOwnedBy(PEGTransformer &transformer,
                                                                                    const QualifiedName &seq_owner) {
	return std::make_pair("owned", std::make_unique<QualifiedSequenceOption>(SequenceInfo::SEQ_OWN, seq_owner));
}

QualifiedName PEGTransformerFactory::TransformSeqOwnerNone(PEGTransformer &transformer) {
	return QualifiedName();
}

std::string PEGTransformerFactory::TransformMinValue(PEGTransformer &transformer) {
	return "minvalue";
}

std::string PEGTransformerFactory::TransformMaxValue(PEGTransformer &transformer) {
	return "maxvalue";
}

} // namespace duckdb
