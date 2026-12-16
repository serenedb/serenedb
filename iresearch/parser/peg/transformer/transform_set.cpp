#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/default_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"

namespace duckdb {

namespace {

// PG-compat for serenedb: SET search_path = a, "b,c", cat.s  -> normalize to
// one comma-joined PG-quoted string so ParseList(...) treats each entry as one
// atomic name. Mirrors the original libpg_query path.
unique_ptr<SetStatement> TransformSetSearchPath(const Identifier &name, SetScope scope,
                                                vector<unique_ptr<ParsedExpression>> values) {
	auto make_set = [&](string value) {
		return make_uniq<SetVariableStatement>(name, ConstantExpression::String(std::move(value)), scope);
	};
	auto serialize = [&](ParsedExpression &expr) -> string {
		if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
			// ColumnRefExpression::ToString applies PG quoting so names with
			// commas/dots survive ParseList as one atomic entry.
			return expr.ToString();
		}
		if (expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
			auto &literal = expr.Cast<ConstantExpression>().GetLiteral();
			if (literal.kind == LiteralKind::STRING && !literal.text.empty()) {
				return SQLQuotedIdentifier::ToString(literal.text);
			}
			return literal.ToValue().ToString();
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("SET search_path: expected identifier or string literal"));
	};
	if (values.empty()) {
		return make_set("");
	}
	if (values.size() == 1) {
		auto &expr = *values[0];
		if (expr.GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			return make_uniq<ResetVariableStatement>(name, scope);
		}
		if (expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
		    expr.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING) {
			return make_set(serialize(expr));
		}
		if (expr.GetExpressionType() != ExpressionType::COLUMN_REF) {
			// on top of PG's grammar, DuckDB allows any expression here and evaluates it: pass it on,
			// it produces the same comma-joined form current_setting('search_path') renders
			return make_uniq<SetVariableStatement>(name, std::move(values[0]), scope);
		}
		return make_set(serialize(expr));
	}
	// Multi-arg: comma-join each PG-quoted element.
	string joined;
	for (auto &value : values) {
		absl::StrAppend(&joined, joined.empty() ? "" : ",", serialize(*value));
	}
	return make_set(std::move(joined));
}

} // namespace

unique_ptr<SQLStatement> PEGTransformerFactory::TransformResetStatement(PEGTransformer &transformer,
                                                                        const SettingInfo &reset_target) {
	// PG-compat: RESET LOCAL is handled by PhysicalReset at execution time
	// (rejected outside a transaction with the canonical PG error). The
	// upstream PEG transformer's NotImplemented throw is removed to keep
	// parity with the v2026.05.18 libpg_query path.
	return make_uniq<ResetVariableStatement>(reset_target.name, reset_target.scope);
}

// ResetAliasedSetting <- ('TRANSACTION' 'ISOLATION' 'LEVEL') / ('SESSION' 'AUTHORIZATION') / ('TIME' 'ZONE')
// PG-compat: RESET takes the same multi-word aliases as SHOW. Map each to
// its underlying GUC name; the case-insensitive setting lookup picks up the
// canonical-cased registration (TimeZone) on its own.
SettingInfo PEGTransformerFactory::TransformResetAliasedSetting(PEGTransformer &transformer,
                                                                ParseResult &choice_result) {
	auto &first_kw = choice_result.Cast<ListParseResult>().Child<KeywordParseResult>(0).keyword;

	SettingInfo info;
	if (absl::EqualsIgnoreCase(first_kw, "TRANSACTION")) {
		info.name = "transaction_isolation";
	} else if (absl::EqualsIgnoreCase(first_kw, "SESSION")) {
		info.name = "session_authorization";
	} else {
		info.name = "timezone";
	}
	return info;
}

// ResetAll <- ('LOCAL' 'ALL') / 'ALL'
// PhysicalReset::GetDataInternal dispatches to ResetAll(...) when the
// target name is empty, so emit a SettingInfo with an empty name. The
// LOCAL variant flags scope=LOCAL so PhysicalReset can transaction-bound it.
SettingInfo PEGTransformerFactory::TransformResetAll(PEGTransformer &transformer, ParseResult &parse_result) {
	SettingInfo result;
	result.name = "";
	if (parse_result.type == ParseResultType::LIST) {
		// First alternative: 'LOCAL' 'ALL' keywords.
		result.scope = SetScope::LOCAL;
	}
	return result;
}

// SetTransactionIsolation <- 'TRANSACTION' 'ISOLATION' 'LEVEL' IsolationLevel
// Maps to PG's SET TRANSACTION ISOLATION LEVEL ...; we forward the parsed level
// into serenedb's existing "transaction_isolation" client setting, whose
// SetLocal callback enforces "must be inside a transaction".
unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetTransactionIsolation(PEGTransformer &transformer,
                                                        const TransactionIsolationLevel &isolation_level) {
	return make_uniq<SetVariableStatement>("transaction_isolation",
	                                       ConstantExpression::String(string(magic_enum::enum_name(isolation_level))),
	                                       SetScope::AUTOMATIC);
}

// SetSessionCharacteristics <- 'SESSION' 'CHARACTERISTICS' 'AS' 'TRANSACTION' 'ISOLATION' 'LEVEL' IsolationLevel
// Maps to PG's SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ...;
// forwarded into serenedb's "default_transaction_isolation" setting, which is
// what BEGIN reads as the default for new transactions.
unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetSessionCharacteristics(PEGTransformer &transformer,
                                                          const TransactionIsolationLevel &isolation_level) {
	return make_uniq<SetVariableStatement>("default_transaction_isolation",
	                                       ConstantExpression::String(string(magic_enum::enum_name(isolation_level))),
	                                       SetScope::AUTOMATIC);
}

// SetAssignment <- VariableAssign VariableList
vector<unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformSetAssignment(PEGTransformer &transformer,
                                              vector<unique_ptr<ParsedExpression>> variable_list) {
	return variable_list;
}

Identifier PEGTransformerFactory::TransformSettingPath(PEGTransformer &transformer, const Identifier &setting_name,
                                                       const optional<vector<Identifier>> &dot_identifier) {
	if (!dot_identifier) {
		return setting_name;
	}
	vector<Identifier> path {setting_name};
	path.insert(path.end(), dot_identifier->begin(), dot_identifier->end());
	return Settings::PathName(path);
}

// SetSetting <- SettingScope? SettingName
SettingInfo PEGTransformerFactory::TransformSetSetting(PEGTransformer &transformer,
                                                       const optional<SetScope> &setting_scope,
                                                       const Identifier &setting_name) {
	SettingInfo result;
	result.name = setting_name;
	if (setting_scope) {
		result.scope = *setting_scope;
	}
	return result;
}

// SetStatement <- 'SET' SetAssignmentOrTimeZone
unique_ptr<SQLStatement>
PEGTransformerFactory::TransformSetStatement(PEGTransformer &transformer,
                                             unique_ptr<SetStatement> set_assignment_or_time_zone) {
	return std::move(set_assignment_or_time_zone);
}

// SetSchema <- 'SCHEMA' StringLiteral
unique_ptr<SetStatement> PEGTransformerFactory::TransformSetSchema(PEGTransformer &transformer,
                                                                   const string &string_literal) {
	auto value = ConstantExpression::String(string_literal);
	return make_uniq<SetVariableStatement>("schema", std::move(value), SetScope::AUTOMATIC);
}

// ZoneLocal <- 'LOCAL'
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneLocal(PEGTransformer &transformer) {
	return make_uniq<DefaultExpression>();
}

// ZoneDefault <- 'DEFAULT'
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneDefault(PEGTransformer &transformer) {
	return make_uniq<DefaultExpression>();
}

// ZoneStringLiteral <- StringLiteral
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneStringLiteral(PEGTransformer &transformer,
                                                                               const string &string_literal) {
	return ConstantExpression::String(string_literal);
}

// ZoneIdentifier <- Identifier
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneIdentifier(PEGTransformer &transformer,
                                                                            const Identifier &identifier) {
	return ConstantExpression::String(identifier.GetIdentifierName());
}

// SetTimeZone <- 'TIME' 'ZONE' ZoneValue
unique_ptr<SetStatement> PEGTransformerFactory::TransformSetTimeZone(PEGTransformer &transformer,
                                                                     unique_ptr<ParsedExpression> zone_value) {
	if (zone_value->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return make_uniq<ResetVariableStatement>("timezone", SetScope::AUTOMATIC);
	}
	return make_uniq<SetVariableStatement>("timezone", std::move(zone_value), SetScope::AUTOMATIC);
}

unique_ptr<SetStatement> PEGTransformerFactory::TransformSetRole(PEGTransformer &transformer,
                                                                 const optional<SetScope> &role_scope,
                                                                 unique_ptr<ParsedExpression> role_spec) {
	const auto scope = role_scope ? *role_scope : SetScope::AUTOMATIC;
	if (role_spec->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return make_uniq<ResetVariableStatement>("role", scope);
	}
	return make_uniq<SetVariableStatement>("role", std::move(role_spec), scope);
}

// SetSessionAuthorization <- 'SESSION' 'AUTHORIZATION' RoleSpec
// Routes to the `session_authorization` setting.
unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetSessionAuthorization(PEGTransformer &transformer,
                                                        unique_ptr<ParsedExpression> role_spec) {
	return TransformSetScopedSessionAuthorization(transformer, SetScope::AUTOMATIC, std::move(role_spec));
}

unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetScopedSessionAuthorization(PEGTransformer &transformer, const SetScope &role_scope,
                                                              unique_ptr<ParsedExpression> role_spec) {
	if (role_spec->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return make_uniq<ResetVariableStatement>("session_authorization", role_scope);
	}
	return make_uniq<SetVariableStatement>("session_authorization", std::move(role_spec), role_scope);
}

// SetVariable <- VariableScope Identifier
SettingInfo PEGTransformerFactory::TransformSetVariable(PEGTransformer &transformer, const SetScope &variable_scope,
                                                        const Identifier &identifier) {
	SettingInfo result;
	result.name = identifier;
	result.scope = variable_scope;
	return result;
}

// StandardAssignment <- SetVariableOrSetting SetAssignment
unique_ptr<SetStatement>
PEGTransformerFactory::TransformStandardAssignment(PEGTransformer &transformer,
                                                   const SettingInfo &set_variable_or_setting,
                                                   vector<unique_ptr<ParsedExpression>> set_assignment) {
	// PG-compat: SET LOCAL is enforced at PhysicalSet::SetVariable
	// (transaction-bound). Don't reject at parse time -- that's a regression
	// from the upstream PEG transformer; v2026.05.18's libpg_query path
	// passed the scope through.
	// PG-compat for serenedb: SET search_path accepts comma-separated lists
	// and unquoted/string-literal/DEFAULT shapes. Normalize into a single
	// already-PG-quoted string before producing the SetVariableStatement.
	if (set_variable_or_setting.name == "search_path") {
		return TransformSetSearchPath(set_variable_or_setting.name, set_variable_or_setting.scope,
		                              std::move(set_assignment));
	}
	if (set_assignment.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("SET ", set_variable_or_setting.name.GetIdentifierName(), " takes only one argument"));
	}
	auto value = std::move(set_assignment[0]);
	if (value->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		// SET value cannot be a column reference
		auto &col_ref = value->Cast<ColumnRefExpression>();
		value = ConstantExpression::String(col_ref.GetColumnName().GetIdentifierName());
	} else if (value->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return make_uniq<ResetVariableStatement>(set_variable_or_setting.name, set_variable_or_setting.scope);
	}
	return make_uniq<SetVariableStatement>(set_variable_or_setting.name, std::move(value),
	                                       set_variable_or_setting.scope);
}

// SetValueOn <- 'ON'
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSetValueOn(PEGTransformer &transformer) {
	return ConstantExpression::String("on");
}

// SetValueOff <- 'OFF'
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSetValueOff(PEGTransformer &transformer) {
	return ConstantExpression::String("off");
}

// VariableList <- List(SetValue)
vector<unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformVariableList(PEGTransformer &transformer,
                                             vector<unique_ptr<ParsedExpression>> set_value) {
	return set_value;
}

// VariableScope <- 'VARIABLE'
SetScope PEGTransformerFactory::TransformVariableScope(PEGTransformer &transformer) {
	return SetScope::VARIABLE;
}

// LocalScope <- 'LOCAL'
SetScope PEGTransformerFactory::TransformLocalScope(PEGTransformer &transformer) {
	return SetScope::LOCAL;
}

// SessionScope <- 'SESSION'
SetScope PEGTransformerFactory::TransformSessionScope(PEGTransformer &transformer) {
	return SetScope::SESSION;
}

// GlobalScope <- 'GLOBAL'
SetScope PEGTransformerFactory::TransformGlobalScope(PEGTransformer &transformer) {
	return SetScope::GLOBAL;
}

static unique_ptr<ParsedExpression> TimeZoneFromInterval(const string &literal) {
	interval_t offset;
	if (!Interval::FromString(literal, offset)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
		                ERR_MSG("invalid input syntax for type interval: \"", literal, "\""));
	}
	if (offset.months != 0 || offset.days != 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("invalid interval value for time zone: ", offset.months != 0 ? "month" : "day",
		                        " not allowed"));
	}
	const auto minutes = offset.micros / Interval::MICROS_PER_MINUTE;
	if (minutes <= -Interval::HOURS_PER_DAY * Interval::MINS_PER_HOUR ||
	    minutes >= Interval::HOURS_PER_DAY * Interval::MINS_PER_HOUR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("invalid interval value for time zone: UTC timezone offset is out of range"));
	}
	return ConstantExpression::String(
	    absl::StrCat("GMT", Time::ToUTCOffset(static_cast<int>(minutes / Interval::MINS_PER_HOUR),
	                                          static_cast<int>(minutes % Interval::MINS_PER_HOUR))));
}

// ZoneIntervalWithInterval <- 'INTERVAL' StringLiteral ZoneIntervalField?
unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformZoneIntervalWithInterval(PEGTransformer &transformer, const string &string_literal,
                                                         const optional<DatePartSpecifier> &zone_interval_field) {
	if (zone_interval_field && *zone_interval_field != DatePartSpecifier::INVALID) {
		return TimeZoneFromInterval(absl::StrCat(string_literal, " ", magic_enum::enum_name(*zone_interval_field)));
	}
	return TimeZoneFromInterval(string_literal);
}

// ZoneIntervalWithPrecision <- 'INTERVAL' Parens(NumberLiteral) StringLiteral
unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneIntervalWithPrecision(
    PEGTransformer &transformer, unique_ptr<ParsedExpression> number_literal, const string &string_literal) {
	return TimeZoneFromInterval(string_literal);
}

unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneNumber(PEGTransformer &transformer,
                                                                        const optional<string> &zone_sign,
                                                                        unique_ptr<ParsedExpression> number_literal) {
	if (!zone_sign || *zone_sign == "+") {
		return number_literal;
	}
	return make_uniq<ConstantExpression>(number_literal->Cast<ConstantExpression>().GetLiteral().Negate());
}

} // namespace duckdb
