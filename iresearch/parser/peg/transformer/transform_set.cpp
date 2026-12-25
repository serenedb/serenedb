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
std::unique_ptr<SetStatement> TransformSetSearchPath(const Identifier &name, SetScope scope,
                                                std::vector<std::unique_ptr<ParsedExpression>> values) {
	auto make_set = [&](std::string value) {
		return std::make_unique<SetVariableStatement>(name, ConstantExpression::String(std::move(value)), scope);
	};
	auto serialize = [&](ParsedExpression &expr) -> std::string {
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
		throw ParserException("SET search_path: expected identifier or string literal");
	};
	if (values.empty()) {
		return make_set("");
	}
	if (values.size() == 1) {
		auto &expr = *values[0];
		if (expr.GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			return std::make_unique<ResetVariableStatement>(name, scope);
		}
		if (expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
		    expr.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING) {
			return make_set(serialize(expr));
		}
		if (expr.GetExpressionType() != ExpressionType::COLUMN_REF) {
			// on top of PG's grammar, DuckDB allows any expression here and evaluates it: pass it on,
			// it produces the same comma-joined form current_setting('search_path') renders
			return std::make_unique<SetVariableStatement>(name, std::move(values[0]), scope);
		}
		return make_set(serialize(expr));
	}
	// Multi-arg: comma-join each PG-quoted element.
	std::string joined;
	for (auto &value : values) {
		absl::StrAppend(&joined, joined.empty() ? "" : ",", serialize(*value));
	}
	return make_set(std::move(joined));
}

} // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformResetStatement(PEGTransformer &transformer,
                                                                        const SettingInfo &reset_target) {
	// PG-compat: RESET LOCAL is handled by PhysicalReset at execution time
	// (rejected outside a transaction with the canonical PG error). The
	// upstream PEG transformer's NotImplemented throw is removed to keep
	// parity with the v2026.05.18 libpg_query path.
	return std::make_unique<ResetVariableStatement>(reset_target.name, reset_target.scope);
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
std::unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetTransactionIsolation(PEGTransformer &transformer,
                                                        const TransactionIsolationLevel &isolation_level) {
	return std::make_unique<SetVariableStatement>("transaction_isolation",
	                                       ConstantExpression::String(std::string(magic_enum::enum_name(isolation_level))),
	                                       SetScope::AUTOMATIC);
}

// SetSessionCharacteristics <- 'SESSION' 'CHARACTERISTICS' 'AS' 'TRANSACTION' 'ISOLATION' 'LEVEL' IsolationLevel
// Maps to PG's SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL ...;
// forwarded into serenedb's "default_transaction_isolation" setting, which is
// what BEGIN reads as the default for new transactions.
std::unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetSessionCharacteristics(PEGTransformer &transformer,
                                                          const TransactionIsolationLevel &isolation_level) {
	return std::make_unique<SetVariableStatement>("default_transaction_isolation",
	                                       ConstantExpression::String(std::string(magic_enum::enum_name(isolation_level))),
	                                       SetScope::AUTOMATIC);
}

// SetAssignment <- VariableAssign VariableList
std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformSetAssignment(PEGTransformer &transformer,
                                              std::vector<std::unique_ptr<ParsedExpression>> variable_list) {
	return variable_list;
}

Identifier PEGTransformerFactory::TransformSettingPath(PEGTransformer &transformer, const Identifier &setting_name,
                                                       const std::optional<std::vector<Identifier>> &dot_identifier) {
	if (!dot_identifier) {
		return setting_name;
	}
	std::vector<Identifier> path {setting_name};
	path.insert(path.end(), dot_identifier->begin(), dot_identifier->end());
	return Settings::PathName(path);
}

// SetSetting <- SettingScope? SettingName
SettingInfo PEGTransformerFactory::TransformSetSetting(PEGTransformer &transformer,
                                                       const std::optional<SetScope> &setting_scope,
                                                       const Identifier &setting_name) {
	SettingInfo result;
	result.name = setting_name;
	if (setting_scope) {
		result.scope = *setting_scope;
	}
	return result;
}

// SetStatement <- 'SET' SetAssignmentOrTimeZone
std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformSetStatement(PEGTransformer &transformer,
                                             std::unique_ptr<SetStatement> set_assignment_or_time_zone) {
	return std::move(set_assignment_or_time_zone);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformVariableAssignment(
    PEGTransformer &transformer, const Identifier &identifier, std::unique_ptr<ParsedExpression> expression) {
	return std::make_unique<SetVariableStatement>(identifier, std::move(expression), SetScope::VARIABLE);
}

std::unique_ptr<SetStatement> PEGTransformerFactory::TransformSetSchema(PEGTransformer &transformer,
                                                                   const std::optional<SetScope> &setting_scope,
                                                                   const std::string &string_literal) {
	auto value = ConstantExpression::String(string_literal);
	return std::make_unique<SetVariableStatement>("schema", std::move(value),
	                                              setting_scope.value_or(SetScope::AUTOMATIC));
}

// ZoneLocal <- 'LOCAL'
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneLocal(PEGTransformer &transformer) {
	return std::make_unique<DefaultExpression>();
}

// ZoneDefault <- 'DEFAULT'
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneDefault(PEGTransformer &transformer) {
	return std::make_unique<DefaultExpression>();
}

// ZoneStringLiteral <- StringLiteral
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneStringLiteral(PEGTransformer &transformer,
                                                                               const std::string &string_literal) {
	return ConstantExpression::String(string_literal);
}

// ZoneIdentifier <- Identifier
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneIdentifier(PEGTransformer &transformer,
                                                                            const Identifier &identifier) {
	return ConstantExpression::String(identifier.GetIdentifierName());
}

std::unique_ptr<SetStatement> PEGTransformerFactory::TransformSetTimeZone(PEGTransformer &transformer,
                                                                     const std::optional<SetScope> &setting_scope,
                                                                     std::unique_ptr<ParsedExpression> zone_value) {
	const auto scope = setting_scope.value_or(SetScope::AUTOMATIC);
	if (zone_value->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return std::make_unique<ResetVariableStatement>("timezone", scope);
	}
	return std::make_unique<SetVariableStatement>("timezone", std::move(zone_value), scope);
}

std::unique_ptr<SetStatement> PEGTransformerFactory::TransformSetRole(PEGTransformer &transformer,
                                                                 const std::optional<SetScope> &role_scope,
                                                                 std::unique_ptr<ParsedExpression> role_spec) {
	const auto scope = role_scope ? *role_scope : SetScope::AUTOMATIC;
	if (role_spec->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return std::make_unique<ResetVariableStatement>("role", scope);
	}
	return std::make_unique<SetVariableStatement>("role", std::move(role_spec), scope);
}

// SetSessionAuthorization <- 'SESSION' 'AUTHORIZATION' RoleSpec
// Routes to the `session_authorization` setting.
std::unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetSessionAuthorization(PEGTransformer &transformer,
                                                        std::unique_ptr<ParsedExpression> role_spec) {
	return TransformSetScopedSessionAuthorization(transformer, SetScope::AUTOMATIC, std::move(role_spec));
}

std::unique_ptr<SetStatement>
PEGTransformerFactory::TransformSetScopedSessionAuthorization(PEGTransformer &transformer, const SetScope &role_scope,
                                                              std::unique_ptr<ParsedExpression> role_spec) {
	if (role_spec->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return std::make_unique<ResetVariableStatement>("session_authorization", role_scope);
	}
	return std::make_unique<SetVariableStatement>("session_authorization", std::move(role_spec), role_scope);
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
std::unique_ptr<SetStatement>
PEGTransformerFactory::TransformStandardAssignment(PEGTransformer &transformer,
                                                   const SettingInfo &set_variable_or_setting,
                                                   std::vector<std::unique_ptr<ParsedExpression>> set_assignment) {
	// PG-compat: SET LOCAL is enforced at PhysicalSet::SetVariable
	// (transaction-bound). Don't reject at parse time -- that's a regression
	// from the upstream PEG transformer; v2026.05.18's libpg_query path
	// passed the scope through.
	// PG-compat for serenedb: SET search_path accepts comma-separated lists
	// and unquoted/string-literal/DEFAULT shapes. Normalize into a single
	// already-PG-quoted string before producing the SetVariableStatement.
	if (SameInAnyCase(set_variable_or_setting.name, "search_path")) {
		return TransformSetSearchPath(set_variable_or_setting.name, set_variable_or_setting.scope,
		                              std::move(set_assignment));
	}
	if (set_assignment.size() > 1) {
		throw ParserException("SET %s takes only one argument", set_variable_or_setting.name.GetIdentifierName());
	}
	auto value = std::move(set_assignment[0]);
	if (value->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		// SET value cannot be a column reference
		auto &col_ref = value->Cast<ColumnRefExpression>();
		value = ConstantExpression::String(col_ref.IsQualified() ? col_ref.ToString()
		                                                         : col_ref.GetColumnName().GetIdentifierName());
	} else if (value->GetExpressionClass() == ExpressionClass::DEFAULT) {
		return std::make_unique<ResetVariableStatement>(set_variable_or_setting.name, set_variable_or_setting.scope);
	}
	return std::make_unique<SetVariableStatement>(set_variable_or_setting.name, std::move(value),
	                                       set_variable_or_setting.scope);
}

// SetValueOn <- 'ON'
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSetValueOn(PEGTransformer &transformer) {
	return ConstantExpression::String("on");
}

// SetValueOff <- 'OFF'
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSetValueOff(PEGTransformer &transformer) {
	return ConstantExpression::String("off");
}

// VariableList <- List(SetValue)
std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformVariableList(PEGTransformer &transformer,
                                             std::vector<std::unique_ptr<ParsedExpression>> set_value) {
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

static std::unique_ptr<ParsedExpression> TimeZoneFromInterval(const std::string &literal) {
	interval_t offset;
	if (!Interval::FromString(literal, offset)) {
		throw InvalidInputException("invalid input syntax for type interval: \"%s\"", literal);
	}
	if (offset.months != 0 || offset.days != 0) {
		throw InvalidInputException("invalid interval value for time zone: %s not allowed",
		                            offset.months != 0 ? "month" : "day");
	}
	const auto minutes = offset.micros / Interval::MICROS_PER_MINUTE;
	if (minutes <= -Interval::HOURS_PER_DAY * Interval::MINS_PER_HOUR ||
	    minutes >= Interval::HOURS_PER_DAY * Interval::MINS_PER_HOUR) {
		throw InvalidInputException("invalid interval value for time zone: UTC timezone offset is out of range");
	}
	return ConstantExpression::String(
	    absl::StrCat("GMT", Time::ToUTCOffset(static_cast<int>(minutes / Interval::MINS_PER_HOUR),
	                                          static_cast<int>(minutes % Interval::MINS_PER_HOUR))));
}

// ZoneIntervalWithInterval <- 'INTERVAL' StringLiteral ZoneIntervalField?
std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformZoneIntervalWithInterval(PEGTransformer &transformer, const std::string &string_literal,
                                                         const std::optional<DatePartSpecifier> &zone_interval_field) {
	if (zone_interval_field && *zone_interval_field != DatePartSpecifier::INVALID) {
		return TimeZoneFromInterval(absl::StrCat(string_literal, " ", magic_enum::enum_name(*zone_interval_field)));
	}
	return TimeZoneFromInterval(string_literal);
}

// ZoneIntervalWithPrecision <- 'INTERVAL' Parens(NumberLiteral) StringLiteral
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneIntervalWithPrecision(
    PEGTransformer &transformer, std::unique_ptr<ParsedExpression> number_literal, const std::string &string_literal) {
	return TimeZoneFromInterval(string_literal);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformZoneNumber(PEGTransformer &transformer,
                                                                        const std::optional<std::string> &zone_sign,
                                                                        std::unique_ptr<ParsedExpression> number_literal) {
	if (!zone_sign || *zone_sign == "+") {
		return number_literal;
	}
	return std::make_unique<ConstantExpression>(number_literal->Cast<ConstantExpression>().GetLiteral().Negate());
}

} // namespace duckdb
