#include "iresearch/parser/peg/ast/macro_parameter.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

namespace duckdb {

static void ReplacePositionalParamsInQuery(QueryNode &node, const std::vector<Identifier> &param_names);

static void ReplacePositionalParams(std::unique_ptr<ParsedExpression> &expr, const std::vector<Identifier> &param_names) {
	if (!expr) {
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::PARAMETER) {
		auto &param = expr->Cast<ParameterExpression>();
		const auto &param_id = param.Identifier().GetIdentifierName();
		idx_t idx = 0;
		auto [ptr, ec] = fast_float::from_chars(param_id.data(), param_id.data() + param_id.size(), idx);
		if (ec == std::errc() && ptr == param_id.data() + param_id.size()) {
			if (idx < 1 || idx > param_names.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("there is no parameter $", idx));
			}
			auto replacement =
			    std::make_unique<ColumnRefExpression>(param_names[idx - 1], Identifier(DummyBinding::DUMMY_NAME));
			replacement->SetAlias(expr->GetAlias());
			expr = std::move(replacement);
			return;
		}
	}
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		ReplacePositionalParamsInQuery(*expr->Cast<SubqueryExpression>().SubqueryMutable()->node, param_names);
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child) { ReplacePositionalParams(child, param_names); });
}

static void ReplacePositionalParamsInQuery(QueryNode &node, const std::vector<Identifier> &param_names) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](std::unique_ptr<ParsedExpression> &child) { ReplacePositionalParams(child, param_names); });
}

static void ApplyPositionalParamRewrite(MacroFunction &macro) {
	std::vector<Identifier> param_name_list;
	for (auto &p : macro.parameters) {
		if (p->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			param_name_list.push_back(p->Cast<ColumnRefExpression>().GetColumnName());
		} else {
			return;
		}
	}
	if (macro.type == MacroType::SCALAR_MACRO) {
		auto &scalar = macro.Cast<ScalarMacroFunction>();
		ReplacePositionalParams(scalar.expression, param_name_list);
	} else {
		auto &table = macro.Cast<TableMacroFunction>();
		if (table.query_node) {
			ReplacePositionalParamsInQuery(*table.query_node, param_name_list);
		}
	}
}

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateMacroStmt(
    PEGTransformer &transformer, const bool &macro_or_function, const std::optional<bool> &if_not_exists,
    const QualifiedName &qualified_name, std::vector<std::unique_ptr<MacroFunction>> macro_definition) {
	// MacroOrFunction forwards a bool meaning is_procedure (PROCEDURE vs MACRO/FUNCTION).
	const bool is_procedure = macro_or_function;
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateMacroInfo>(CatalogType::MACRO_ENTRY);

	info->SetQualifiedName(qualified_name);

	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	info->is_procedure = is_procedure;
	for (auto &macro_function : macro_definition) {
		if (is_procedure) {
			macro_function->is_procedure = true;
		}
		info->macros.push_back(std::move(macro_function));
	}
	D_ASSERT(!info->macros.empty());
	auto macro_type = info->macros[0]->type;
	if (info->macros.size() > 1) {
		for (idx_t i = 1; i < info->macros.size(); ++i) {
			if (info->macros[i]->type != macro_type) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Cannot mix table and scalar macro function definitions"));
			}
		}
	}
	info->type = macro_type == MacroType::TABLE_MACRO ? CatalogType::TABLE_MACRO_ENTRY : CatalogType::MACRO_ENTRY;
	result->info = std::move(info);
	transformer.PivotEntryCheck("macro");
	return result;
}

bool PEGTransformerFactory::TransformMacroKeyword(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformFunctionKeyword(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformProcedureKeyword(PEGTransformer &transformer) {
	return true;
}

struct FunctionDecoratorInfo {
	bool has_language = false;
	bool returns_set = false;
	bool has_returns = false;
	bool has_strict = false;
	bool has_security = false;
	bool has_stability = false;
	bool has_config = false;
};

static void ApplyFunctionDecorators(PEGTransformer &transformer, RepeatParseResult &decorators_pr,
                                    MacroFunction &macro_function, FunctionDecoratorInfo &info) {
	auto children = decorators_pr.GetChildren();
	for (auto &child_ref : children) {
		auto &decorator_list = child_ref.get().Cast<ListParseResult>();
		auto &decorator_choice = decorator_list.Child<ChoiceParseResult>(0).GetResult();
		auto decorator_name = decorator_choice.Name();
		if (decorator_name == "ReturnsClause") {
			auto &returns_list = decorator_choice.Cast<ListParseResult>();
			auto &inner_group = returns_list.Child<ListParseResult>(1);
			auto &returns_choice = inner_group.Child<ChoiceParseResult>(0).GetResult();
			auto returns_name = returns_choice.Name();
			if (returns_name == "ReturnsTable") {
				auto &ret_table_list = returns_choice.Cast<ListParseResult>();
				auto &inner_list =
				    PEGTransformerFactory::ExtractResultFromParens(ret_table_list.Child<ListParseResult>(1));
				auto colid_type_list = PEGTransformerFactory::ExtractParseResultsFromList(inner_list);
				for (auto colid_type : colid_type_list) {
					auto entry = transformer.Transform<std::pair<Identifier, LogicalType>>(colid_type);
					macro_function.return_names.push_back(entry.first.GetIdentifierName());
					macro_function.return_types.push_back(std::move(entry.second));
				}
				info.returns_set = true;
				info.has_returns = true;
			} else if (returns_name == "ReturnsNull") {
				macro_function.strict = true;
				info.has_strict = true;
			} else {
				info.returns_set = returns_name == "SetofType";
				info.has_returns = true;
				macro_function.return_types.push_back(transformer.Transform<LogicalType>(returns_choice));
			}
		} else if (decorator_name == "LanguageClause") {
			const std::string language = decorator_choice.Cast<ListParseResult>().Child<IdentifierParseResult>(1).identifier;
			if (!absl::EqualsIgnoreCase(language, "sql")) {
				const bool builtin_language = absl::EqualsIgnoreCase(language, "plpgsql") ||
				                              absl::EqualsIgnoreCase(language, "c") ||
				                              absl::EqualsIgnoreCase(language, "internal");
				if (!builtin_language) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
					                ERR_MSG("language \"", language, "\" does not exist"));
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("language \"", language, "\" is not supported"));
			}
			info.has_language = true;
		} else if (decorator_name == "StrictClause") {
			auto &strict_choice = decorator_choice.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
			macro_function.strict = strict_choice.type == ParseResultType::KEYWORD;
			info.has_strict = true;
		} else if (decorator_name == "SecurityClause") {
			auto &security = decorator_choice.Cast<ListParseResult>()
			                     .Child<ListParseResult>(2)
			                     .Child<ChoiceParseResult>(0)
			                     .GetResult();
			macro_function.security_definer =
			    absl::EqualsIgnoreCase(security.Cast<KeywordParseResult>().keyword, "DEFINER");
			info.has_security = true;
		} else if (decorator_name == "VolatilityKeyword") {
			info.has_stability = true;
			auto keyword = decorator_choice.Cast<ListParseResult>()
			                   .Child<ChoiceParseResult>(0)
			                   .GetResult()
			                   .Cast<KeywordParseResult>()
			                   .keyword;
			if (absl::EqualsIgnoreCase(keyword, "IMMUTABLE")) {
				macro_function.stability = FunctionStability::CONSISTENT;
			} else if (absl::EqualsIgnoreCase(keyword, "STABLE")) {
				macro_function.stability = FunctionStability::CONSISTENT_WITHIN_QUERY;
			} else {
				macro_function.stability = FunctionStability::VOLATILE;
			}
		} else if (decorator_name == "AlterRoleConfig") {
			std::vector<std::string> set_config;
			std::vector<std::string> reset_config;
			bool reset_all_config = false;
			PEGTransformerFactory::CollectConfigClause(transformer, decorator_choice, set_config, reset_config,
			                                           reset_all_config);
			for (const std::string_view entry : set_config) {
				const auto key = Settings::ConfigKey(entry);
				if (!absl::EqualsIgnoreCase(key, "search_path")) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("SET of parameter \"", absl::AsciiStrToLower(key),
					                        "\" on a function is not supported"),
					                ERR_DETAIL("A function can set only search_path."));
				}
				macro_function.config = {absl::StrCat("search_path", entry.substr(key.size()))};
				info.has_config = true;
			}
			if (reset_all_config || absl::c_any_of(reset_config, [](const std::string &key) {
				    return absl::EqualsIgnoreCase(key, "search_path");
			    })) {
				macro_function.config.clear();
				info.has_config = true;
			}
		}
	}
}

static void WrapStrictBody(MacroFunction &macro_function) {
	if (!macro_function.strict || macro_function.parameters.empty()) {
		return;
	}
	auto null_argument = [&]() {
		std::unique_ptr<ParsedExpression> result;
		for (auto &parameter : macro_function.parameters) {
			std::unique_ptr<ParsedExpression> is_null =
			    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, parameter->Copy());
			if (result) {
				result = std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(result),
				                                          std::move(is_null));
			} else {
				result = std::move(is_null);
			}
		}
		return result;
	};
	auto filter_rows = [&](std::unique_ptr<QueryNode> body) {
		auto inner = std::make_unique<SelectStatement>();
		inner->node = std::move(body);
		auto node = std::make_unique<SelectNode>();
		node->select_list.push_back(std::make_unique<StarExpression>());
		node->from_table = std::make_unique<SubqueryRef>(std::move(inner));
		node->where_clause = std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT, null_argument());
		return node;
	};
	if (macro_function.type == MacroType::TABLE_MACRO) {
		auto &table_macro = macro_function.Cast<TableMacroFunction>();
		table_macro.query_node = filter_rows(std::move(table_macro.query_node));
		return;
	}
	auto &scalar = macro_function.Cast<ScalarMacroFunction>();
	if (scalar.query_body) {
		auto &statement = scalar.expression->Cast<SubqueryExpression>().SubqueryMutable();
		statement->node = filter_rows(std::move(statement->node));
		return;
	}
	macro_function.source = scalar.expression->ToString();
	auto checked = std::make_unique<CaseExpression>();
	CaseCheck check;
	check.when_expr = null_argument();
	check.then_expr = ConstantExpression::FromValue(Value());
	checked->CaseChecksMutable().push_back(std::move(check));
	checked->ElseMutable() = std::move(scalar.expression);
	scalar.expression = std::move(checked);
}

static void MoveMacroProperties(MacroFunction &source, MacroFunction &target) {
	const auto type = target.type;
	source.CopyProperties(target);
	target.type = type;
}

static std::unique_ptr<MacroFunction> TableMacro(MacroFunction &source, std::unique_ptr<QueryNode> query_node) {
	auto table_macro = std::make_unique<TableMacroFunction>();
	table_macro->query_node = std::move(query_node);
	MoveMacroProperties(source, *table_macro);
	return std::move(table_macro);
}

static const Identifier &TypeName(const LogicalType &type) {
	return UnboundType::GetTypeExpression(type)->Cast<TypeExpression>().GetTypeName();
}

static bool IsSameResultType(const LogicalType &declared, const LogicalType &output) {
	if (declared.IsUnbound() || output.IsUnbound()) {
		return declared.IsUnbound() && output.IsUnbound() && TypeName(declared) == TypeName(output);
	}
	if (MacroFunction::WithoutTypmod(declared).id() != MacroFunction::WithoutTypmod(output).id() ||
	    declared.GetAlias() != output.GetAlias()) {
		return false;
	}
	if (declared.id() == LogicalTypeId::LIST) {
		return IsSameResultType(ListType::GetChildType(declared), ListType::GetChildType(output));
	}
	return declared.id() != LogicalTypeId::ARRAY ||
	       IsSameResultType(ArrayType::GetChildType(declared), ArrayType::GetChildType(output));
}

static void CheckOutputResultType(const LogicalType &declared, const std::vector<LogicalType> &output_types) {
	if (output_types.size() > 1) {
		if (!declared.IsUnbound() || TypeName(declared) != "record") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("function result type must be record because of OUT parameters"));
		}
		return;
	}
	const auto output = UnboundType::TryDefaultBind(output_types[0]);
	if (!IsSameResultType(UnboundType::TryDefaultBind(declared), output)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
		                ERR_MSG("function result type must be ", absl::AsciiStrToLower(output.ToString()),
		                        " because of OUT parameters"));
	}
}

std::unique_ptr<MacroFunction> PEGTransformerFactory::TransformMacroDefinition(PEGTransformer &transformer,
                                                                          ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();

	// MacroDefinition <- Parens(MacroParameters?) FunctionDecorator* (AsMacroBody / AtomicMacroBody / ReturnMacroBody)
	//                    FunctionDecorator*
	// children: 0 = Parens(MacroParameters?), 1 = FunctionDecorator* (Repeat), 2 = body choice group, 3 =
	// FunctionDecorator* (Repeat).
	auto &body_pr = list_pr.Child<ListParseResult>(2);
	auto &body_choice = body_pr.Child<ChoiceParseResult>(0);
	auto macro_function = transformer.Transform<std::unique_ptr<MacroFunction>>(body_choice.GetResult());
	auto &parameters_pr = ExtractResultFromParens(list_pr.Child<ListParseResult>(0)).Cast<OptionalParseResult>();
	// Collect parameters up front but defer applying them; bare `TYPE` params need to know whether LANGUAGE was
	// specified to pick PG vs DuckDB semantics.
	std::vector<MacroParameter> parameters;
	if (parameters_pr.HasResult()) {
		parameters = transformer.Transform<std::vector<MacroParameter>>(parameters_pr.GetResult());
	}
	// FunctionDecorator* is wrapped in an OptionalParseResult(RepeatParseResult). We allow decorators both BEFORE and
	// AFTER the body to accept both PG-style orderings.
	FunctionDecoratorInfo decorator_info;
	auto apply_decorators_at = [&](idx_t pos) {
		auto &decorators_opt = list_pr.Child<OptionalParseResult>(pos);
		if (decorators_opt.HasResult()) {
			auto &decorators_pr = decorators_opt.GetResult().Cast<RepeatParseResult>();
			ApplyFunctionDecorators(transformer, decorators_pr, *macro_function, decorator_info);
		}
	};
	apply_decorators_at(1);
	apply_decorators_at(3);
	const bool sql_body = decorator_info.has_language || body_choice.Name() != "AsMacroBody";

	if (!parameters.empty()) {
		bool default_value_found = false;
		identifier_set_t parameter_names;
		std::vector<std::string> output_names;
		std::vector<LogicalType> output_types;
		for (auto &parameter : parameters) {
			if (parameter.ambiguous_bare_type) {
				if (sql_body) {
					auto pos_name = parameter.mode == 'o'
					                    ? Identifier(absl::StrCat("column", output_names.size() + 1))
					                    : Identifier(absl::StrCat("$", macro_function->parameters.size() + 1));
					parameter.type = LogicalType::UNBOUND(
					    std::make_unique<TypeExpression>(parameter.name, std::vector<std::unique_ptr<ParsedExpression>>()));
					parameter.name = pos_name;
					parameter.expression = std::make_unique<ColumnRefExpression>(pos_name);
				} else {
					parameter.type = LogicalType::UNKNOWN;
				}
			}
			D_ASSERT(!parameter.name.empty());
			if (parameter_names.find(parameter.name) != parameter_names.end()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Duplicate parameter '", parameter.name.GetIdentifierName(),
				                        "' in macro definition"));
			}
			parameter_names.insert(parameter.name);
			macro_function->parameter_modes.push_back(parameter.mode);
			if (parameter.mode != 'i') {
				output_names.push_back(parameter.ambiguous_bare_type && sql_body
				                           ? absl::StrCat("column", output_names.size() + 1)
				                           : parameter.name.GetIdentifierName());
				output_types.push_back(parameter.type);
			}
			if (parameter.mode == 'o') {
				continue;
			}
			if (parameter.is_default) {
				auto default_expr = std::move(parameter.expression);
				default_expr->SetAlias(parameter.name);
				macro_function->default_parameters[parameter.name] = std::move(default_expr);
				macro_function->parameters.push_back(std::make_unique<ColumnRefExpression>(parameter.name));
				default_value_found = true;
			} else {
				if (default_value_found) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
					                ERR_MSG("Parameter without a default follows parameter with a default"));
				}
				macro_function->parameters.push_back(std::move(parameter.expression));
			}
			macro_function->types.push_back(parameter.type);
		}
		if (output_names.empty()) {
			macro_function->parameter_modes.clear();
		} else {
			if (!macro_function->return_names.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("OUT and INOUT arguments aren't allowed in TABLE functions"));
			}
			if (!macro_function->return_types.empty()) {
				CheckOutputResultType(macro_function->return_types[0], output_types);
			}
			macro_function->return_names = std::move(output_names);
			macro_function->return_types = std::move(output_types);
		}
	}

	// PG-style SQL body: when LANGUAGE was specified AND the body is a string constant scalar macro (parsed via
	// `AS 'SELECT ...'`), re-parse the string as SQL and replace the scalar body with the parsed query node.
	if (decorator_info.has_language && macro_function->type == MacroType::SCALAR_MACRO &&
	    body_choice.Name() == "AsMacroBody") {
		auto &scalar = macro_function->Cast<ScalarMacroFunction>();
		if (scalar.expression && scalar.expression->GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto &literal = scalar.expression->Cast<ConstantExpression>().GetLiteral();
			if (literal.kind == LiteralKind::STRING) {
				auto &body_string = literal.text;
				Parser parser(transformer.options);
				parser.ParseQuery(body_string);
				if (parser.statements.size() != 1) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("Function body must contain exactly one statement"));
				}
				auto &stmt = *parser.statements[0];
				std::unique_ptr<QueryNode> body_node;
				switch (stmt.type) {
				case StatementType::SELECT_STATEMENT:
					body_node = std::move(stmt.Cast<SelectStatement>().node);
					break;
				case StatementType::INSERT_STATEMENT:
					body_node = std::move(stmt.Cast<InsertStatement>().node);
					break;
				case StatementType::UPDATE_STATEMENT:
					body_node = std::move(stmt.Cast<UpdateStatement>().node);
					break;
				case StatementType::DELETE_STATEMENT:
					body_node = std::move(stmt.Cast<DeleteStatement>().node);
					break;
				default:
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("Unsupported statement type in SQL function/procedure body: ", body_string));
				}
				auto table_macro = TableMacro(*macro_function, std::move(body_node));
				table_macro->source = body_string;
				macro_function = std::move(table_macro);
			}
		}
	}

	if (decorator_info.returns_set && macro_function->type == MacroType::SCALAR_MACRO) {
		auto &scalar = macro_function->Cast<ScalarMacroFunction>();
		auto row = std::make_unique<SelectNode>();
		if (scalar.return_names.size() > 1) {
			auto fields = std::make_unique<StarExpression>();
			fields->ExpressionMutable() = std::move(scalar.expression);
			row->select_list.emplace_back(std::move(fields));
		} else {
			row->select_list.emplace_back(std::move(scalar.expression));
		}
		row->from_table = std::make_unique<EmptyTableRef>();
		macro_function = TableMacro(*macro_function, std::move(row));
	}

	// Replace any positional $N references in the body with named ColumnRefs keyed off the parameter list. Must run
	// AFTER any LANGUAGE-SQL rewrite above (which may flip scalar -> table macro) and BEFORE the scalar-shoehorn wrap
	// below.
	ApplyPositionalParamRewrite(*macro_function);
	if (sql_body) {
		transformer.ClearParameters();
	}

	const bool is_scalar_returns = !macro_function->return_types.empty() && !decorator_info.returns_set;
	if (is_scalar_returns && macro_function->type == MacroType::TABLE_MACRO) {
		auto &table_macro = macro_function->Cast<TableMacroFunction>();
		if (table_macro.query_node) {
			auto inner_stmt = std::make_unique<SelectStatement>();
			inner_stmt->node = std::move(table_macro.query_node);
			if (table_macro.return_names.size() > 1) {
				std::vector<std::unique_ptr<ParsedExpression>> fields;
				const Identifier record_alias("0_record");
				auto body_ref = std::make_unique<SubqueryRef>(std::move(inner_stmt), record_alias);
				for (auto &name : table_macro.return_names) {
					auto field = std::make_unique<ColumnRefExpression>(Identifier(name), record_alias);
					field->SetAlias(Identifier(name));
					fields.emplace_back(std::move(field));
					body_ref->column_name_alias.emplace_back(name);
				}
				auto record = std::make_unique<SelectNode>();
				record->select_list.emplace_back(
				    std::make_unique<FunctionExpression>(Identifier("struct_pack"), std::move(fields)));
				record->from_table = std::move(body_ref);
				inner_stmt = std::make_unique<SelectStatement>();
				inner_stmt->node = std::move(record);
			}
			auto subquery = std::make_unique<SubqueryExpression>();
			subquery->SubqueryMutable() = std::move(inner_stmt);
			subquery->GetSubqueryTypeMutable() = SubqueryType::SCALAR;

			auto scalar_macro = std::make_unique<ScalarMacroFunction>(std::move(subquery));
			scalar_macro->query_body = true;
			MoveMacroProperties(table_macro, *scalar_macro);
			macro_function = std::move(scalar_macro);
		}
	}

	WrapStrictBody(*macro_function);
	return macro_function;
}

std::unique_ptr<MacroFunction>
PEGTransformerFactory::TransformTableMacroDefinition(PEGTransformer &transformer,
                                                     std::unique_ptr<SelectStatement> select_statement_internal) {
	auto result = std::make_unique<TableMacroFunction>();
	result->query_node = std::move(select_statement_internal->node);
	return std::move(result);
}

std::unique_ptr<MacroFunction>
PEGTransformerFactory::TransformScalarMacroDefinition(PEGTransformer &transformer,
                                                      std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<ScalarMacroFunction>();
	result->expression = std::move(expression);
	return std::move(result);
}

std::unique_ptr<MacroFunction> PEGTransformerFactory::TransformAsMacroBody(PEGTransformer &transformer,
                                                                      std::unique_ptr<MacroFunction> macro_definition_body) {
	return macro_definition_body;
}

// AtomicMacroBody <- 'BEGIN' 'ATOMIC' SelectStatementInternal ';'? 'END'
std::unique_ptr<MacroFunction> PEGTransformerFactory::TransformAtomicMacroBody(
    PEGTransformer &transformer, std::unique_ptr<SelectStatement> select_statement_internal, const bool &has_result) {
	auto result = std::make_unique<TableMacroFunction>();
	result->query_node = std::move(select_statement_internal->node);
	return std::move(result);
}

// ReturnMacroBody <- 'RETURN' Expression
std::unique_ptr<MacroFunction> PEGTransformerFactory::TransformReturnMacroBody(PEGTransformer &transformer,
                                                                          std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<ScalarMacroFunction>();
	result->expression = std::move(expression);
	return std::move(result);
}

std::vector<MacroParameter> PEGTransformerFactory::TransformMacroParameters(PEGTransformer &transformer,
                                                                       std::vector<MacroParameter> macro_parameter) {
	return macro_parameter;
}

char PEGTransformerFactory::TransformInArgMode(PEGTransformer &transformer) {
	return 'i';
}

char PEGTransformerFactory::TransformOutArgMode(PEGTransformer &transformer) {
	return 'o';
}

char PEGTransformerFactory::TransformInoutArgMode(PEGTransformer &transformer) {
	return 'b';
}

char PEGTransformerFactory::TransformVariadicArgMode(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("VARIADIC parameters are not supported"));
}

MacroParameter PEGTransformerFactory::TransformDefaultParameter(PEGTransformer &transformer,
                                                                MacroParameter parameter_signature,
                                                                std::unique_ptr<ParsedExpression> expression) {
	parameter_signature.expression = std::move(expression);
	parameter_signature.is_default = true;
	return parameter_signature;
}

MacroParameter PEGTransformerFactory::TransformModeParameter(PEGTransformer &transformer, char func_arg_mode,
                                                             const Identifier &type_func_name,
                                                             const std::optional<LogicalType> &type) {
	auto result = TransformSimpleParameter(transformer, type_func_name, type);
	result.mode = func_arg_mode;
	return result;
}

MacroParameter PEGTransformerFactory::TransformSimpleParameter(PEGTransformer &transformer,
                                                               const Identifier &type_func_name,
                                                               const std::optional<LogicalType> &type) {
	MacroParameter result;
	result.name = Identifier(type_func_name);
	result.expression = std::make_unique<ColumnRefExpression>(Identifier(type_func_name));
	if (type) {
		result.type = *type;
	} else {
		// Bare token with no Type after it: ambiguous between DuckDB `name` and PG positional `TYPE`. Defer the
		// decision until we know whether LANGUAGE was specified (set in TransformMacroDefinition).
		result.ambiguous_bare_type = true;
	}
	result.is_default = false;
	return result;
}

void PEGTransformerFactory::TransformRoutineKind(ParseResult &kind, bool &include_functions, bool &include_procedures) {
	const auto keyword = absl::AsciiStrToUpper(
	    kind.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult().Cast<KeywordParseResult>().keyword);
	include_functions = keyword != "PROCEDURE";
	include_procedures = keyword != "FUNCTION";
}

bool PEGTransformerFactory::TransformFunctionArgumentTypes(PEGTransformer &transformer, OptionalParseResult &signature,
                                                           std::vector<LogicalType> &types) {
	if (!signature.HasResult()) {
		return false;
	}
	auto &arguments =
	    ExtractResultFromParens(signature.GetResult().Cast<ListParseResult>().GetChild(0)).Cast<OptionalParseResult>();
	if (arguments.HasResult()) {
		for (auto &argument : ExtractParseResultsFromList(arguments.GetResult())) {
			auto &parts =
			    argument.get().Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult().Cast<ListParseResult>();
			auto &mode = parts.Child<OptionalParseResult>(0);
			if (mode.HasResult() && transformer.Transform<char>(mode.GetResult()) == 'o') {
				continue;
			}
			types.push_back(transformer.Transform<LogicalType>(parts.GetChild(parts.GetChildren().size() - 1)));
		}
	}
	return true;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterFunctionAttributesStmt(PEGTransformer &transformer,
                                                                                  ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto result = std::make_unique<AlterFunctionAttributesInfo>(
	    AlterEntryData(transformer.Transform<QualifiedName>(list_pr.GetChild(1)), OnEntryNotFound::THROW_EXCEPTION));
	TransformRoutineKind(list_pr.GetChild(0), result->include_functions, result->include_procedures);
	result->has_func_args =
	    TransformFunctionArgumentTypes(transformer, list_pr.Child<OptionalParseResult>(2), result->func_parameters);
	ScalarMacroFunction attributes;
	FunctionDecoratorInfo info;
	ApplyFunctionDecorators(transformer, list_pr.Child<RepeatParseResult>(3), attributes, info);
	if (info.has_language || info.has_returns) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("syntax error at or near \"", info.has_language ? "LANGUAGE" : "RETURNS", "\""));
	}
	result->set_security = info.has_security;
	result->security_definer = attributes.security_definer;
	result->set_stability = info.has_stability;
	result->stability = attributes.stability;
	result->set_strict = info.has_strict;
	result->strict = attributes.strict;
	result->replace_config = info.has_config;
	result->config = std::move(attributes.config);
	return std::move(result);
}

} // namespace duckdb
