#include <absl/algorithm/container.h>
#include <absl/container/flat_hash_set.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <string_view>

#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

namespace {

// A role identifier is a ColId, which has a registered Transform<string>.
std::string TransformColIdName(PEGTransformer &transformer, ParseResult &col_id_pr) {
	return transformer.Transform<std::string>(col_id_pr);
}

// QualifiedName -> dotted "catalog.schema.name" (same as the TSDictionary path).
std::string QualifiedTableName(PEGTransformer &transformer, ParseResult &qname_pr) {
	const auto name = transformer.Transform<QualifiedName>(qname_pr);
	const auto &catalog = name.Catalog().GetIdentifierName();
	const auto &schema = name.Schema().GetIdentifierName();
	return absl::StrCat(catalog, catalog.empty() ? "" : ".", schema, schema.empty() ? "" : ".",
	                    name.Name().GetIdentifierName());
}

// 'VALID' 'UNTIL' StringLiteral -> microseconds since the Unix epoch (UTC). The
// literal is parsed here so the value travels typed; a bad literal is a parse
// error (sqlstate diverges from PG's 22007, which is accepted).
int64_t TransformValidUntil(ParseResult &opt) {
	const auto literal = opt.Cast<ListParseResult>().GetChild(2).Cast<StringLiteralParseResult>().result;
	timestamp_t parsed;
	if (Timestamp::TryConvertTimestamp(literal.data(), literal.size(), parsed,
	                                   /*use_offset=*/true) != TimestampCastResult::SUCCESS) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
		                ERR_MSG("invalid input syntax for type timestamp with time zone: \"", literal, "\""));
	}
	return parsed.value;
}

int32_t TransformConnLimit(ParseResult &opt) {
	auto &cl = opt.Cast<ListParseResult>();
	const auto count = cl.GetChildren().size();
	const bool negative = cl.Child<OptionalParseResult>(count - 2).HasResult();
	const auto digits = cl.GetChild(count - 1).Cast<NumberParseResult>().number;
	int64_t value;
	if (!Literal::Number(digits).TryGetInt64(value) || value > NumericLimits<int32_t>::Maximum() ||
	    (negative && value > 1)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("invalid connection limit: ", negative ? "-" : "", digits));
	}
	return static_cast<int32_t>(negative ? -value : value);
}

// Walk down through Choice/List/Optional wrappers to the first KEYWORD leaf.
// Keyword-only rules (e.g. CascadeDropBehavior <- 'CASCADE') resolve to a bare
// KEYWORD node, so callers cannot assume a fixed List/Choice nesting.
KeywordParseResult &FirstKeyword(ParseResult &node) {
	ParseResult *cur = &node;
	for (;;) {
		switch (cur->type) {
		case ParseResultType::KEYWORD:
			return cur->Cast<KeywordParseResult>();
		case ParseResultType::CHOICE:
			cur = &cur->Cast<ChoiceParseResult>().GetResult();
			break;
		case ParseResultType::OPTIONAL:
			cur = &cur->Cast<OptionalParseResult>().GetResult();
			break;
		case ParseResultType::LIST:
			cur = &cur->Cast<ListParseResult>().GetChild(0);
			break;
		default:
			return cur->Cast<KeywordParseResult>();
		}
	}
}

optional_ptr<const RoleOptionKeyword> RoleOptionOf(ParseResult &option, bool &on) {
	const auto keyword = absl::AsciiStrToUpper(FirstKeyword(option).keyword);
	on = !absl::StartsWith(keyword, "NO");
	const auto name = std::string_view(keyword).substr(on ? 0 : 2);
	auto named = absl::c_find_if(ROLE_OPTIONS, [&](const RoleOptionKeyword &option) { return option.keyword == name; });
	return named == std::end(ROLE_OPTIONS) ? nullptr : named;
}

std::string_view TransformPassword(ParseResult &opt) {
	auto &list = opt.Cast<ListParseResult>();
	auto &encryption = list.Child<OptionalParseResult>(0);
	if (encryption.HasResult() && absl::EqualsIgnoreCase(FirstKeyword(encryption.GetResult()).keyword, "UNENCRYPTED")) {
		throw NotImplementedException({{"hint", "Remove UNENCRYPTED to store the password in encrypted form instead."}},
		                              "UNENCRYPTED PASSWORD is no longer supported");
	}
	return list.GetChild(2).Cast<StringLiteralParseResult>().result;
}

// An optional OptionBool ('TRUE'/'FALSE') child of a member option. Returns a
// tri-state: -1 unspecified, 0 FALSE, 1 TRUE. `bool_child` is the index of the
// OptionBool? optional within the option's LIST.
int32_t TransformOptionBool(ParseResult &option_list, idx_t bool_child) {
	auto &opt = option_list.Cast<ListParseResult>().Child<OptionalParseResult>(bool_child);
	if (!opt.HasResult()) {
		return -1;
	}
	auto &kw = FirstKeyword(opt.GetResult());
	return absl::EqualsIgnoreCase(kw.keyword, "TRUE") ? 1 : 0;
}

RoleSpec TransformGrantee(PEGTransformer &transformer, ParseResult &grantee_list) {
	auto &chosen = grantee_list.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	if (chosen.type == ParseResultType::KEYWORD) {
		return RoleSpec(Identifier("public"));
	}
	if (chosen.Name() == "GroupGrantee") {
		return PEGTransformerFactory::TransformOwnerRoleSpec(transformer, chosen.Cast<ListParseResult>().GetChild(1));
	}
	return PEGTransformerFactory::TransformOwnerRoleSpec(transformer, chosen);
}

Identifier TransformNewRoleName(PEGTransformer &transformer, ParseResult &spec) {
	auto role = PEGTransformerFactory::TransformOwnerRoleSpec(transformer, spec);
	if (role.type != RoleSpecType::NAME) {
		throw Exception({{"error_subtype", "RESERVED_NAME"}}, ExceptionType::INVALID_INPUT,
		                absl::StrCat(role.ToString(), " cannot be used as a role name here"));
	}
	return std::move(role.name);
}

// Optional DropBehavior? ('CASCADE' / 'RESTRICT') at `child`. True iff CASCADE.
// Absent or RESTRICT -> false (PG default is RESTRICT).
bool TransformCascade(ParseResult &list, idx_t child) {
	auto &opt = list.Cast<ListParseResult>().Child<OptionalParseResult>(child);
	if (!opt.HasResult()) {
		return false;
	}
	auto &kw = FirstKeyword(opt.GetResult());
	return absl::EqualsIgnoreCase(kw.keyword, "CASCADE");
}

// Render a SET <guc> value expression to the plain text PG stores in setconfig
// (e.g. 'clickclack' -> clickclack, a -> a, 5000 -> 5000). A string/identifier
// keeps its raw text; anything else falls back to the expression's ToString.
std::string ConfigValueText(const ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
		auto &literal = expr.Cast<ConstantExpression>().GetLiteral();
		return literal.IsNull() ? std::string() : literal.ToValue().ToString();
	}
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		return expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	}
	return expr.ToString();
}

RoleSpec TransformGrantedBy(PEGTransformer &transformer, ParseResult &list, idx_t child) {
	auto &opt = list.Cast<ListParseResult>().Child<OptionalParseResult>(child);
	if (!opt.HasResult()) {
		return RoleSpec();
	}
	return PEGTransformerFactory::TransformOwnerRoleSpec(transformer,
	                                                     opt.GetResult().Cast<ListParseResult>().GetChild(2));
}

CatalogType GrantObjectType(const std::string &keyword) {
	if (keyword == "TABLE" || keyword == "TABLES") {
		return CatalogType::TABLE_ENTRY;
	}
	if (keyword == "VIEW") {
		return CatalogType::VIEW_ENTRY;
	}
	if (keyword == "SEQUENCE" || keyword == "SEQUENCES") {
		return CatalogType::SEQUENCE_ENTRY;
	}
	if (keyword == "FUNCTION" || keyword == "PROCEDURE" || keyword == "ROUTINE" || keyword == "FUNCTIONS" ||
	    keyword == "PROCEDURES" || keyword == "ROUTINES") {
		return CatalogType::MACRO_ENTRY;
	}
	if (keyword == "TYPE" || keyword == "DOMAIN" || keyword == "TYPES") {
		return CatalogType::TYPE_ENTRY;
	}
	if (keyword == "SCHEMA" || keyword == "SCHEMAS") {
		return CatalogType::SCHEMA_ENTRY;
	}
	if (keyword == "DATABASE") {
		return CatalogType::DATABASE_ENTRY;
	}
	if (keyword == "JOB") {
		return CatalogType::JOB_ENTRY;
	}
	if (keyword == "FOREIGN SERVER" || keyword == "SERVER") {
		return CatalogType::FOREIGN_SERVER_ENTRY;
	}
	if (keyword == "TABLESPACE") {
		return CatalogType::TABLESPACE_ENTRY;
	}
	if (keyword == "FOREIGN DATA WRAPPER") {
		return CatalogType::FOREIGN_DATA_WRAPPER_ENTRY;
	}
	if (keyword == "TEXT SEARCH DICTIONARY") {
		return CatalogType::TOKENIZER_ENTRY;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("unrecognized privilege object type ", keyword));
}

std::string ObjectTypeKeyword(ParseResult &objtype) {
	auto &chosen = objtype.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	if (chosen.type == ParseResultType::KEYWORD) {
		return absl::AsciiStrToUpper(chosen.Cast<KeywordParseResult>().keyword);
	}
	auto result = absl::StrJoin(chosen.Cast<ListParseResult>().GetChildren(), " ",
	                            [](std::string *out, const std::reference_wrapper<ParseResult> &child) {
		                            out->append(child.get().Cast<KeywordParseResult>().keyword);
	                            });
	absl::AsciiStrToUpper(&result);
	return result;
}

void SetObjectTarget(AlterPermissionsInfo &info, CatalogType type, QualifiedName name) {
	info.entry_catalog_type = type;
	info.objects.push_back(ObjectReference {std::move(name)});
}

std::unique_ptr<SQLStatement> AlterStatementOf(std::unique_ptr<AlterInfo> info) {
	auto result = std::make_unique<AlterStatement>();
	result->info = std::move(info);
	return std::move(result);
}

} // namespace

std::pair<std::string, Value> PEGTransformerFactory::TransformDatabaseConnectionLimit(PEGTransformer &transformer,
                                                                            ParseResult &parse_result) {
	return {"connection_limit", Value::INTEGER(TransformConnLimit(parse_result))};
}

std::pair<std::string, Value> PEGTransformerFactory::TransformDatabaseAllowConnections(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	auto &value = FirstKeyword(parse_result.Cast<ListParseResult>().GetChild(2));
	return {"allow_connections", Value::BOOLEAN(absl::EqualsIgnoreCase(value.keyword, "TRUE"))};
}

void PEGTransformerFactory::CollectConfigClause(PEGTransformer &transformer, ParseResult &config,
                                                std::vector<std::string> &set_config, std::vector<std::string> &reset_config,
                                                bool &reset_all_config) {
	auto &clause = config.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult().Cast<ListParseResult>();
	if (clause.Name() == "AlterRoleReset") {
		auto &target = clause.Child<ListParseResult>(1).Child<ChoiceParseResult>(0).GetResult();
		if (target.Name() == "AlterRoleResetAll") {
			reset_all_config = true;
		} else {
			reset_config.push_back(transformer.Transform<Identifier>(target).GetIdentifierName());
		}
		return;
	}
	SettingInfo setting;
	setting.name = transformer.Transform<Identifier>(clause.GetChild(1));
	const auto &name = setting.name.GetIdentifierName();
	auto &value = clause.Child<ListParseResult>(2).Child<ChoiceParseResult>(0).GetResult();
	if (value.Name() == "AlterRoleSetFromCurrent") {
		set_config.push_back(name);
		return;
	}
	auto values = transformer.Transform<std::vector<std::unique_ptr<ParsedExpression>>>(value);
	if (values.size() == 1 && values[0]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
		reset_config.push_back(name);
		return;
	}
	std::string text;
	if (setting.name == "search_path") {
		auto statement = TransformStandardAssignment(transformer, setting, std::move(values));
		auto &assigned = *statement->Cast<SetVariableStatement>().value;
		if (assigned.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("SET search_path: expected identifier or string literal"));
		}
		text = CatalogSearchEntry::ListToString(CatalogSearchEntry::ParseList(ConfigValueText(assigned)));
	} else {
		for (auto &expr : values) {
			absl::StrAppend(&text, text.empty() ? "" : ", ", ConfigValueText(*expr));
		}
	}
	set_config.push_back(absl::StrCat(name, "=", text));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateRoleStatement(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<CreateRoleInfo>();
	info->SetName(TransformNewRoleName(transformer, list_pr.GetChild(2)));

	// CREATE USER defaults to LOGIN; CREATE ROLE does not. An explicit
	// LOGIN/NOLOGIN option below overrides either way.
	auto &role_or_user =
	    list_pr.GetChild(1).Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult().Cast<KeywordParseResult>();
	info->options = RoleOption::Inherit;
	if (absl::EqualsIgnoreCase(role_or_user.keyword, "USER")) {
		info->options = info->options | RoleOption::Login;
	}

	// Attributes (RoleOption) and membership clauses (IN ROLE / ROLE / ADMIN) may
	// be freely interleaved, like PG. A repeated option category is an error.
	absl::flat_hash_set<std::string_view> seen;
	auto once = [&seen](std::string_view category) {
		if (!seen.insert(category).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting or redundant options"));
		}
	};
	auto collect_members = [&](ParseResult &clause, std::vector<RoleSpec> &target) {
		auto &cl = clause.Cast<ListParseResult>();
		auto &names = cl.GetChild(cl.GetChildren().size() - 1);
		for (auto &n : PEGTransformerFactory::ExtractParseResultsFromList(names)) {
			target.push_back(TransformOwnerRoleSpec(transformer, n.get()));
		}
	};

	auto &clauses_opt = list_pr.Child<OptionalParseResult>(4);
	std::span<std::reference_wrapper<ParseResult>> clauses;
	if (clauses_opt.HasResult()) {
		clauses = clauses_opt.GetResult().Cast<RepeatParseResult>().GetChildren();
	}
	for (auto &clause_ref : clauses) {
		// CreateRoleClause -> CHOICE -> RoleOption|RoleMembershipClause, each of
		// which is itself a CHOICE wrapping the concrete option/clause.
		auto &wrapper = clause_ref.get().Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
		auto &opt = wrapper.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
		if (opt.Name() == "ConnLimitOption") {
			once("connlimit");
			info->conn_limit = TransformConnLimit(opt);
		} else if (opt.Name() == "ValidUntilOption") {
			once("validuntil");
			info->valid_until = TransformValidUntil(opt);
		} else if (opt.Name() == "PasswordOption") {
			info->password = TransformPassword(opt);
			once("password");
		} else if (opt.Name() == "PasswordNullOption") {
			once("password");
		} else if (opt.Name() == "SysIdOption") {
			// SYSID is a legacy no-op accepted for compatibility.
		} else if (opt.Name() == "InRoleClause") {
			collect_members(opt, info->in_roles);
		} else if (opt.Name() == "RoleMembersClause") {
			collect_members(opt, info->role_members);
		} else if (opt.Name() == "AdminClause") {
			collect_members(opt, info->admin_members);
		} else {
			bool on;
			auto named = RoleOptionOf(opt, on);
			if (!named) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unexpected role option in CREATE ROLE: ", opt.Name()));
			}
			once(named->keyword);
			info->options = on ? info->options | named->option : info->options & ~named->option;
		}
	}

	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropRoleStatement(PEGTransformer &transformer,
                                                                           ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::ROLE_ENTRY;
	info->if_not_found = list_pr.Child<OptionalParseResult>(2).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                       : OnEntryNotFound::THROW_EXCEPTION;
	std::vector<QualifiedName> names;
	for (auto &name : PEGTransformerFactory::ExtractParseResultsFromList(list_pr.GetChild(3))) {
		auto role = TransformOwnerRoleSpec(transformer, name.get());
		if (role.type != RoleSpecType::NAME || role.IsPublic()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("cannot use special role specifier in DROP ROLE"));
		}
		names.emplace_back(Identifier(), Identifier(), std::move(role.name));
	}
	return MakeDropStatement(std::move(info), std::move(names));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreatePolicyStatement(PEGTransformer &transformer,
                                                                               ParseResult &parse_result) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("row-level security is not supported"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterPolicyStatement(PEGTransformer &transformer,
                                                                              ParseResult &parse_result) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("row-level security is not supported"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropPolicyStatement(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("row-level security is not supported"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterTableRowSecurityStatement(PEGTransformer &transformer,
                                                                                        ParseResult &parse_result) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("row-level security is not supported"));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterRoleStatement(PEGTransformer &transformer,
                                                                            ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &target = list_pr.GetChild(2).Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	const bool all_roles = target.Name() == "AlterRoleAll";
	auto role = all_roles ? RoleSpec() : TransformOwnerRoleSpec(transformer, target);
	auto &chosen = list_pr.GetChild(3).Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();

	if (chosen.Name() == "AlterRoleInDatabase") {
		auto &in_database = chosen.Cast<ListParseResult>();
		auto settings =
		    std::make_unique<AlterDatabaseSettingsInfo>(Identifier(TransformColIdName(transformer, in_database.GetChild(2))));
		settings->role = std::move(role);
		settings->all_roles = all_roles;
		CollectConfigClause(transformer, in_database.GetChild(3), settings->set_config, settings->reset_config,
		                    settings->reset_all_config);
		return AlterStatementOf(std::move(settings));
	}
	if (all_roles) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("syntax error at or near \"ALL\""));
	}

	auto info = std::make_unique<AlterRoleInfo>(std::move(role.name));
	info->role_type = role.type;

	if (chosen.Name() == "AlterRoleRename") {
		info->new_name = TransformNewRoleName(transformer, chosen.Cast<ListParseResult>().GetChild(2));
		return AlterStatementOf(std::move(info));
	}

	if (chosen.Name() == "AlterRoleConfig") {
		CollectConfigClause(transformer, chosen, info->set_config, info->reset_config, info->reset_all_config);
		return AlterStatementOf(std::move(info));
	}

	absl::flat_hash_set<std::string_view> seen;
	auto once = [&seen](std::string_view category) {
		if (!seen.insert(category).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting or redundant options"));
		}
	};
	// LIST(AlterRoleOptionList) -> 0:'WITH'? 1:the AlterRoleOption+ REPEAT.
	auto &repeat = chosen.Cast<ListParseResult>().Child<RepeatParseResult>(1);
	for (auto &opt_ref : repeat.GetChildren()) {
		auto &opt = opt_ref.get().Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
		if (opt.Name() == "PasswordOption") {
			info->password = TransformPassword(opt);
			once("password");
			info->set_password = true;
			continue;
		}
		if (opt.Name() == "PasswordNullOption") {
			once("password");
			info->set_password = true;
			info->null_password = true;
			continue;
		}
		if (opt.Name() == "ConnLimitOption") {
			once("connlimit");
			info->set_conn_limit = true;
			info->conn_limit = TransformConnLimit(opt);
			continue;
		}
		if (opt.Name() == "ValidUntilOption") {
			once("validuntil");
			info->set_valid_until = true;
			info->valid_until = TransformValidUntil(opt);
			continue;
		}
		bool on;
		auto named = RoleOptionOf(opt, on);
		if (!named) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unexpected role option in ALTER ROLE: ", opt.Name()));
		}
		once(named->keyword);
		if (on) {
			info->set_options = info->set_options | named->option;
		} else {
			info->clear_options = info->clear_options | named->option;
		}
	}

	return AlterStatementOf(std::move(info));
}

RoleSpec PEGTransformerFactory::TransformOwnerRoleSpec(PEGTransformer &transformer, ParseResult &owner_role_spec) {
	auto &role = owner_role_spec.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	if (role.type != ParseResultType::KEYWORD) {
		return RoleSpec(transformer.Transform<Identifier>(role));
	}
	return RoleSpec(EnumFromString<RoleSpecType>(role.Cast<KeywordParseResult>().keyword));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterOwnerStatement(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &target =
	    list_pr.GetChild(1).Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult().Cast<ListParseResult>();
	auto info = std::make_unique<AlterPermissionsInfo>(CatalogType::INVALID, QualifiedName());
	if (target.Name() == "OwnerRoutineTarget") {
		auto &signature = target.Child<ListParseResult>(1);
		SetObjectTarget(*info, CatalogType::MACRO_ENTRY, transformer.Transform<QualifiedName>(signature.GetChild(0)));
		auto &routine = info->objects.back();
		routine.has_func_args = TransformFunctionArgumentTypes(transformer, signature.Child<OptionalParseResult>(1),
		                                                       routine.func_parameters);
		TransformRoutineKind(target.GetChild(0), info->include_functions, info->include_procedures);
	} else if (target.Name() == "OwnerUnqualifiedTarget") {
		SetObjectTarget(*info, GrantObjectType(ObjectTypeKeyword(target.GetChild(0))),
		                QualifiedName(Identifier(TransformColIdName(transformer, target.GetChild(1)))));
	} else {
		auto keyword = ObjectTypeKeyword(target.GetChild(0));
		SetObjectTarget(*info, GrantObjectType(keyword), transformer.Transform<QualifiedName>(target.GetChild(2)));
		info->is_domain = keyword == "DOMAIN";
		if (target.Child<OptionalParseResult>(1).HasResult()) {
			info->if_not_found = OnEntryNotFound::RETURN_NULL;
		}
	}

	info->new_owner = TransformOwnerRoleSpec(transformer, list_pr.GetChild(4));
	return AlterStatementOf(std::move(info));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformReassignOwnedStatement(PEGTransformer &transformer,
                                                                                ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<AlterOwnedInfo>();
	for (auto &role : ExtractParseResultsFromList(list_pr.GetChild(3))) {
		info->roles.push_back(TransformOwnerRoleSpec(transformer, role.get()));
	}
	info->new_owner = TransformOwnerRoleSpec(transformer, list_pr.GetChild(5));
	return AlterStatementOf(std::move(info));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropOwnedStatement(PEGTransformer &transformer,
                                                                            ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<AlterOwnedInfo>();
	for (auto &role : ExtractParseResultsFromList(list_pr.GetChild(3))) {
		info->roles.push_back(TransformOwnerRoleSpec(transformer, role.get()));
	}
	transformer.TransformOptional<bool>(list_pr, 4, info->cascade);
	return AlterStatementOf(std::move(info));
}

static void TransformPrivilegeList(PEGTransformer &transformer, ParseResult &privs_list, AlterPermissionsInfo &info) {
	const auto acl_class =
	    info.default_objtype != CatalogType::INVALID ? info.default_objtype : info.entry_catalog_type;
	auto add = [&](const std::string &keyword, optional_ptr<ParseResult> columns) {
		AclMode mode;
		if (!Permissions::TryParsePrivilege(keyword, acl_class, mode)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
			                ERR_MSG("invalid privilege type ", keyword, " for ",
			                        absl::AsciiStrToLower(CatalogTypeToString(acl_class))));
		}
		if (!columns) {
			info.privileges |= mode;
			return;
		}
		if (info.default_objtype != CatalogType::INVALID) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
			                ERR_MSG("default privileges cannot be set for columns"));
		}
		if (keyword != "ALL" && (mode & ~ACL_COLUMN_PRIVILEGES) != AclMode::NoRights) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_GRANT_OPERATION),
			                ERR_MSG("invalid privilege type ", keyword, " for column"));
		}
		auto &inner = PEGTransformerFactory::ExtractResultFromParens(columns->Cast<ListParseResult>().GetChild(0));
		for (auto &col_ref : PEGTransformerFactory::ExtractParseResultsFromList(inner)) {
			Identifier column(transformer.Transform<std::string>(col_ref.get()));
			auto existing = absl::c_find_if(info.column_privileges,
			                                [&](const ColumnPrivilege &entry) { return entry.column == column; });
			if (existing == info.column_privileges.end()) {
				info.column_privileges.push_back(ColumnPrivilege {std::move(column), mode});
			} else {
				existing->privileges |= mode;
			}
		}
	};
	auto &chosen = privs_list.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	if (chosen.Name() == "AllPrivileges") {
		auto &columns = chosen.Cast<ListParseResult>().Child<OptionalParseResult>(2);
		add("ALL", columns.HasResult() ? &columns.GetResult() : nullptr);
		return;
	}
	for (auto &elem_ref : PEGTransformerFactory::ExtractParseResultsFromList(chosen)) {
		auto &priv_list = elem_ref.get().Cast<ListParseResult>();
		auto &columns = priv_list.Child<OptionalParseResult>(1);
		add(ObjectTypeKeyword(priv_list.GetChild(0)), columns.HasResult() ? &columns.GetResult() : nullptr);
	}
}

static std::vector<ObjectReference> TransformGrantTarget(PEGTransformer &transformer, ParseResult &target_choice_holder,
                                                    AlterPermissionsInfo &info) {
	auto &chosen = target_choice_holder.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	auto &target = chosen.Cast<ListParseResult>();
	std::vector<ObjectReference> names;
	if (chosen.Name() == "GrantAllInSchema") {
		auto kind = absl::AsciiStrToUpper(target.GetChild(1)
		                                  .Cast<ListParseResult>()
		                                  .Child<ChoiceParseResult>(0)
		                                  .GetResult()
		                                  .Cast<KeywordParseResult>()
		                                  .keyword);
		if (kind == "TABLES") {
			info.entry_catalog_type = CatalogType::TABLE_ENTRY;
		} else if (kind == "SEQUENCES") {
			info.entry_catalog_type = CatalogType::SEQUENCE_ENTRY;
		} else {
			info.entry_catalog_type = CatalogType::MACRO_ENTRY;
			info.include_functions = kind != "PROCEDURES";
			info.include_procedures = kind != "FUNCTIONS";
		}
		info.all_in_schema = true;
		for (auto &schema_ref : PEGTransformerFactory::ExtractParseResultsFromList(target.GetChild(4))) {
			names.push_back(ObjectReference {transformer.Transform<QualifiedName>(schema_ref.get())});
		}
		return names;
	}
	if (chosen.Name() == "GrantFunctionTarget") {
		info.entry_catalog_type = CatalogType::MACRO_ENTRY;
		PEGTransformerFactory::TransformRoutineKind(target.GetChild(0), info.include_functions,
		                                            info.include_procedures);
		for (auto &routine : PEGTransformerFactory::ExtractParseResultsFromList(target.GetChild(1))) {
			auto &signature = routine.get().Cast<ListParseResult>();
			ObjectReference name {transformer.Transform<QualifiedName>(signature.GetChild(0))};
			name.has_func_args = PEGTransformerFactory::TransformFunctionArgumentTypes(
			    transformer, signature.Child<OptionalParseResult>(1), name.func_parameters);
			names.push_back(std::move(name));
		}
		return names;
	}
	if (chosen.Name() == "GrantUnqualifiedTarget") {
		info.entry_catalog_type = GrantObjectType(ObjectTypeKeyword(target.GetChild(0)));
		for (auto &name : PEGTransformerFactory::ExtractParseResultsFromList(target.GetChild(1))) {
			names.push_back(ObjectReference {QualifiedName(Identifier(TransformColIdName(transformer, name.get())))});
		}
		return names;
	}
	auto &objtype_opt = target.Child<OptionalParseResult>(0);
	const std::string keyword = objtype_opt.HasResult() ? ObjectTypeKeyword(objtype_opt.GetResult()) : "TABLE";
	info.entry_catalog_type = GrantObjectType(keyword);
	info.is_domain = keyword == "DOMAIN";
	for (auto &name : PEGTransformerFactory::ExtractParseResultsFromList(target.GetChild(1))) {
		names.push_back(ObjectReference {transformer.Transform<QualifiedName>(name.get())});
	}
	return names;
}

static std::unique_ptr<SQLStatement> BuildGrantTable(PEGTransformer &transformer, ListParseResult &list_pr, bool revoke,
                                                idx_t privs_child, bool option_only) {
	auto grant = std::make_unique<AlterPermissionsInfo>(CatalogType::INVALID, QualifiedName());
	auto &info = *grant;
	info.objects = TransformGrantTarget(transformer, list_pr.GetChild(privs_child + 2), info);
	TransformPrivilegeList(transformer, list_pr.GetChild(privs_child), info);
	info.revoke = revoke;
	info.option_only = option_only;

	// GRANT: WithGrantOption? at +5, GrantedBy? at +6.
	// REVOKE table: GrantedBy? at +5, DropBehavior? at +6.
	if (revoke) {
		info.granted_by = TransformGrantedBy(transformer, list_pr, privs_child + 5);
		info.cascade = TransformCascade(list_pr, privs_child + 6);
	} else {
		info.with_grant_option = list_pr.Child<OptionalParseResult>(privs_child + 5).HasResult();
		info.granted_by = TransformGrantedBy(transformer, list_pr, privs_child + 6);
	}

	for (auto &grantee : PEGTransformerFactory::ExtractParseResultsFromList(list_pr.GetChild(privs_child + 4))) {
		info.grantees.push_back(TransformGrantee(transformer, grantee.get()));
	}
	return AlterStatementOf(std::move(grant));
}

static std::unique_ptr<SQLStatement> BuildGrantRole(PEGTransformer &transformer, ListParseResult &list_pr, idx_t roles_child,
                                               bool revoke, const std::string &option) {
	auto grant = std::make_unique<AlterRoleInfo>(Identifier());
	auto &info = *grant;
	info.revoke = revoke;
	info.option_only = !option.empty();
	if (option == "ADMIN") {
		info.admin_option = 0;
	} else if (option == "INHERIT") {
		info.inherit_option = 0;
	} else if (option == "SET") {
		info.set_option = 0;
	}
	if (revoke) {
		info.granted_by = TransformGrantedBy(transformer, list_pr, roles_child + 3);
		info.cascade = TransformCascade(list_pr, roles_child + 4);
	} else {
		info.granted_by = TransformGrantedBy(transformer, list_pr, roles_child + 4);
		auto &opts_opt = list_pr.Child<OptionalParseResult>(roles_child + 3);
		if (opts_opt.HasResult()) {
			// LIST(MemberOptionList): 0:'WITH' 1:List(MemberOption). Flatten the
			// List into its MemberOption elements (each a CHOICE of the 3 forms).
			auto &mol = opts_opt.GetResult().Cast<ListParseResult>();
			for (auto &opt_ref : PEGTransformerFactory::ExtractParseResultsFromList(mol.GetChild(1))) {
				auto &chosen = opt_ref.get().Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
				int32_t v = TransformOptionBool(chosen, 1);
				if (v == -1) {
					v = 1; // bare 'WITH ADMIN OPTION' / 'WITH INHERIT' means TRUE
				}
				if (chosen.Name() == "AdminOption") {
					info.admin_option = NumericCast<int8_t>(v);
				} else if (chosen.Name() == "InheritMemberOption") {
					info.inherit_option = NumericCast<int8_t>(v);
				} else {
					info.set_option = NumericCast<int8_t>(v);
				}
			}
		}
	}

	for (auto &role : PEGTransformerFactory::ExtractParseResultsFromList(list_pr.GetChild(roles_child))) {
		info.granted_roles.emplace_back(Identifier(TransformColIdName(transformer, role.get())));
	}
	for (auto &member : PEGTransformerFactory::ExtractParseResultsFromList(list_pr.GetChild(roles_child + 2))) {
		info.members.push_back(PEGTransformerFactory::TransformOwnerRoleSpec(transformer, member.get()));
	}
	return AlterStatementOf(std::move(grant));
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterGroupStatement(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto alter = std::make_unique<AlterRoleInfo>(Identifier());
	alter->granted_roles.push_back(TransformOwnerRoleSpec(transformer, list_pr.GetChild(2)));
	alter->revoke = absl::EqualsIgnoreCase(FirstKeyword(list_pr.GetChild(3)).keyword, "DROP");
	alter->alter_group = true;
	for (auto &member : ExtractParseResultsFromList(list_pr.GetChild(5))) {
		alter->members.push_back(TransformOwnerRoleSpec(transformer, member.get()));
	}
	return AlterStatementOf(std::move(alter));
}

// Shared body for GRANT/REVOKE. `revoke` selects the direction; `inner` is the
// choice between the table-privilege, role-membership, and (REVOKE-only)
// OPTION-FOR downgrade forms.
static std::unique_ptr<SQLStatement> BuildGrant(PEGTransformer &transformer, ChoiceParseResult &inner, bool revoke) {
	auto &form = inner.GetResult();

	// GrantTablePrivilege / RevokeTablePrivilege: PrivilegeList at child 0.
	if (form.Name() == "GrantTablePrivilege" || form.Name() == "RevokeTablePrivilege") {
		return BuildGrantTable(transformer, form.Cast<ListParseResult>(), revoke, /*privs_child=*/0,
		                       /*option_only=*/false);
	}
	// REVOKE GRANT OPTION FOR <priv> ... : 0:'GRANT' 1:'OPTION' 2:'FOR', then
	// the same shape as RevokeTablePrivilege starting at child 3.
	if (form.Name() == "RevokeGrantOptionFor") {
		return BuildGrantTable(transformer, form.Cast<ListParseResult>(), /*revoke=*/true, /*privs_child=*/3,
		                       /*option_only=*/true);
	}
	if (form.Name() == "RevokeAdminOptionFor") {
		auto &option = form.Cast<ListParseResult>().Child<ListParseResult>(0).Child<ChoiceParseResult>(0).GetResult();
		return BuildGrantRole(transformer, form.Cast<ListParseResult>(), 3, true,
		                      absl::AsciiStrToUpper(option.Cast<KeywordParseResult>().keyword));
	}

	return BuildGrantRole(transformer, form.Cast<ListParseResult>(), 0, revoke, {});
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformGrantStatement(PEGTransformer &transformer,
                                                                        ParseResult &parse_result) {
	// 0:'GRANT' 1:LIST[ CHOICE(GrantTablePrivilege / GrantRoleMembership) ]
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &inner = list_pr.Child<ListParseResult>(1).Child<ChoiceParseResult>(0);
	return BuildGrant(transformer, inner, /*revoke=*/false);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformRevokeStatement(PEGTransformer &transformer,
                                                                         ParseResult &parse_result) {
	// 0:'REVOKE' 1:LIST[ CHOICE(RevokeTablePrivilege / RevokeRoleMembership) ]
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &inner = list_pr.Child<ListParseResult>(1).Child<ChoiceParseResult>(0);
	return BuildGrant(transformer, inner, /*revoke=*/true);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterDefaultPrivilegesStatement(PEGTransformer &transformer,
                                                                                         ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	// 0:'ALTER' 1:'DEFAULT' 2:'PRIVILEGES' 3:DefaultPrivForRole? 4:DefaultPrivInSchema?
	// 5:DefaultPrivAction
	auto defaults = std::make_unique<AlterPermissionsInfo>(CatalogType::DATABASE_ENTRY, QualifiedName());
	auto &info = *defaults;
	if (auto &for_opt = list_pr.Child<OptionalParseResult>(3); for_opt.HasResult()) {
		for (auto &role : PEGTransformerFactory::ExtractParseResultsFromList(
		         for_opt.GetResult().Cast<ListParseResult>().GetChild(2))) {
			info.for_roles.push_back(TransformOwnerRoleSpec(transformer, role.get()));
		}
	}
	if (auto &schema_opt = list_pr.Child<OptionalParseResult>(4); schema_opt.HasResult()) {
		// LIST(DefaultPrivInSchema): 0:'IN' 1:'SCHEMA' 2:List(QualifiedName)
		for (auto &schema : PEGTransformerFactory::ExtractParseResultsFromList(
		         schema_opt.GetResult().Cast<ListParseResult>().GetChild(2))) {
			info.default_schemas.push_back(QualifiedTableName(transformer, schema.get()));
		}
	}

	auto &action = list_pr.GetChild(5).Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	info.revoke = action.Name() == "DefaultPrivRevoke";
	auto &g = action.Cast<ListParseResult>();
	const auto objtype_of = [&](idx_t child) {
		auto &kw = g.GetChild(child)
		               .Cast<ListParseResult>()
		               .Child<ChoiceParseResult>(0)
		               .GetResult()
		               .Cast<KeywordParseResult>();
		return GrantObjectType(absl::AsciiStrToUpper(kw.keyword));
	};
	idx_t grantees_child;
	if (!info.revoke) {
		info.default_objtype = objtype_of(3);
		TransformPrivilegeList(transformer, g.GetChild(1), info);
		grantees_child = 5;
		info.with_grant_option = g.Child<OptionalParseResult>(6).HasResult();
	} else {
		info.option_only = g.Child<OptionalParseResult>(1).HasResult();
		info.default_objtype = objtype_of(4);
		TransformPrivilegeList(transformer, g.GetChild(2), info);
		grantees_child = 6;
		info.cascade = TransformCascade(g, 7);
	}

	for (auto &grantee : PEGTransformerFactory::ExtractParseResultsFromList(g.GetChild(grantees_child))) {
		info.grantees.push_back(TransformGrantee(transformer, grantee.get()));
	}
	return AlterStatementOf(std::move(defaults));
}

} // namespace duckdb
