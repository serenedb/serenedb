#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateDatabaseStatement(
    PEGTransformer &transformer, const std::optional<bool> &if_not_exists, const Identifier &catalog_name,
    std::optional<case_insensitive_map_t<Value>> create_database_options,
    std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_list,
    const std::optional<Identifier> &database_tablespace) {
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateDatabaseInfo>();
	info->SetName(catalog_name);
	if (create_database_options) {
		for (auto &option : *create_database_options) {
			if (option.first == "connection_limit") {
				info->connection_limit = IntegerValue::Get(option.second);
			} else if (option.first == "allow_connections") {
				info->allow_connections = BooleanValue::Get(option.second);
			} else {
				info->owner = Identifier(StringValue::Get(option.second));
			}
		}
	}
	if (with_list) {
		for (auto &option : *with_list) {
			auto name = absl::AsciiStrToLower(option.first);
			if (name != "block_size" && name != "row_group_size") {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("option \"", option.first, "\" not recognized"));
			}
			if (option.second->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("CREATE DATABASE option \"", option.first, "\" must be a constant"));
			}
			auto value = option.second->Cast<ConstantExpression>().GetLiteral().ToValue();
			if (value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("CREATE DATABASE option \"", option.first, "\" needs a value"));
			}
			info->options[name] = value;
		}
	}
	if (database_tablespace) {
		info->tablespace = *database_tablespace;
	}
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropDatabaseStatement(
    PEGTransformer &transformer, const std::optional<bool> &if_exists, const Identifier &catalog_name,
    const std::optional<bool> &drop_database_force, const std::optional<bool> &drop_behavior) {
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::DATABASE_ENTRY;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->cascade = drop_behavior && *drop_behavior;
	return MakeDropStatement(std::move(info), {QualifiedName(catalog_name)});
}

bool PEGTransformerFactory::TransformDropDatabaseForce(PEGTransformer &transformer) {
	return true;
}

case_insensitive_map_t<Value>
PEGTransformerFactory::TransformCreateDatabaseOptions(PEGTransformer &transformer, const bool &has_result,
                                                      const std::vector<std::pair<std::string, Value>> &create_database_option) {
	case_insensitive_map_t<Value> result;
	for (auto &option : create_database_option) {
		if (!result.emplace(option.first, option.second).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting or redundant options"));
		}
	}
	return result;
}

std::pair<std::string, Value> PEGTransformerFactory::TransformCreateDatabaseOwner(PEGTransformer &transformer,
                                                                        const std::string &database_owner_name) {
	return {"owner", Value(database_owner_name)};
}

std::string PEGTransformerFactory::TransformDatabaseOwnerName(PEGTransformer &transformer, const bool &has_result,
                                                         const Identifier &col_id) {
	return col_id.GetIdentifierName();
}

} // namespace duckdb
