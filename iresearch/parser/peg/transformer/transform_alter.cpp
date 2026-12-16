#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/peg/ast/add_column_entry.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/ast/column_constraint_entry.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/parsed_data/alter_job_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/default_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/alter_database_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/parsed_data/alter_schema_info.hpp"
#include "iresearch/parser/parsed_data/alter_sequence_info.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool IsSimpleDefaultValue(const ParsedExpression &val) {
	std::reference_wrapper<const ParsedExpression> constant(val);
	if (constant.get().GetExpressionClass() == ExpressionClass::CAST) {
		//! Check if the constant is wrapped in a cast
		auto &cast = constant.get().Cast<CastExpression>();
		if (cast.IsTryCast()) {
			//! To be safe, lets not accept try-cast
			return false;
		}
		constant = cast.Child();
	}
	return constant.get().GetExpressionClass() == ExpressionClass::CONSTANT;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterStatement(PEGTransformer &transformer,
                                                                        std::unique_ptr<AlterInfo> alter_options) {
	auto result = std::make_unique<AlterStatement>();
	result->info = std::move(alter_options);
	if (result->info->type != AlterType::ALTER_TABLE) {
		return std::move(result);
	}
	auto &alter_table = result->info->Cast<AlterTableInfo>();
	if (alter_table.alter_table_type != AlterTableType::ADD_COLUMN) {
		return std::move(result);
	}
	auto &add_column = alter_table.Cast<AddColumnInfo>();
	auto &column_entry = add_column.new_column;
	const auto follow_ups = add_column.add_column_constraints;
	if (follow_ups.explicit_null && (follow_ups.add_not_null || follow_ups.add_primary_key)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("conflicting NULL/NOT NULL declarations for column \"",
		                        column_entry.GetName().GetIdentifierName(), "\" of table \"",
		                        add_column.GetQualifiedName().Name().GetIdentifierName(), "\""));
	}
	std::unique_ptr<SQLStatement> serial_sequence;
	if (follow_ups.serial) {
		auto &table = add_column.GetQualifiedName();
		if (column_entry.HasDefaultValue()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("multiple default values specified for column \"",
			                        column_entry.GetName().GetIdentifierName(), "\" of table \"",
			                        table.Name().GetIdentifierName(), "\""));
		}
		auto sequence_name = table.WithName(Identifier(
		    absl::StrCat(table.Name().GetIdentifierName(), "_", column_entry.GetName().GetIdentifierName(), "_seq")));
		auto sequence = std::make_unique<CreateSequenceInfo>();
		sequence->SetQualifiedName(sequence_name);
		sequence->max_value = Value::MaximumValue(column_entry.Type()).GetValue<int64_t>();
		sequence->owned_by = table.Path();
		sequence->owned_by.push_back(column_entry.GetName());
		sequence->serial = true;
		auto create_sequence = std::make_unique<CreateStatement>();
		create_sequence->info = std::move(sequence);
		create_sequence->query = create_sequence->ToString();
		serial_sequence = std::move(create_sequence);
		std::vector<std::unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::String(sequence_name.ToString()));
		column_entry.SetDefaultValue(std::make_unique<FunctionExpression>(Identifier("nextval"), std::move(arguments)));
	}
	const bool materialize_default =
	    column_entry.HasDefaultValue() && !IsSimpleDefaultValue(column_entry.DefaultValue());
	if (!follow_ups.add_not_null && !follow_ups.add_unique && !follow_ups.add_primary_key && !materialize_default) {
		return std::move(result);
	}

	if (add_column.if_column_not_exists && !follow_ups.serial) {
		if (follow_ups.add_not_null) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding a NOT NULL column with IF NOT EXISTS is not supported"));
		}
		if (follow_ups.add_unique) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding a UNIQUE column with IF NOT EXISTS is not supported"));
		}
		if (follow_ups.add_primary_key) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding a PRIMARY KEY column with IF NOT EXISTS is not supported"));
		}
		// IF NOT EXISTS is not supported by the multi-statement rewrite - keep the plain ALTER
		return std::move(result);
	}

	auto alter_entry_data = add_column.GetAlterEntryData();
	auto column_name = column_entry.GetName();
	std::unique_ptr<MultiStatement> multi_statement;
	if (materialize_default) {
		auto null_column = column_entry.Copy();
		null_column.SetDefaultValue(ConstantExpression::Null());
		multi_statement = TransformAndMaterializeAlter(
		    alter_entry_data,
		    std::make_unique<AddColumnInfo>(add_column.GetAlterEntryData(), std::move(null_column),
		                             add_column.if_column_not_exists, AddColumnConstraints()),
		    column_name.GetIdentifierName(), column_entry.DefaultValue().Copy(), std::move(serial_sequence));
	} else {
		multi_statement = std::make_unique<MultiStatement>();
		add_column.add_column_constraints = AddColumnConstraints();
		AddToMultiStatement(multi_statement, std::move(result->info));
	}
	if (follow_ups.add_not_null) {
		AddToMultiStatement(multi_statement,
		                    std::make_unique<SetNotNullInfo>(alter_entry_data, std::vector<Identifier> {column_name}));
	}
	if (follow_ups.add_unique || follow_ups.add_primary_key) {
		std::vector<Identifier> unique_columns;
		unique_columns.push_back(column_name);
		auto unique_constraint = std::make_unique<UniqueConstraint>(std::move(unique_columns), follow_ups.add_primary_key);
		AddToMultiStatement(multi_statement,
		                    std::make_unique<AddConstraintInfo>(alter_entry_data, std::move(unique_constraint)));
	}
	return std::move(multi_statement);
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterTableStmt(PEGTransformer &transformer, const std::optional<bool> &if_exists,
                                               const bool &has_result, std::unique_ptr<BaseTableRef> base_table_name,
                                               std::vector<std::unique_ptr<AlterTableInfo>> alter_table_options) {
	if (alter_table_options.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Only one ALTER command per statement is supported"));
	}
	auto result = std::move(alter_table_options[0]);
	result->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	result->SetQualifiedName(base_table_name->GetQualifiedName());

	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSetSchemaStmt(PEGTransformer &transformer,
                                                                         const CatalogType &set_schema_entry_type,
                                                                         const std::optional<bool> &if_exists,
                                                                         std::unique_ptr<BaseTableRef> base_table_name,
                                                                         const Identifier &col_id) {
	AlterEntryData data(base_table_name->GetQualifiedName(),
	                    if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION);
	return std::make_unique<SetSchemaInfo>(set_schema_entry_type, data, col_id);
}

CatalogType PEGTransformerFactory::TransformSetSchemaDictionary(PEGTransformer &transformer) {
	return CatalogType::TOKENIZER_ENTRY;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRoutineSetSchemaStmt(PEGTransformer &transformer,
                                                                                ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto not_found = list_pr.Child<OptionalParseResult>(1).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                   : OnEntryNotFound::THROW_EXCEPTION;
	AlterEntryData data(transformer.Transform<QualifiedName>(list_pr.GetChild(2)), not_found);
	auto result = std::make_unique<SetSchemaInfo>(CatalogType::MACRO_ENTRY, data,
	                                       transformer.Transform<Identifier>(list_pr.GetChild(6)));
	TransformRoutineKind(list_pr.GetChild(0), result->include_functions, result->include_procedures);
	result->has_func_args =
	    TransformFunctionArgumentTypes(transformer, list_pr.Child<OptionalParseResult>(3), result->func_parameters);
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterDomainStmt(PEGTransformer &transformer,
                                                                      const QualifiedName &qualified_name,
                                                                      std::unique_ptr<AlterInfo> alter_domain_action) {
	alter_domain_action->SetQualifiedName(qualified_name);
	alter_domain_action->if_not_found = OnEntryNotFound::THROW_EXCEPTION;
	return alter_domain_action;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainSetDefault(PEGTransformer &transformer,
                                                                       std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<AlterDomainInfo>(AlterDomainType::SET_DEFAULT, AlterEntryData());
	result->default_value = std::move(expression);
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropDefault(PEGTransformer &transformer) {
	return std::make_unique<AlterDomainInfo>(AlterDomainType::DROP_DEFAULT, AlterEntryData());
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainSetNotNull(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ALTER DOMAIN ... SET NOT NULL is not supported"));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropNotNull(PEGTransformer &transformer) {
	return std::make_unique<AlterDomainInfo>(AlterDomainType::DROP_NOT_NULL, AlterEntryData());
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropConstraint(PEGTransformer &transformer,
                                                                           const std::optional<bool> &if_exists,
                                                                           const Identifier &identifier,
                                                                           const std::optional<bool> &drop_behavior) {
	auto result = std::make_unique<AlterDomainInfo>(AlterDomainType::DROP_CONSTRAINT, AlterEntryData());
	result->constraint_name = identifier.GetIdentifierName();
	result->constraint_if_exists = if_exists && *if_exists;
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainRenameConstraint(PEGTransformer &transformer,
                                                                             const Identifier &identifier,
                                                                             const Identifier &identifier_1) {
	auto result = std::make_unique<AlterDomainInfo>(AlterDomainType::RENAME_CONSTRAINT, AlterEntryData());
	result->constraint_name = identifier.GetIdentifierName();
	result->new_constraint_name = identifier_1.GetIdentifierName();
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformValidateConstraint(PEGTransformer &transformer,
                                                                         const Identifier &constraint_name) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ALTER DOMAIN ... VALIDATE CONSTRAINT is not supported"));
}

bool PEGTransformerFactory::TransformNotValid(PEGTransformer &transformer) {
	return true;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainSetSchema(PEGTransformer &transformer,
                                                                      const Identifier &col_id) {
	auto result = std::make_unique<SetSchemaInfo>(CatalogType::TYPE_ENTRY, AlterEntryData(), col_id);
	result->is_domain = true;
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainRename(PEGTransformer &transformer,
                                                                   const Identifier &identifier) {
	auto result = std::make_unique<AlterDomainInfo>(AlterDomainType::RENAME, AlterEntryData());
	result->new_name = identifier;
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterDatabaseStmt(PEGTransformer &transformer,
                                                                        const std::optional<bool> &if_exists,
                                                                        const Identifier &identifier,
                                                                        const Identifier &identifier_1) {
	OnEntryNotFound not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	auto catalog_name = identifier;
	auto new_name = identifier_1;
	auto result = std::make_unique<RenameDatabaseInfo>(catalog_name, new_name, not_found);
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterDatabaseConfigStmt(PEGTransformer &transformer,
                                                                              ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto result = std::make_unique<AlterDatabaseSettingsInfo>(transformer.Transform<Identifier>(list_pr.GetChild(1)));
	CollectConfigClause(transformer, list_pr.GetChild(2), result->set_config, result->reset_config,
	                    result->reset_all_config);
	return std::move(result);
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterDatabaseOptionsStmt(PEGTransformer &transformer, const Identifier &col_id,
                                                         const bool &has_result,
                                                         const std::vector<std::pair<std::string, Value>> &database_option) {
	auto result = std::make_unique<AlterDatabaseSettingsInfo>(col_id);
	for (auto &option : database_option) {
		const bool limit = option.first == "connection_limit";
		auto &set = limit ? result->set_connection_limit : result->set_allow_connections;
		if (set) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting or redundant options"));
		}
		set = true;
		if (limit) {
			result->connection_limit = IntegerValue::Get(option.second);
		} else {
			result->allow_connections = BooleanValue::Get(option.second);
		}
	}
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterViewStmt(PEGTransformer &transformer,
                                                                    const std::optional<bool> &if_exists,
                                                                    std::unique_ptr<BaseTableRef> base_table_name,
                                                                    std::unique_ptr<AlterTableInfo> rename_alter) {
	auto rename_table = irs::utils::downCast<RenameTableInfo>(std::move(rename_alter));
	auto result = std::make_unique<RenameViewInfo>(AlterEntryData(), rename_table->new_table_name);
	result->SetQualifiedName(base_table_name->GetQualifiedName());
	result->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSchemaStmt(PEGTransformer &transformer,
                                                                      const std::optional<bool> &if_exists,
                                                                      const QualifiedName &qualified_name,
                                                                      std::unique_ptr<AlterTableInfo> alter_schema_options) {
	// the new schema is stored in the Schema() slot, matching the layout used by CreateSchemaInfo
	auto if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	AlterEntryData data(QualifiedName(qualified_name.Path(), Identifier()), if_not_found);
	switch (alter_schema_options->alter_table_type) {
	case AlterTableType::SET_TABLE_OPTIONS: {
		auto &set_options = alter_schema_options->Cast<SetTableOptionsInfo>();
		return std::make_unique<SetSchemaOptionsInfo>(data, std::move(set_options.table_options));
	}
	case AlterTableType::RESET_TABLE_OPTIONS: {
		auto &reset_options = alter_schema_options->Cast<ResetTableOptionsInfo>();
		return std::make_unique<ResetSchemaOptionsInfo>(data, std::move(reset_options.table_options));
	}
	case AlterTableType::RENAME_TABLE: {
		auto &rename = alter_schema_options->Cast<RenameTableInfo>();
		return std::make_unique<RenameSchemaInfo>(data, rename.new_table_name);
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Altering schemas is not yet supported"));
	}
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobStmt(PEGTransformer &transformer,
                                                                   const std::optional<bool> &if_exists,
                                                                   const QualifiedName &qualified_name,
                                                                   std::unique_ptr<AlterInfo> alter_job_action) {
	alter_job_action->SetQualifiedName(qualified_name);
	alter_job_action->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return alter_job_action;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobRename(PEGTransformer &transformer,
                                                                     const Identifier &col_id) {
	auto result = std::make_unique<AlterJobInfo>(AlterJobType::RENAME, AlterEntryData());
	result->new_name = col_id;
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobSuspend(PEGTransformer &transformer) {
	return std::make_unique<AlterJobInfo>(AlterJobType::SUSPEND, AlterEntryData());
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobResume(PEGTransformer &transformer) {
	return std::make_unique<AlterJobInfo>(AlterJobType::RESUME, AlterEntryData());
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobSetSchedule(PEGTransformer &transformer,
                                                                          JobScheduleInfo job_schedule) {
	auto result = std::make_unique<AlterJobInfo>(AlterJobType::SET_SCHEDULE, AlterEntryData());
	result->parsed_schedule = std::make_unique<JobScheduleInfo>(std::move(job_schedule));
	return std::move(result);
}

// AlterIndexStmt <- 'INDEX' IfExists? BaseTableName AlterIndexAlter
std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterIndexStmt(PEGTransformer &transformer,
                                                                     const std::optional<bool> &if_exists,
                                                                     std::unique_ptr<BaseTableRef> base_table_name,
                                                                     std::unique_ptr<AlterTableInfo> alter_index_alter) {
	AlterEntryData data(base_table_name->GetQualifiedName(),
	                    if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION);
	switch (alter_index_alter->alter_table_type) {
	case AlterTableType::SET_TABLE_OPTIONS: {
		auto &set_info = alter_index_alter->Cast<SetTableOptionsInfo>();
		case_insensitive_map_t<Value> options;
		for (auto &option : set_info.table_options) {
			auto &value = *option.second;
			if (value.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			    !value.Cast<ColumnRefExpression>().IsQualified()) {
				options.emplace(option.first,
				                Value(value.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()));
				continue;
			}
			if (value.GetExpressionClass() != ExpressionClass::CONSTANT) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Alter index option must be a constant value"));
			}
			options.emplace(option.first, value.Cast<ConstantExpression>().GetLiteral().ToValue());
		}
		return std::make_unique<SetIndexOptionsInfo>(data, std::move(options));
	}
	case AlterTableType::RESET_TABLE_OPTIONS: {
		auto &reset_info = alter_index_alter->Cast<ResetTableOptionsInfo>();
		return std::make_unique<ResetIndexOptionsInfo>(data, std::move(reset_info.table_options));
	}
	case AlterTableType::RENAME_TABLE:
		return std::make_unique<RenameIndexInfo>(data,
		                                                  alter_index_alter->Cast<RenameTableInfo>().new_table_name);
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("unsupported ALTER INDEX action"));
	}
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterFunctionStmt(PEGTransformer &transformer,
                                                                        ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto rename_info = irs::utils::downCast<RenameTableInfo>(
	    transformer.Transform<std::unique_ptr<AlterTableInfo>>(list_pr.GetChild(4)));
	auto not_found = list_pr.Child<OptionalParseResult>(1).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                   : OnEntryNotFound::THROW_EXCEPTION;
	AlterEntryData data(transformer.Transform<QualifiedName>(list_pr.GetChild(2)), not_found);
	auto result = std::make_unique<RenameScalarFunctionInfo>(data, rename_info->new_table_name);
	TransformRoutineKind(list_pr.GetChild(0), result->include_functions, result->include_procedures);
	result->has_func_args =
	    TransformFunctionArgumentTypes(transformer, list_pr.Child<OptionalParseResult>(3), result->func_parameters);
	return std::move(result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSequenceStmt(PEGTransformer &transformer,
                                                                        const std::optional<bool> &if_exists,
                                                                        const QualifiedName &qualified_sequence_name,
                                                                        std::unique_ptr<AlterInfo> alter_sequence_options) {
	alter_sequence_options->SetQualifiedName(qualified_sequence_name);
	alter_sequence_options->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return alter_sequence_options;
}

QualifiedName PEGTransformerFactory::TransformQualifiedSequenceName(PEGTransformer &transformer,
                                                                    const std::optional<Identifier> &catalog_qualification,
                                                                    const std::optional<Identifier> &schema_qualification,
                                                                    const Identifier &sequence_name) {
	// The grammar greedily fills the catalog qualifier first, so a 2-part name "a.b" arrives as catalog="a"
	// with no schema. Store the qualifiers as a plain schema path: a lone qualifier becomes the schema, and the
	// binder's BindSchemaOrCatalog promotes it to a catalog if it names an attached database.
	std::vector<Identifier> schema_path;
	if (catalog_qualification) {
		schema_path.push_back(*catalog_qualification);
	}
	if (schema_qualification) {
		schema_path.push_back(*schema_qualification);
	}
	return QualifiedName(std::move(schema_path), sequence_name);
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformRenameAlterSequenceOptions(PEGTransformer &transformer,
                                                           std::unique_ptr<AlterTableInfo> rename_alter) {
	auto &rename = rename_alter->Cast<RenameTableInfo>();
	return std::make_unique<RenameSequenceInfo>(AlterEntryData(), rename.new_table_name);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformSetSequenceOption(
    PEGTransformer &transformer, std::vector<std::pair<std::string, std::unique_ptr<SequenceOption>>> alter_sequence_option) {
	bool has_owned = false;
	std::unique_ptr<AlterInfo> owned_info;
	std::unique_ptr<AlterInfo> restart_info;
	for (auto &seq_option : alter_sequence_option) {
		if (seq_option.first == "restart") {
			if (restart_info) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting or redundant options"));
			}
			auto restart = irs::utils::downCast<ValueSequenceOption>(std::move(seq_option.second));
			restart_info = std::make_unique<RestartSequenceInfo>(
			    AlterEntryData(), restart->value.IsNull() ? std::optional<int64_t>() : restart->value.GetValue<int64_t>());
		} else if (seq_option.first == "owned") {
			if (has_owned) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Owned by value should be passed at most once"));
			}
			has_owned = true;
			auto owned_by = irs::utils::downCast<QualifiedSequenceOption>(std::move(seq_option.second));
			auto &owner = owned_by->qualified_name;
			auto schema =
			    owner.Name().empty() || !owner.Schema().empty() ? owner.Schema() : Identifier::DefaultSchema();
			auto ownership =
			    std::make_unique<ChangeOwnershipInfo>(CatalogType::SEQUENCE_ENTRY, AlterEntryData(), schema, owner.Name());
			for (auto &part : owner.Path()) {
				if (!part.empty()) {
					ownership->owner_path.push_back(part);
				}
			}
			owned_info = std::move(ownership);
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER SEQUENCE option not yet supported"));
		}
	}
	if (owned_info && restart_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("ALTER SEQUENCE cannot combine OWNED BY and RESTART"));
	}
	if (owned_info) {
		return owned_info;
	}
	return restart_info;
}

std::pair<std::string, std::unique_ptr<SequenceOption>>
PEGTransformerFactory::TransformSeqRestart(PEGTransformer &transformer,
                                           std::optional<std::unique_ptr<ParsedExpression>> seq_restart_value) {
	if (!seq_restart_value) {
		return std::make_pair("restart", std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_START, Value()));
	}
	auto expression = std::move(*seq_restart_value);
	if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto func_expr = irs::utils::downCast<FunctionExpression>(std::move(expression));
		if (func_expr->FunctionName() != "-" || func_expr->GetArguments().size() != 1 ||
		    func_expr->GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
		}
		auto &literal = func_expr->GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral();
		if (!literal.IsNumeric()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
		}
		expression = ConstantExpression::FromLiteral(literal.Negate());
	}
	if (expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	auto value = expression->Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected constant expression."));
	}
	return std::make_pair("restart", std::make_unique<ValueSequenceOption>(SequenceInfo::SEQ_START, std::move(value)));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformSeqRestartValue(PEGTransformer &transformer,
                                                                             const bool &has_result,
                                                                             std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

void PEGTransformerFactory::AddToMultiStatement(const std::unique_ptr<MultiStatement> &multi_statement,
                                                std::unique_ptr<AlterInfo> alter_info) {
	auto alter_statement = std::make_unique<AlterStatement>();
	alter_statement->info = std::move(alter_info);
	alter_statement->query = alter_statement->ToString();
	multi_statement->statements.push_back(std::move(alter_statement));
}

void PEGTransformerFactory::AddUpdateToMultiStatement(const std::unique_ptr<MultiStatement> &multi_statement,
                                                      const std::string &column_name, const AlterEntryData &table_data,
                                                      const std::unique_ptr<ParsedExpression> &original_expression) {
	auto update_statement = std::make_unique<UpdateStatement>();
	auto &node = *update_statement->node;
	node.prioritize_table_when_binding = true;

	auto table_ref = std::make_unique<BaseTableRef>();
	table_ref->SetQualifiedName(table_data.GetQualifiedName());
	node.table = std::move(table_ref);

	auto set_info = std::make_unique<UpdateSetInfo>();
	set_info->columns.emplace_back(column_name);
	set_info->expressions.push_back(original_expression->Copy());
	node.set_info = std::move(set_info);

	update_statement->query = update_statement->ToString();
	update_statement->query += ";";
	multi_statement->statements.push_back(std::move(update_statement));
}

std::unique_ptr<MultiStatement> PEGTransformerFactory::TransformAndMaterializeAlter(
    AlterEntryData &data, std::unique_ptr<AlterInfo> info_with_null_placeholder, const std::string &column_name,
    std::unique_ptr<ParsedExpression> expression, std::unique_ptr<SQLStatement> before_update) {
	auto multi_statement = std::make_unique<MultiStatement>();
	/* Here we do a workaround that consists of the following statements:
	 *	 1. `ALTER TABLE t ADD COLUMN col <type> DEFAULT NULL;`
	 *	 2. `ALTER TABLE t ALTER col SET DEFAULT <expression>;`
	 *	 3. `UPDATE t SET col = DEFAULT;`

	 *
	 * This workaround exists because, when statements like this were executed:
	 *	`ALTER TABLE ... ADD COLUMN ... DEFAULT <expression>`
	 * the WAL replay would re-run the default expression, and with expressions such as RANDOM or CURRENT_TIMESTAMP, the
	 * value would be different from that of the original run. By now doing an UPDATE in statement 3, we force
	 * materialization of these values for all existing rows, which makes WAL replays consistent.
	 */

	// 1. `ALTER TABLE t ADD COLUMN col <type> DEFAULT NULL;`
	AddToMultiStatement(multi_statement, std::move(info_with_null_placeholder));
	if (before_update) {
		multi_statement->statements.push_back(std::move(before_update));
	}

	// 2. `ALTER TABLE t ALTER u SET DEFAULT <expression>;`
	AddToMultiStatement(multi_statement, std::make_unique<SetDefaultInfo>(data, std::vector<Identifier> {Identifier(column_name)},
	                                                               std::move(expression)));

	// 3. `UPDATE t SET u = DEFAULT;`
	AddUpdateToMultiStatement(multi_statement, column_name, data, std::make_unique<DefaultExpression>());

	return multi_statement;
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformAddColumn(PEGTransformer &transformer,
                                                                     const bool &has_result,
                                                                     const std::optional<bool> &if_not_exists,
                                                                     AddColumnEntry add_column_entry) {
	auto column_definition = ColumnDefinition(add_column_entry.column_path.back(), add_column_entry.type);
	if (add_column_entry.default_value) {
		column_definition.SetDefaultValue(std::move(add_column_entry.default_value));
	}
	column_definition.SetCompressionType(add_column_entry.compression_type);
	column_definition.SetCompressionLevel(add_column_entry.compression_level);

	std::unique_ptr<AlterTableInfo> result;
	auto if_not_exists_value = if_not_exists.has_value();

	if (add_column_entry.column_path.size() == 1) {
		result = std::make_unique<AddColumnInfo>(AlterEntryData(), std::move(column_definition), if_not_exists_value,
		                                  add_column_entry.add_column_constraints);
	} else {
		if (add_column_entry.add_column_constraints.add_not_null) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding NOT NULL constraints to nested fields is not supported"));
		}
		if (add_column_entry.add_column_constraints.add_unique) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding UNIQUE constraints to nested fields is not supported"));
		}
		if (add_column_entry.add_column_constraints.add_primary_key) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding PRIMARY KEY constraints to nested fields is not supported"));
		}
		if (add_column_entry.compression_type != CompressionType::COMPRESSION_AUTO) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Adding compression to nested fields is not supported"));
		}
		const auto parent_path =
		    std::vector<Identifier>(add_column_entry.column_path.begin(), add_column_entry.column_path.end() - 1);
		result =
		    std::make_unique<AddFieldInfo>(AlterEntryData(), parent_path, std::move(column_definition), if_not_exists_value);
	}
	return result;
}

AddColumnEntry PEGTransformerFactory::TransformAddColumnEntry(
    PEGTransformer &transformer, const std::vector<std::string> &dotted_identifier, const std::optional<LogicalType> &type,
    std::optional<GeneratedColumnDefinition> generated_column, std::optional<std::vector<ColumnConstraintEntry>> column_constraint) {
	AddColumnEntry new_column;
	new_column.column_path = StringsToIdentifiers(dotted_identifier);
	bool has_type = type.has_value();
	bool has_generated = generated_column && generated_column->expr != nullptr;
	// TODO(Dtenwolde) this checking logic should be moved to the binder
	if (!has_type && !has_generated) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Column definition requires a type or generated expression"));
	}
	if (has_generated) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Adding generated columns after table creation is not supported yet"));
	}
	if (type) {
		new_column.type = *type;
	}
	if (column_constraint) {
		for (auto &constraint : *column_constraint) {
			if (!constraint.constraint_type_info.name.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Named constraints on a column added by ALTER TABLE are not supported yet"));
			}
			auto constraint_type =
			    constraint.constraint ? constraint.constraint->type : constraint.constraint_type_info.type;
			if (constraint.constraint_name == "DefaultValue") {
				if (new_column.default_value) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Cannot define a default value twice"));
				}
				new_column.default_value = std::move(constraint.expression);
			} else if (constraint_type == ConstraintType::NOT_NULL) {
				new_column.add_column_constraints.add_not_null = true;
			} else if (constraint.constraint_name == "NotNullConstraint") {
				new_column.add_column_constraints.explicit_null = true;
			} else if (constraint_type == ConstraintType::UNIQUE &&
			           constraint.constraint_type_info.check_mode == ConstraintCheckMode::DEFAULT) {
				if (constraint.constraint_type_info.is_primary_key) {
					new_column.add_column_constraints.add_primary_key = true;
				} else {
					new_column.add_column_constraints.add_unique = true;
				}
			} else if (constraint_type == ConstraintType::UNIQUE) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Adding columns with deferrable ",
				                        constraint.constraint_type_info.is_primary_key ? "PRIMARY KEY" : "UNIQUE",
				                        " constraints is not supported yet"));
			} else if (constraint_type == ConstraintType::CHECK) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Adding columns with CHECK constraints is not supported yet"));
			} else if (constraint_type == ConstraintType::FOREIGN_KEY) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Adding columns with FOREIGN KEY constraints is not supported yet"));
			} else if (constraint.constraint_name == "ColumnCompression") {
				new_column.compression_type = constraint.compression_type;
				new_column.compression_level = constraint.compression_level;
				if (new_column.compression_type == CompressionType::COMPRESSION_AUTO) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					                ERR_MSG("Unrecognized option for column compression"));
				}
			} else if (constraint.constraint_name == "ColumnCollation") {
				new_column.type = ApplyColumnCollation(new_column.type, std::move(constraint.expression));
			}
		}
	}
	if (TransformSerialType(new_column.type)) {
		new_column.add_column_constraints.serial = true;
		new_column.add_column_constraints.add_not_null = true;
	}
	return new_column;
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformDropColumn(
    PEGTransformer &transformer, const bool &has_result, const std::optional<bool> &if_exists,
    std::unique_ptr<ColumnRefExpression> nested_column_name, const std::optional<bool> &drop_behavior) {
	auto if_exists_value = if_exists.has_value();
	auto drop_behavior_value = drop_behavior ? *drop_behavior : false;
	if (nested_column_name->ColumnNames().size() == 1) {
		auto result =
		    std::make_unique<RemoveColumnInfo>(AlterEntryData(), nested_column_name->ColumnNames()[0].GetIdentifierName(),
		                                if_exists_value, drop_behavior_value);
		return std::move(result);
	}
	auto result = std::make_unique<RemoveFieldInfo>(AlterEntryData(), nested_column_name->ColumnNames(), if_exists_value,
	                                         drop_behavior_value);
	return std::move(result);
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformAlterColumn(PEGTransformer &transformer, const bool &has_result,
                                            std::unique_ptr<ColumnRefExpression> nested_column_name,
                                            std::unique_ptr<AlterTableInfo> alter_column_entry) {
	auto column_path = nested_column_name->ColumnNames();
	if (alter_column_entry->alter_table_type == AlterTableType::SET_DEFAULT) {
		auto set_default_entry = irs::utils::downCast<SetDefaultInfo>(std::move(alter_column_entry));
		set_default_entry->column_path = column_path;
		return std::move(set_default_entry);
	} else if (alter_column_entry->alter_table_type == AlterTableType::DROP_NOT_NULL) {
		auto drop_not_null = irs::utils::downCast<DropNotNullInfo>(std::move(alter_column_entry));
		drop_not_null->column_path = column_path;
		return std::move(drop_not_null);
	} else if (alter_column_entry->alter_table_type == AlterTableType::SET_NOT_NULL) {
		auto set_not_null = irs::utils::downCast<SetNotNullInfo>(std::move(alter_column_entry));
		set_not_null->column_path = column_path;
		return std::move(set_not_null);
	} else if (alter_column_entry->alter_table_type == AlterTableType::SET_COLUMN_COMPRESSION) {
		if (nested_column_name->ColumnNames().size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("SET COMPRESSION is not supported on a struct field"));
		}
		auto set_compression = irs::utils::downCast<SetColumnCompressionInfo>(std::move(alter_column_entry));
		set_compression->column_name = nested_column_name->ColumnNames()[0];
		return std::move(set_compression);
	} else if (alter_column_entry->alter_table_type == AlterTableType::ALTER_COLUMN_TYPE) {
		auto change_column_type = irs::utils::downCast<ChangeColumnTypeInfo>(std::move(alter_column_entry));
		change_column_type->column_path = column_path;
		return std::move(change_column_type);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized type for alter column encountered"));
	}
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformDropDefault(PEGTransformer &transformer) {
	return std::make_unique<SetDefaultInfo>(AlterEntryData(), std::vector<Identifier> {}, nullptr);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformChangeNullability(PEGTransformer &transformer,
                                                                             const std::string &drop_or_set) {
	if (absl::EqualsIgnoreCase(drop_or_set, "drop")) {
		return std::make_unique<DropNotNullInfo>(AlterEntryData(), std::vector<Identifier> {});
	} else {
		return std::make_unique<SetNotNullInfo>(AlterEntryData(), std::vector<Identifier> {});
	}
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformAlterType(
    PEGTransformer &transformer, const bool &has_result, const std::optional<LogicalType> &type,
    std::optional<ColumnConstraintEntry> column_collation, std::optional<std::unique_ptr<ParsedExpression>> using_expression) {
	if (!type && !using_expression) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Omitting the type is only possible in combination with USING"));
	}
	auto alter_type = type ? *type : LogicalType::UNKNOWN;
	if (column_collation) {
		alter_type = ApplyColumnCollation(type, std::move(column_collation->expression));
	}
	std::unique_ptr<ParsedExpression> expression;
	if (using_expression) {
		expression = std::move(*using_expression);
	}
	return std::make_unique<ChangeColumnTypeInfo>(AlterEntryData(), std::vector<Identifier> {}, alter_type, std::move(expression));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformUsingExpression(PEGTransformer &transformer,
                                                                             std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformAddDefault(PEGTransformer &transformer,
                                                                      std::unique_ptr<ParsedExpression> expression) {
	return std::make_unique<SetDefaultInfo>(AlterEntryData(), std::vector<Identifier> {}, std::move(expression));
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformRenameColumn(PEGTransformer &transformer, const bool &has_result,
                                             std::unique_ptr<ColumnRefExpression> nested_column_name,
                                             const Identifier &identifier) {
	if (nested_column_name->ColumnNames().size() == 1) {
		auto result = std::make_unique<RenameColumnInfo>(AlterEntryData(), nested_column_name->ColumnNames()[0], identifier);
		return std::move(result);
	}
	auto result = std::make_unique<RenameFieldInfo>(AlterEntryData(), nested_column_name->ColumnNames(), identifier);
	return std::move(result);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformRenameAlter(PEGTransformer &transformer,
                                                                       const Identifier &identifier) {
	return std::make_unique<RenameTableInfo>(AlterEntryData(), identifier);
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformSetPartitionedBy(PEGTransformer &transformer,
                                                 std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return std::make_unique<SetPartitionedByInfo>(AlterEntryData(), std::move(expression));
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformResetPartitionedBy(PEGTransformer &transformer) {
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	return std::make_unique<SetPartitionedByInfo>(AlterEntryData(), std::move(partition_keys));
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformAddConstraint(PEGTransformer &transformer,
                                                                         std::unique_ptr<Constraint> top_level_constraint) {
	return std::make_unique<AddConstraintInfo>(AlterEntryData(), std::move(top_level_constraint));
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformDropConstraint(PEGTransformer &transformer,
                                                                          const std::optional<bool> &if_exists,
                                                                          const Identifier &identifier,
                                                                          const std::optional<bool> &drop_behavior) {
	bool cascade = drop_behavior.has_value() && *drop_behavior;
	return std::make_unique<DropConstraintInfo>(AlterEntryData(), identifier.GetIdentifierName(), if_exists.has_value(),
	                                     cascade);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformRenameConstraint(PEGTransformer &transformer,
                                                                            const Identifier &identifier,
                                                                            const Identifier &identifier_1) {
	return std::make_unique<RenameConstraintInfo>(AlterEntryData(), identifier.GetIdentifierName(),
	                                       identifier_1.GetIdentifierName());
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformSetSortedBy(PEGTransformer &transformer,
                                                                       std::vector<OrderByNode> order_by_expressions) {
	auto result = std::make_unique<SetSortedByInfo>(AlterEntryData(), std::move(order_by_expressions));
	return std::move(result);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformResetSortedBy(PEGTransformer &transformer) {
	std::vector<OrderByNode> order_by_exprs;
	auto result = std::make_unique<SetSortedByInfo>(AlterEntryData(), std::move(order_by_exprs));
	return std::move(result);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformSetTablespace(PEGTransformer &transformer,
                                                                         const Identifier &col_id) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("SET TABLESPACE is not supported"));
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformSetOptions(PEGTransformer &transformer,
                                           case_insensitive_map_t<std::unique_ptr<ParsedExpression>> rel_option_list) {
	return std::make_unique<SetTableOptionsInfo>(AlterEntryData(), std::move(rel_option_list));
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformResetOptions(PEGTransformer &transformer,
                                             case_insensitive_map_t<std::unique_ptr<ParsedExpression>> rel_option_list) {
	identifier_set_t option_names;
	for (auto &opt : rel_option_list) {
		if (!opt.second) {
			option_names.insert(Identifier(opt.first));
			continue;
		}
		if (opt.second->GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Reset option \"", opt.first, "\" cannot set any value. Did you mean to use SET?"));
		}
		auto &const_expr = opt.second->Cast<ConstantExpression>();
		if (!const_expr.GetLiteral().IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Reset option \"", opt.first, "\" cannot set any value. Did you mean to use SET?"));
		}
		option_names.insert(Identifier(opt.first));
	}
	return std::make_unique<ResetTableOptionsInfo>(AlterEntryData(), std::move(option_names));
}

std::unique_ptr<ColumnRefExpression> PEGTransformerFactory::TransformNestedColumnName(
    PEGTransformer &transformer, const std::optional<std::vector<Identifier>> &identifier_dot, const Identifier &column_name) {
	std::vector<Identifier> column_names;
	if (identifier_dot) {
		column_names = *identifier_dot;
	}
	column_names.push_back(column_name);
	return std::make_unique<ColumnRefExpression>(column_names);
}

Identifier PEGTransformerFactory::TransformIdentifierDot(PEGTransformer &transformer, const Identifier &identifier) {
	return identifier;
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformEnableTrigger(PEGTransformer &transformer,
                                                                         const std::optional<std::string> &trigger_fire_mode,
                                                                         const Identifier &trigger_target) {
	auto firing = TriggerFiring::ORIGIN;
	if (trigger_fire_mode) {
		firing = *trigger_fire_mode == "replica" ? TriggerFiring::REPLICA : TriggerFiring::ALWAYS;
	}
	return std::make_unique<SetTriggerFiringInfo>(AlterEntryData(), trigger_target, firing);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformDisableTrigger(PEGTransformer &transformer,
                                                                          const Identifier &trigger_target) {
	return std::make_unique<SetTriggerFiringInfo>(AlterEntryData(), trigger_target, TriggerFiring::DISABLED);
}

std::string PEGTransformerFactory::TransformReplicaFireMode(PEGTransformer &transformer) {
	return "replica";
}

std::string PEGTransformerFactory::TransformAlwaysFireMode(PEGTransformer &transformer) {
	return "always";
}

Identifier PEGTransformerFactory::TransformAllTriggers(PEGTransformer &transformer) {
	return Identifier();
}

Identifier PEGTransformerFactory::TransformUserTriggers(PEGTransformer &transformer) {
	return Identifier();
}

std::string PEGTransformerFactory::TransformDropNullability(PEGTransformer &transformer) {
	return "drop";
}

std::string PEGTransformerFactory::TransformSetNullability(PEGTransformer &transformer) {
	return "set";
}

} // namespace duckdb
