#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/alter_job_info.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/alter_schema_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/comment_on_column_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_subscription_info.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/constraints/bound_unique_constraint.hpp"
#include "iresearch/planner/operator/logical_create.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_alter.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundStatement Binder::BindAlterAddIndex(BoundStatement &result, CatalogEntry &entry,
                                         std::unique_ptr<AlterInfo> alter_info) {
	if (entry.type != CatalogType::TABLE_ENTRY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Cannot execute the `ALTER TABLE` statement on `", CatalogTypeToString(entry.type),
		                        "`, only `Table` entries are accepted."));
	}
	auto &table_info = alter_info->Cast<AlterTableInfo>();
	auto &constraint_info = table_info.Cast<AddConstraintInfo>();
	auto &table = entry.Cast<TableCatalogEntry>();
	auto &column_list = table.GetColumns();

	auto bound_constraint =
	    BindUniqueConstraint(*constraint_info.constraint, table_info.GetQualifiedName().Name(), column_list);
	auto &bound_unique = bound_constraint->Cast<BoundUniqueConstraint>();
	const auto existing_pk = table.GetPrimaryKey();
	if (bound_unique.is_primary_key && existing_pk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
		                ERR_MSG("table ", SQLQuotedIdentifier::ToString(table.name), " can have only one primary key: ",
		                        existing_pk->ToString()));
	}
	auto &unique_constraint = constraint_info.constraint->Cast<UniqueConstraint>();

	// Create the CreateIndexInfo.
	auto create_index_info = std::make_unique<CreateIndexInfo>();
	create_index_info->table = table_info.GetQualifiedName().Name();
	create_index_info->index_type = "ART";
	create_index_info->constraint_type = unique_constraint.GetIndexConstraintType();

	for (const auto &physical_index : bound_unique.keys) {
		auto &col = column_list.GetColumn(physical_index);
		std::unique_ptr<ParsedExpression> parsed =
		    std::make_unique<ColumnRefExpression>(col.GetName(), table_info.GetQualifiedName().Name());
		create_index_info->expressions.push_back(parsed->Copy());
		create_index_info->parsed_expressions.push_back(parsed->Copy());
	}

	auto index_name = unique_constraint.GetName(table_info.GetQualifiedName().Name());
	create_index_info->SetIndexName(index_name);
	D_ASSERT(!create_index_info->GetIndexName().empty());

	// Plan the table scan.
	TableDescription table_description(table_info.GetQualifiedName());
	auto table_ref = std::make_unique<BaseTableRef>(table_description);
	auto bound_table = Bind(*table_ref);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("can only add an index to a base table"));
	}
	auto &get = bound_table.plan->Cast<LogicalGet>();
	get.names = StringsToIdentifiers(column_list.GetColumnNames());

	auto alter_table_info = irs::utils::downCast<AlterTableInfo>(std::move(alter_info));
	result.plan = table.catalog.BindAlterAddIndex(*this, table, std::move(bound_table.plan),
	                                              std::move(create_index_info), std::move(alter_table_info));
	return std::move(result);
}

static void BindAlterTypes(Binder &binder, AlterInfo &info, optional_ptr<Catalog> catalog) {
	auto require_usage = [&](const LogicalType &type) {
		if (catalog) {
			binder.RequireTypeUsage(type, *catalog);
		}
	};
	if (info.type == AlterType::ALTER_TABLE) {
		auto &table_info = info.Cast<AlterTableInfo>();
		switch (table_info.alter_table_type) {
		case AlterTableType::ADD_COLUMN: {
			auto &add_info = table_info.Cast<AddColumnInfo>();
			binder.BindLogicalType(add_info.new_column.TypeMutable());
			require_usage(add_info.new_column.Type());
		} break;
		case AlterTableType::ADD_FIELD: {
			auto &add_info = table_info.Cast<AddFieldInfo>();
			binder.BindLogicalType(add_info.new_field.TypeMutable());
			require_usage(add_info.new_field.Type());
		} break;
		case AlterTableType::ALTER_COLUMN_TYPE: {
			auto &alter_column_info = table_info.Cast<ChangeColumnTypeInfo>();
			binder.BindLogicalType(alter_column_info.target_type);
			require_usage(alter_column_info.target_type);
			if (!alter_column_info.expression) {
				// without USING, the column is cast to the target type
				alter_column_info.expression = std::make_unique<CastExpression>(
				    alter_column_info.target_type, std::make_unique<ColumnRefExpression>(alter_column_info.column_path));
			}
		} break;
		default:
			break;
		}
	}
	if (info.type == AlterType::ALTER_JOB) {
		auto &job_info = info.Cast<AlterJobInfo>();
		if (job_info.alter_job_type == AlterJobType::SET_SCHEDULE) {
			binder.BindJobSchedule(job_info.schedule, job_info.parsed_schedule);
		}
	}
}

static void QualifyAlterUserFunctions(Binder &binder, const SchemaCatalogEntry &schema, AlterInfo &info) {
	if (info.type == AlterType::ALTER_DOMAIN) {
		auto &domain_info = info.Cast<AlterDomainInfo>();
		if (domain_info.alter_domain_type == AlterDomainType::SET_DEFAULT) {
			binder.QualifyUserFunctions(schema, *domain_info.default_value);
		} else if (domain_info.alter_domain_type == AlterDomainType::ADD_CONSTRAINT) {
			binder.QualifyUserFunctions(schema, *domain_info.constraint->Cast<CheckConstraint>().expression);
		}
		return;
	}
	if (info.type != AlterType::ALTER_TABLE) {
		return;
	}
	auto &table_info = info.Cast<AlterTableInfo>();
	switch (table_info.alter_table_type) {
	case AlterTableType::ADD_COLUMN:
		binder.QualifyUserFunctions(schema, table_info.Cast<AddColumnInfo>().new_column);
		break;
	case AlterTableType::ADD_FIELD:
		binder.QualifyUserFunctions(schema, table_info.Cast<AddFieldInfo>().new_field);
		break;
	case AlterTableType::SET_DEFAULT: {
		auto &expression = table_info.Cast<SetDefaultInfo>().expression;
		if (expression) {
			binder.QualifyUserFunctions(schema, *expression);
		}
		break;
	}
	case AlterTableType::ADD_CONSTRAINT: {
		auto &constraint = *table_info.Cast<AddConstraintInfo>().constraint;
		if (constraint.type == ConstraintType::CHECK) {
			binder.QualifyUserFunctions(schema, *constraint.Cast<CheckConstraint>().expression);
		}
		break;
	}
	case AlterTableType::ALTER_COLUMN_TYPE:
		binder.QualifyUserFunctions(schema, *table_info.Cast<ChangeColumnTypeInfo>().expression);
		break;
	default:
		break;
	}
}

[[noreturn]] static void ThrowWrongKindForSetSchema(const std::string &message, std::string_view hint = {}) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG(message), ERR_HINT(hint));
}

static void VerifyDomain(const CatalogEntry &entry) {
	if (!entry.Cast<TypeCatalogEntry>().IsDomain()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("\"", entry.name.GetIdentifierName(), "\" is not a domain"));
	}
}

template <class LOOKUP>
static optional_ptr<CatalogEntry> BindSetSchemaEntry(SetSchemaInfo &info, const LOOKUP &lookup) {
	const auto declared = info.entry_catalog_type;
	std::vector<CatalogType> kinds {declared};
	if (declared == CatalogType::TABLE_ENTRY) {
		kinds.push_back(CatalogType::SEQUENCE_ENTRY);
	}
	for (auto kind : kinds) {
		auto entry = lookup(kind, OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			continue;
		}
		if (declared == CatalogType::VIEW_ENTRY && entry->type != CatalogType::VIEW_ENTRY) {
			ThrowWrongKindForSetSchema(absl::StrCat("\"", entry->name.GetIdentifierName(), "\" is not a view"));
		}
		info.entry_catalog_type = entry->type;
		return entry;
	}
	if (declared == CatalogType::TABLE_ENTRY) {
		if (auto index = lookup(CatalogType::INDEX_ENTRY, OnEntryNotFound::RETURN_NULL)) {
			ThrowWrongKindForSetSchema(
			    absl::StrCat("cannot change schema of index \"", index->name.GetIdentifierName(), "\""),
			    "Change the schema of the table instead.");
		}
	}
	return lookup(declared, info.if_not_found);
}

BoundStatement Binder::Bind(AlterStatement &stmt) {
	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	GetStatementProperties().return_type = StatementReturnType::NOTHING;
	if (auto plan = BindAlter(stmt.info)) {
		result.plan = std::move(plan);
		return result;
	}
	result.plan = std::make_unique<LogicalAlter>(std::move(stmt.info));
	return result;
}

std::unique_ptr<LogicalOperator> Binder::BindAlter(std::unique_ptr<AlterInfo> &info) {
	auto &properties = GetStatementProperties();
	// Special handling for ALTER DATABASE - doesn't use schema binding
	if (info->type == AlterType::ALTER_DATABASE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("renaming a database is not supported"));
	}

	if (info->type == AlterType::ALTER_SCHEMA) {
		// resolve the schema path the same way as CREATE SCHEMA does
		auto &schema_info = info->Cast<AlterSchemaInfo>();
		schema_info.SetQualifiedName(ResolveSchemaName(entry_retriever, schema_info.GetQualifiedName()));
		auto &catalog = Catalog::GetCatalog(context, schema_info.SchemaCatalog());
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::ALTER_TABLE);
		auto found = entry_retriever.FindSchema(
		    schema_info.alter_schema_type == AlterSchemaType::RENAME_SCHEMA ? AclMode::Rename : AclMode::Own,
		    schema_info.SchemaCatalog(), schema_info.SchemaPath(), OnEntryNotFound::RETURN_NULL);
		if (found.schema && schema_info.alter_schema_type == AlterSchemaType::RENAME_SCHEMA) {
			RequireParentCreate(*found.schema);
		}
		if (!found.schema && found.hidden) {
			if (info->if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR_FROM_DATA(MissingEntryError(
				    EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(schema_info.SchemaPath().back())), ""));
			}
			info.reset();
		}
		return nullptr;
	}

	if (info->type == AlterType::SET_COMMENT &&
	    (info->GetCatalogType() == CatalogType::DATABASE_ENTRY || info->GetCatalogType() == CatalogType::ROLE_ENTRY)) {
		const auto type = info->GetCatalogType();
		auto &name = info->GetQualifiedName();
		if (!entry_retriever.GetEntry(AclMode::Own, EntryLookupInfo(type, name),
		                              type == CatalogType::DATABASE_ENTRY ? OnEntryNotFound::RETURN_NULL
		                                                                  : OnEntryNotFound::THROW_EXCEPTION)) {
			context.WarnUser(absl::StrCat("database \"", name.Name().GetIdentifierName(), "\" does not exist"),
			                 ERRCODE_UNDEFINED_DATABASE);
			info.reset();
		}
		return nullptr;
	}

	if (info->type == AlterType::ALTER_SUBSCRIPTION) {
		auto &alter = info->Cast<AlterSubscriptionInfo>();
		auto &subscription = *entry_retriever.GetEntry(
		    alter.alter_subscription_type == AlterSubscriptionType::RENAME ? AclMode::Rename : AclMode::Own,
		    EntryLookupInfo(CatalogType::SUBSCRIPTION_ENTRY, info->GetQualifiedName()));
		auto &catalog = subscription.ParentCatalog();
		info->SetQualifiedName(catalog.GetName(), Identifier(), subscription.name);
		catalog.RequireSubscription(context, CheckAs(), subscription, alter);
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::ALTER_TABLE);
		return nullptr;
	}

	if (info->type == AlterType::ALTER_OWNED) {
		ResolveOwned(info->Cast<AlterOwnedInfo>());
		auto &catalog = Catalog::GetCatalog(context, DatabaseManager::GetDefaultDatabase(context));
		info->SetQualifiedName(catalog.GetName(), Identifier(), Identifier());
		properties.RegisterDBModify(
		    catalog, context, DatabaseModificationType::ALTER_TABLE | DatabaseModificationType::DROP_CATALOG_ENTRY);
		return nullptr;
	}

	if (info->type == AlterType::ALTER_TABLESPACE) {
		auto found = entry_retriever.Find(AclMode::Rename,
		                                  EntryLookupInfo(CatalogType::TABLESPACE_ENTRY, info->GetQualifiedName()),
		                                  OnEntryNotFound::RETURN_NULL);
		if (!found.entry) {
			return nullptr;
		}
		RefuseSystemTablespace(*found.entry);
		return nullptr;
	}
	if (info->type == AlterType::ALTER_ROLE) {
		BindAlterRole(info->Cast<AlterRoleInfo>());
		return nullptr;
	}
	if (info->type == AlterType::ALTER_DATABASE_SETTINGS) {
		BindAlterDatabaseSettings(info->Cast<AlterDatabaseSettingsInfo>());
		return nullptr;
	}
	if (info->type == AlterType::ALTER_PERMISSIONS) {
		if (!BindAlterPermissions(info->Cast<AlterPermissionsInfo>(), properties)) {
			info.reset();
		}
		return nullptr;
	}

	// resolve the (possibly nested) catalog/schema qualification of the altered entry
	info->SetQualifiedName(BindTableName(info->GetQualifiedName()));

	if (info->type == AlterType::ALTER_SCALAR_FUNCTION &&
	    info->Cast<AlterScalarFunctionInfo>().alter_scalar_function_type ==
	        AlterScalarFunctionType::SET_FUNCTION_ATTRIBUTES) {
		auto &attributes = info->Cast<AlterFunctionAttributesInfo>();
		auto &function = *BindRoutine(attributes.GetQualifiedName(), attributes, AclMode::Own,
		                              OnEntryNotFound::THROW_EXCEPTION, CatalogType::MACRO_ENTRY, false, true);
		if (function.internal) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
			                ERR_MSG("permission denied for function ", function.name.GetIdentifierName()));
		}
		auto &routine = function.Cast<MacroCatalogEntry>();
		auto create_info = routine.GetInfo();
		const auto position = absl::c_find_if(routine.macros,
		                                      [&](const std::unique_ptr<MacroFunction> &candidate) {
			                                      return routine.OverloadOid(*candidate) == attributes.overload_oid;
		                                      }) -
		                      routine.macros.begin();
		auto &macro = *create_info->Cast<CreateMacroInfo>().macros[position];
		if (attributes.set_strict && macro.strict != attributes.strict) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER FUNCTION cannot change whether a function is strict"));
		}
		if (attributes.set_security) {
			macro.security_definer = attributes.security_definer;
		}
		if (attributes.set_stability) {
			macro.stability = attributes.stability;
		}
		if (attributes.replace_config) {
			macro.config = attributes.config;
			Settings::ResolveCurrentValues(context, macro.config);
		}
		create_info->on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
		auto &schema = function.ParentSchema(context);
		properties.RegisterDBModify(schema.ParentCatalog(), context, DatabaseModificationType::ALTER_TABLE);
		return std::make_unique<LogicalCreate>(LogicalOperatorType::LOGICAL_CREATE_MACRO, std::move(create_info), &schema);
	}

	// ALTER FUNCTION ... RENAME TO ... skips entry lookup (scalar-vs-table
	// macro is ambiguous at parse time).
	if (info->type == AlterType::ALTER_SCALAR_FUNCTION &&
	    info->Cast<AlterScalarFunctionInfo>().alter_scalar_function_type ==
	        AlterScalarFunctionType::RENAME_SCALAR_FUNCTION) {
		auto &rename = info->Cast<RenameScalarFunctionInfo>();
		const bool unqualified = rename.GetQualifiedName().Schema().empty();
		auto routine = BindRoutine(rename.GetQualifiedName(), rename, AclMode::Rename, rename.if_not_found);
		if (!routine) {
			info.reset();
			return nullptr;
		}
		if (unqualified) {
			rename.SetQualifiedName(routine->Cast<StandardEntry>().GetQualifiedName(routine->name));
		}
		auto &catalog = Catalog::GetCatalog(context, info->GetQualifiedName().Catalog());
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::ALTER_TABLE);
		return nullptr;
	}

	optional_ptr<CatalogEntry> entry;
	auto use = AclMode::Own;
	if (info->type != AlterType::SET_COLUMN_COMMENT && info->GetNewName()) {
		use = AclMode::Rename;
	}
	auto lookup = [&](CatalogType type, OnEntryNotFound if_not_found) -> optional_ptr<CatalogEntry> {
		try {
			return entry_retriever.Find(use, EntryLookupInfo(type, info->GetQualifiedName()), if_not_found).entry;
		} catch (const irs::SqlException &e) {
			if (type != CatalogType::INDEX_ENTRY || e.Error().errcode != ERRCODE_UNDEFINED_OBJECT) {
				throw;
			}
			irs::ThrowSqlError(
			    [&] {
				    auto data = e.Error();
				    data.errcode = ERRCODE_UNDEFINED_TABLE;
				    return data;
			    },
			    e.Error().source);
		}
	};
	if (info->type == AlterType::SET_COLUMN_COMMENT) {
		// Extra step for column comments: They can alter a table or a view, and we resolve that here.
		auto &column_comment = info->Cast<SetColumnCommentInfo>();
		entry = lookup(CatalogType::TABLE_ENTRY, column_comment.if_not_found);
		if (entry) {
			column_comment.catalog_entry_type = entry->type;
		}
		if (entry && column_comment.catalog_entry_type == CatalogType::VIEW_ENTRY) {
			// when running SET COLUMN on a VIEW - ensure the view is bound
			auto &view = entry->Cast<ViewCatalogEntry>();
			view.BindView(context);
		}
	} else if (info->GetNewName() && (info->GetCatalogType() == CatalogType::TABLE_ENTRY ||
	                                  info->GetCatalogType() == CatalogType::INDEX_ENTRY)) {
		auto &target_catalog = Catalog::GetCatalog(context, info->GetQualifiedName().Catalog());
		const bool rename_spans_tables_and_indexes = target_catalog.Compatibility() == SqlCompatibility::POSTGRES;
		const auto declared = info->GetCatalogType();
		const auto other = declared == CatalogType::TABLE_ENTRY ? CatalogType::INDEX_ENTRY : CatalogType::TABLE_ENTRY;
		entry = lookup(declared, OnEntryNotFound::RETURN_NULL);
		if (!entry && rename_spans_tables_and_indexes) {
			entry = lookup(other, OnEntryNotFound::RETURN_NULL);
			if (entry) {
				auto data = info->GetAlterEntryData();
				auto new_name = *info->GetNewName();
				const auto allow_internal = info->allow_internal;
				if (other == CatalogType::INDEX_ENTRY) {
					info = std::make_unique<RenameIndexInfo>(data, std::move(new_name));
				} else {
					info = std::make_unique<RenameTableInfo>(data, std::move(new_name));
				}
				info->allow_internal = allow_internal;
			}
		}
		if (!entry) {
			entry = lookup(declared, info->if_not_found);
		}
	} else if (info->type == AlterType::SET_SCHEMA && info->GetCatalogType() != CatalogType::MACRO_ENTRY &&
	           info->GetCatalogType() != CatalogType::TABLE_MACRO_ENTRY) {
		entry = BindSetSchemaEntry(info->Cast<SetSchemaInfo>(), lookup);
	} else if (info->type == AlterType::SET_SCHEMA) {
		auto &set_schema = info->Cast<SetSchemaInfo>();
		entry = BindRoutine(set_schema.GetQualifiedName(), set_schema, AclMode::Own, set_schema.if_not_found,
		                    set_schema.entry_catalog_type);
		if (!entry) {
			info.reset();
			return nullptr;
		}
		set_schema.entry_catalog_type = entry->type;
	} else if (info->type == AlterType::SET_COMMENT && (info->GetCatalogType() == CatalogType::MACRO_ENTRY ||
	                                                    info->GetCatalogType() == CatalogType::TABLE_MACRO_ENTRY)) {
		auto &comment = info->Cast<SetCommentInfo>();
		entry = BindRoutine(comment.GetQualifiedName(), comment, AclMode::Own, comment.if_not_found,
		                    comment.entry_catalog_type, false, true);
		if (entry->type == CatalogType::TABLE_MACRO_ENTRY) {
			comment.entry_catalog_type = CatalogType::TABLE_MACRO_ENTRY;
		}
	} else {
		// For any other ALTER, we retrieve the catalog entry directly.
		entry = lookup(info->GetCatalogType(), info->if_not_found);
	}

	if (!entry) {
		info->missing = true;
		return nullptr;
	}

	D_ASSERT(!entry->deleted);
	if (info->type == AlterType::ALTER_DOMAIN ||
	    (info->type == AlterType::SET_SCHEMA && info->Cast<SetSchemaInfo>().is_domain)) {
		VerifyDomain(*entry);
	}
	optional_ptr<SchemaCatalogEntry> target;
	if (auto new_schema = info->GetNewSchema()) {
		EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY,
		                              QualifiedName(entry->ParentCatalog().GetName(), Identifier(), *new_schema));
		target = entry_retriever.GetSchema(AclMode::Create, schema_lookup, OnEntryNotFound::RETURN_NULL);
		if (!target) {
			THROW_SQL_ERROR_FROM_DATA(MissingObjectError(CatalogType::SCHEMA_ENTRY, *new_schema));
		}
		RequireUserSchema(*target, entry->name);
	}
	if (info->type == AlterType::CHANGE_OWNERSHIP) {
		BindOwnedBy(info->Cast<ChangeOwnershipInfo>().owner_path, entry->ParentCatalog(), entry->ParentSchemaPath());
	}
	auto &catalog = entry->ParentCatalog();

	// Bind types in the same catalog as the entry
	auto type_binder = Binder::CreateBinder(context, *this);
	type_binder->SetSearchPath(catalog, info->GetQualifiedName().Schema());

	BindAlterTypes(*type_binder, *info, &catalog);
	if (catalog.Compatibility() == SqlCompatibility::POSTGRES) {
		auto &schema = entry->ParentSchema(context);
		QualifyAlterUserFunctions(*this, schema, *info);
		if (info->type == AlterType::SET_SCHEMA && entry->type == CatalogType::TABLE_ENTRY) {
			VerifyMovedTableExpressions(context, entry->Cast<TableCatalogEntry>(), *target);
		}
	}

	if (catalog.IsSystemCatalog()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE), ERR_MSG("Can not comment on System Catalog entries"));
	}
	if (!entry->temporary) {
		// We can only alter temporary tables and views in read-only mode.
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::ALTER_TABLE);
	}
	info->SetQualifiedName(QualifiedName::FromCatalogSchema(
	    catalog.GetName(), entry->ParentSchemaPath(catalog.GetCatalogTransaction(context)),
	    info->GetQualifiedName().Name()));

	if (!info->IsAddUniqueConstraint()) {
		return nullptr;
	}
	BoundStatement result;
	return std::move(BindAlterAddIndex(result, *entry, std::move(info)).plan);
}

} // namespace duckdb
