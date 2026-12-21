#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_drop.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/extra_drop_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/storage/storage_extension.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

void Binder::BindDropTrigger(DropInfo &info, StatementProperties &properties) {
	if (!info.extra_drop_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("DROP TRIGGER requires an ON clause specifying the table"));
	}
	auto &trigger_extra = info.extra_drop_info->Cast<ExtraDropTriggerInfo>();
	if (!trigger_extra.base_table) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("DROP TRIGGER requires an ON clause specifying the table"));
	}
	auto &base_table_ref = trigger_extra.base_table->Cast<BaseTableRef>();
	// resolve the (possibly nested) catalog/schema qualification of the base table
	base_table_ref.SetQualifiedName(BindTableName(base_table_ref.GetQualifiedName()));
	if (info.if_not_found != OnEntryNotFound::THROW_EXCEPTION &&
	    !entry_retriever
	         .Find(AclMode::Own, EntryLookupInfo(CatalogType::TABLE_ENTRY, base_table_ref.GetQualifiedName()),
	               OnEntryNotFound::RETURN_NULL)
	         .entry) {
		info.skipped = std::move(info.objects);
		info.objects.clear();
		return;
	}
	auto &table_entry = entry_retriever.GetEntry<TableCatalogEntry>(AclMode::Own, base_table_ref.GetQualifiedName());
	base_table_ref.SetQualifiedName(table_entry.GetQualifiedName(table_entry.name));
	// the trigger lives in the same (possibly nested) schema as its base table
	auto &trigger = info.objects.front().name;
	trigger = table_entry.GetQualifiedName(trigger.Name());
	properties.RegisterDBModify(table_entry.ParentCatalog(), context, DatabaseModificationType::DROP_CATALOG_ENTRY);
}

static std::string_view RelationKind(CatalogType type) {
	switch (type) {
	case CatalogType::VIEW_ENTRY:
		return "view";
	case CatalogType::INDEX_ENTRY:
		return "index";
	case CatalogType::SEQUENCE_ENTRY:
		return "sequence";
	default:
		return "table";
	}
}

static std::string_view Article(std::string_view kind) {
	return kind == "index" ? "an " : "a ";
}

static void RequireRelationKind(CatalogEntryRetriever &retriever, CatalogType type, const QualifiedName &name,
                                optional_ptr<CatalogEntry> entry) {
	auto holder = entry;
	for (idx_t i = 0; !holder && i < std::size(RELATION_KINDS); i++) {
		if (RELATION_KINDS[i] != type) {
			holder = retriever.GetEntry(AclMode::NoRights, EntryLookupInfo(RELATION_KINDS[i], name),
			                            OnEntryNotFound::RETURN_NULL);
		}
	}
	if (!holder || holder->type == type) {
		return;
	}
	const auto actual_kind = RelationKind(holder->type);
	const auto kind = RelationKind(type);
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
	                ERR_MSG("\"", name.Name().GetIdentifierName(), "\" is not ", Article(kind), kind),
	                ERR_HINT("Use DROP ", absl::AsciiStrToUpper(actual_kind), " to remove ", Article(actual_kind),
	                         actual_kind, "."));
}

bool Binder::BindDropCatalogLevel(const DropInfo &info, const ObjectReference &object) {
	auto found =
	    entry_retriever.Find(AclMode::Drop, EntryLookupInfo(info.type, object.name), OnEntryNotFound::RETURN_NULL);
	if (found.entry && found.entry->type == CatalogType::TABLESPACE_ENTRY && found.entry->internal) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
		                ERR_MSG("permission denied for tablespace ", found.entry->name.GetIdentifierName()));
	}
	if (found.entry || !found.hidden) {
		return true;
	}
	if (info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		THROW_SQL_ERROR_FROM_DATA(MissingObjectError(info.type, object.name.Name()));
	}
	return false;
}

bool Binder::BindDrop(const DropInfo &info, ObjectReference &object, StatementProperties &properties) {
	object.type = info.type;
	switch (info.type) {
	case CatalogType::SCHEMA_ENTRY: {
		// resolve the leading component of the dotted path into a catalog, leaving the path as
		// [catalog, parent schemas..., schema] (mirrors CREATE SCHEMA - see Binder::BindCreateSchema)
		object.name = ResolveCatalog(entry_retriever, object.name);
		// dropping a schema is never read-only because there are no temporary schemas. The catalog is the leading
		// component of the resolved path ([catalog, parent schemas..., schema])
		auto &path = object.name.Path();
		auto &catalog = Catalog::GetCatalog(context, path.front());
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::DROP_CATALOG_ENTRY);
		const std::vector<Identifier> schema_path(path.begin() + 1, path.end());
		auto found = entry_retriever.FindSchema(AclMode::Drop, path.front(), schema_path, OnEntryNotFound::RETURN_NULL);
		if (found.schema || !found.hidden) {
			return true;
		}
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			return false;
		}
		THROW_SQL_ERROR_FROM_DATA(MissingEntryError(EntryLookupInfo(info.type, object.name), ""));
	}
	case CatalogType::VIEW_ENTRY:
	case CatalogType::SEQUENCE_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::INDEX_ENTRY:
	case CatalogType::TABLE_ENTRY:
	case CatalogType::TYPE_ENTRY:
	case CatalogType::JOB_ENTRY:
	case CatalogType::TOKENIZER_ENTRY: {
		object.name = BindTableName(object.name);
		auto catalog = Catalog::GetCatalogEntry(context, object.name.Catalog());
		if (catalog) {
			// mark catalog as accessed
			properties.RegisterDBRead(*catalog, context);
		}
		optional_ptr<CatalogEntry> entry;
		if (info.type == CatalogType::MACRO_ENTRY || info.type == CatalogType::TABLE_MACRO_ENTRY) {
			// We also support "DROP MACRO" (instead of "DROP MACRO TABLE") for table macros
			object.include_functions = info.is_routine || !info.is_procedure;
			object.include_procedures = info.is_routine || info.is_procedure;
			entry = BindRoutine(object.name, object, AclMode::Drop, info.if_not_found, info.type,
			                    info.is_macro && !object.has_func_args, true);
			if (!entry) {
				return false;
			}
			if (entry->type == CatalogType::TABLE_MACRO_ENTRY) {
				// Change type to table macro so future lookups get the correct one
				object.type = CatalogType::TABLE_MACRO_ENTRY;
			}
		} else {
			const EntryLookupInfo lookup(info.type, object.name);
			entry = entry_retriever.Find(AclMode::Drop, lookup, OnEntryNotFound::RETURN_NULL).entry;
			if (catalog && catalog->Compatibility() == SqlCompatibility::POSTGRES &&
			    Catalog::InRelationNamespace(info.type)) {
				RequireRelationKind(entry_retriever, info.type, object.name, entry);
			}
			if (!entry && info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				entry = entry_retriever.GetEntry(AclMode::Drop, lookup, OnEntryNotFound::THROW_EXCEPTION);
			}
		}
		if (!entry) {
			return false;
		}
		if (entry->internal) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
			                ERR_MSG("Cannot drop internal catalog entry ", SQLQuotedIdentifier::ToString(entry->name), "!"));
		}
		if (entry->type == CatalogType::TYPE_ENTRY) {
			auto &type = entry->Cast<TypeCatalogEntry>();
			if (!type.IsDomain() && info.is_domain) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
				                ERR_MSG("\"", entry->name.GetIdentifierName(), "\" is not a domain"));
			}
		}
		// keep the entry's full (possibly nested) schema path so execution navigates the same schema
		object.name = QualifiedName::FromCatalogSchema(
		    entry->ParentCatalog().GetName(),
		    entry->ParentSchemaPath(entry->ParentCatalog().GetCatalogTransaction(context)), object.name.Name());
		if (!entry->temporary) {
			// we can only drop temporary schema entries in read-only mode
			properties.RegisterDBModify(entry->ParentCatalog(), context, DatabaseModificationType::DROP_CATALOG_ENTRY);
		}
		return true;
	}
	case CatalogType::ROLE_ENTRY:
		Check<StatementRule::DropRole>(CheckAs()).Require();
		BindDropRole(object.name.Name());
		return true;
	case CatalogType::FOREIGN_SERVER_ENTRY:
	case CatalogType::SUBSCRIPTION_ENTRY: {
		auto &catalog = Catalog::GetCatalog(context, BindCatalog(object.name.Catalog()));
		object.name = QualifiedName(catalog.GetName(), Identifier(), object.name.Name());
		properties.RegisterDBModify(catalog, context, DatabaseModificationType::DROP_CATALOG_ENTRY);
		return BindDropCatalogLevel(info, object);
	}
	case CatalogType::TABLESPACE_ENTRY:
	case CatalogType::DATABASE_ENTRY:
		return BindDropCatalogLevel(info, object);
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unknown catalog type for drop statement: '", CatalogTypeToString(info.type), "'"));
	}
}

BoundStatement Binder::Bind(DropStatement &stmt) {
	BoundStatement result;

	auto &properties = GetStatementProperties();
	auto &info = *stmt.info;
	switch (info.type) {
	case CatalogType::PREPARED_STATEMENT:
		// dropping prepared statements is always possible
		// it also does not require a valid transaction
		properties.requires_valid_transaction = false;
		break;
	case CatalogType::SECRET_ENTRY:
		Check<StatementRule::DropSecret>(CheckAs()).Require();
		//! Secrets are stored in the secret manager; they can always be dropped
		properties.requires_valid_transaction = false;
		break;
	case CatalogType::TRIGGER_ENTRY:
		BindDropTrigger(info, properties);
		break;
	default: {
		std::vector<ObjectReference> visible;
		for (auto &object : info.objects) {
			if (BindDrop(info, object, properties)) {
				visible.push_back(std::move(object));
			} else {
				info.skipped.push_back(std::move(object));
			}
		}
		info.objects = std::move(visible);
		break;
	}
	}
	result.plan = std::make_unique<LogicalDrop>(std::move(stmt.info));
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};

	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
