#include "iresearch/execution/operator/schema/physical_drop.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/privileges.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/execution/operator/helper/physical_reset.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/parsed_data/extra_drop_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

static void DropTemporaryObjects(ClientContext &context) {
	auto &catalog = Catalog::GetCatalog(context, TEMP_CATALOG);
	std::vector<CatalogType> types {CatalogType::TABLE_ENTRY,       CatalogType::SEQUENCE_ENTRY, CatalogType::MACRO_ENTRY,
	                           CatalogType::TABLE_MACRO_ENTRY, CatalogType::TYPE_ENTRY,     CatalogType::JOB_ENTRY};
	catalog_entry_vector_t entries;
	catalog_entry_map_t<std::vector<DropInfo>> drops;
	catalog.ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		for (auto type : types) {
			schema.Scan(context, type, [&](CatalogEntry &entry) {
				if (entry.internal) {
					return;
				}
				entries.push_back(entry);
				auto &drop = drops[entry].emplace_back();
				drop.type = entry.type;
				drop.SetQualifiedName(
				    QualifiedName::FromCatalogSchema(catalog.GetName(), entry.ParentSchemaPath(), entry.name));
				drop.cascade = true;
				drop.if_not_found = OnEntryNotFound::RETURN_NULL;
			});
		}
	});
	catalog.DropEntries(context, entries, drops);
}

static void ResetSequences(ClientContext &context) {
	auto &session = SequenceSession::Get(context);
	absl::MutexLock guard(session.lock);
	session.values.clear();
}

static void DeallocateAll(ClientContext &context) {
	auto &statements = ClientData::Get(context).prepared_statements;
	for (auto it = statements.begin(); it != statements.end();) {
		if (ClientContext::IsPreparedStatementHandle(it->first)) {
			++it;
		} else {
			statements.erase(it++);
		}
	}
}

static void Discard(ExecutionContext &context, DiscardTarget target) {
	switch (target) {
	case DiscardTarget::ALL:
		DeallocateAll(context.client);
		PhysicalReset::ResetAll(context.client, SetScope::AUTOMATIC, true);
		DropTemporaryObjects(context.client);
		ResetSequences(context.client);
		break;
	case DiscardTarget::PLANS:
		break;
	case DiscardTarget::SEQUENCES:
		ResetSequences(context.client);
		break;
	case DiscardTarget::TEMP:
		DropTemporaryObjects(context.client);
		break;
	}
}

static Catalog &DropCatalog(ClientContext &context, const DropInfo &target) {
	if (target.type == CatalogType::SCHEMA_ENTRY) {
		return Catalog::GetCatalog(context, target.GetQualifiedName().Path().front());
	}
	return Catalog::GetDDLCatalog(context, target.type, target.GetQualifiedName().Catalog());
}

static optional_ptr<CatalogEntry> DropTarget(ClientContext &context, const DropInfo &target) {
	if (target.type == CatalogType::SCHEMA_ENTRY) {
		auto &path = target.GetQualifiedName().Path();
		return Catalog::GetSchema(NoCheck, context, path.front(), std::vector<Identifier>(path.begin() + 1, path.end()),
		                          OnEntryNotFound::RETURN_NULL)
		    .get();
	}
	if (IsCatalogLevel(target.type)) {
		return nullptr;
	}
	return Catalog::GetEntry(NoCheck, context, EntryLookupInfo(target.type, target.GetQualifiedName()),
	                         OnEntryNotFound::RETURN_NULL);
}

static std::string_view DropNoun(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
		return "table";
	case CatalogType::VIEW_ENTRY:
		return "view";
	case CatalogType::INDEX_ENTRY:
		return "index";
	case CatalogType::SEQUENCE_ENTRY:
		return "sequence";
	default:
		return CatalogTypeToNoun(type);
	}
}

static std::string DropSkippedNotice(ClientContext &context, const DropInfo &drop) {
	const auto &name = drop.GetQualifiedName();
	if (drop.type == CatalogType::SCHEMA_ENTRY) {
		return absl::StrCat("schema \"", name.Path().back().GetIdentifierName(), "\" does not exist, skipping");
	}
	optional_ptr<SchemaCatalogEntry> schema;
	if (!name.Schema().empty()) {
		schema = Catalog::GetSchema(NoCheck, context, name.Catalog(), name.Schema(), OnEntryNotFound::RETURN_NULL);
	}
	if (!name.Schema().empty() && (!schema || !CatalogEntryRetriever(context).Shows(*schema))) {
		return absl::StrCat("schema \"", name.Schema().GetIdentifierName(), "\" does not exist, skipping");
	}
	if (drop.type == CatalogType::MACRO_ENTRY || drop.type == CatalogType::TABLE_MACRO_ENTRY) {
		return absl::StrCat(absl::AsciiStrToLower(ParseInfo::RoutineKeyword(drop.include_functions,
		                                                                   drop.include_procedures)),
		                    " ", name.Name().GetIdentifierName(), "(",
		                    drop.has_func_args ? MacroFunction::ParameterTypesToString(drop.func_parameters) : std::string(),
		                    ") does not exist, skipping");
	}
	return absl::StrCat(DropNoun(drop.type), " \"", name.Name().GetIdentifierName(), "\" does not exist, skipping");
}

static void DropTogether(ClientContext &context, const DropInfo &info) {
	for (auto &object : info.skipped) {
		DropInfo drop;
		drop.type = object.type;
		drop.SetQualifiedName(object.name);
		static_cast<RoutineReference &>(drop) = object;
		context.NoticeUser(ERRCODE_SUCCESSFUL_COMPLETION, DropSkippedNotice(context, drop));
	}
	DropInfo statement(info);
	statement.objects.clear();
	statement.skipped.clear();
	std::vector<std::reference_wrapper<Catalog>> catalogs;
	reference_map_t<Catalog, catalog_entry_vector_t> entries;
	reference_map_t<Catalog, catalog_entry_map_t<std::vector<DropInfo>>> drops;
	for (auto &object : info.objects) {
		DropInfo drop(statement);
		drop.type = object.type;
		drop.SetQualifiedName(object.name);
		static_cast<RoutineReference &>(drop) = object;
		auto entry = DropTarget(context, drop);
		if (!entry || entry->type != drop.type) {
			if (!entry && !IsCatalogLevel(drop.type) && drop.if_not_found == OnEntryNotFound::RETURN_NULL) {
				context.NoticeUser(ERRCODE_SUCCESSFUL_COMPLETION, DropSkippedNotice(context, drop));
			}
			DropCatalog(context, drop).DropEntry(context, drop);
			continue;
		}
		drop.if_not_found = OnEntryNotFound::RETURN_NULL;
		auto &catalog = entry->ParentCatalog();
		auto &catalog_drops = drops[catalog];
		if (catalog_drops.empty()) {
			catalogs.push_back(catalog);
		}
		auto &entry_drops = catalog_drops[*entry];
		if (entry_drops.empty()) {
			entries[catalog].push_back(*entry);
		}
		entry_drops.push_back(std::move(drop));
	}
	for (auto &catalog : catalogs) {
		catalog.get().DropEntries(context, entries[catalog], drops[catalog]);
	}
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalDrop::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                               OperatorSourceInput &input) const {
	switch (info->type) {
	case CatalogType::PREPARED_STATEMENT: {
		auto &name = info->GetQualifiedName().Name();
		if (info->extra_drop_info) {
			Discard(context, info->extra_drop_info->Cast<ExtraDropDiscardInfo>().target);
		} else if (name.empty()) {
			DeallocateAll(context.client);
		} else if (!ClientData::Get(context.client).prepared_statements.erase(name) &&
		           info->if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PSTATEMENT),
			                ERR_MSG("prepared statement \"", name.GetIdentifierName(), "\" does not exist"));
		}
		break;
	}
	case CatalogType::SECRET_ENTRY: {
		// Note: the schema param is used to optionally pass the storage to drop from
		D_ASSERT(info->extra_drop_info);
		auto &extra_info = info->extra_drop_info->Cast<ExtraDropSecretInfo>();
		SecretManager::Get(context.client)
		    .DropSecretByName(context.client, info->objects.front().name.Name(), info->if_not_found,
		                      extra_info.persist_mode, Identifier(extra_info.secret_storage));
		break;
	}
	case CatalogType::TRIGGER_ENTRY: {
		// Triggers are stored per-table; must be dropped through the table, not the schema
		if (!info->extra_drop_info) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DROP TRIGGER: missing extra_drop_info (expected ExtraDropTriggerInfo)"));
		}
		auto &trigger_extra = info->extra_drop_info->Cast<ExtraDropTriggerInfo>();
		if (!trigger_extra.base_table) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("DROP TRIGGER: ExtraDropTriggerInfo has no base_table"));
		}
		auto &base_table_ref = trigger_extra.base_table->Cast<BaseTableRef>();
		if (info->objects.empty()) {
			context.client.NoticeUser(ERRCODE_SUCCESSFUL_COMPLETION,
			                          absl::StrCat("relation \"",
			                                       base_table_ref.GetQualifiedName().Name().GetIdentifierName(),
			                                       "\" does not exist, skipping"));
			break;
		}
		auto &table_entry = Catalog::GetEntry<TableCatalogEntry>(context.client, base_table_ref.GetQualifiedName());
		auto transaction = table_entry.ParentCatalog().GetCatalogTransaction(context.client);
		auto &trigger = info->objects.front().name.Name();
		if (info->if_not_found != OnEntryNotFound::THROW_EXCEPTION && !table_entry.GetTrigger(transaction, trigger)) {
			context.client.NoticeUser(ERRCODE_SUCCESSFUL_COMPLETION,
			                          absl::StrCat("trigger \"", trigger.GetIdentifierName(), "\" for relation \"",
			                                       table_entry.name.GetIdentifierName(), "\" does not exist, skipping"));
			break;
		}
		if (!table_entry.DropTrigger(transaction, trigger, info->cascade)) {
			if (info->if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
				                ERR_MSG("Trigger with name ", SQLQuotedIdentifier::ToString(trigger),
				                        " does not exist on table ", SQLQuotedIdentifier::ToString(base_table_ref.Table())));
			}
		}
		break;
	}
	case CatalogType::ROLE_ENTRY: {
		auto &catalog = Catalog::GetSystemCatalog(context.client);
		catalog.DropRole(catalog.GetCatalogTransaction(context.client), *info);
		break;
	}
	default:
		DropTogether(context.client, *info);
		break;
	}

	return SourceResultType::FINISHED;
}

} // namespace duckdb
