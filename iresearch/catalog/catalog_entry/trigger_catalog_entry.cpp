#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

TriggerCatalogEntry::TriggerCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTriggerInfo &info)
    : StandardEntry(CatalogType::TRIGGER_ENTRY, schema, catalog, info.GetTriggerName(), info.oid),
      base_table(unique_ptr_cast<TableRef, BaseTableRef>(info.base_table->Copy())), timing(info.timing),
      event_type(info.event_type), columns(info.columns), for_each(info.for_each),
      referencing_new_table(info.referencing_new_table), referencing_old_table(info.referencing_old_table),
      trigger_action(info.trigger_action->Copy()), firing(info.firing) {
	this->temporary = info.temporary;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
}

unique_ptr<CatalogEntry> TriggerCatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &alter_info) {
	if (alter_info.type != AlterType::ALTER_TABLE) {
		return CatalogEntry::AlterEntry(transaction, alter_info);
	}
	auto &table_info = alter_info.Cast<AlterTableInfo>();
	if (table_info.alter_table_type == AlterTableType::SET_TRIGGER_FIRING) {
		auto info_copy = GetInfo();
		auto &cast_info = info_copy->Cast<CreateTriggerInfo>();
		cast_info.firing = table_info.Cast<SetTriggerFiringInfo>().firing;
		return make_uniq<TriggerCatalogEntry>(catalog, ParentSchema(transaction), cast_info);
	}
	if (table_info.alter_table_type != AlterTableType::RENAME_COLUMN) {
		return CatalogEntry::AlterEntry(transaction, alter_info);
	}
	auto &rename_info = alter_info.Cast<RenameColumnInfo>();
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateTriggerInfo>();
	bool updated = false;
	for (auto &col : cast_info.columns) {
		if (col == rename_info.old_name) {
			col = rename_info.new_name;
			updated = true;
		}
	}
	if (!updated) {
		return nullptr;
	}
	return make_uniq<TriggerCatalogEntry>(catalog, ParentSchema(transaction), cast_info);
}

unique_ptr<CatalogEntry> TriggerCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateTriggerInfo>();
	return make_uniq<TriggerCatalogEntry>(catalog, ParentSchema(context), cast_info);
}

unique_ptr<CreateInfo> TriggerCatalogEntry::GetInfo() const {
	auto result = make_uniq<CreateTriggerInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->base_table = unique_ptr_cast<TableRef, BaseTableRef>(base_table->Copy());
	result->timing = timing;
	result->event_type = event_type;
	result->columns = columns;
	result->for_each = for_each;
	result->referencing_new_table = referencing_new_table;
	result->referencing_old_table = referencing_old_table;
	result->trigger_action = trigger_action->Copy();
	result->firing = firing;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	return std::move(result);
}

string TriggerCatalogEntry::ToSQL() const {
	auto result = absl::StrCat("CREATE TRIGGER ", SQLIdentifier::ToString(name), " ", magic_enum::enum_name(timing),
	                           " ", magic_enum::enum_name(event_type));
	if (event_type == TriggerEventType::UPDATE_EVENT && !columns.empty()) {
		absl::StrAppend(&result, " OF ", absl::StrJoin(columns, ", ", [](string *out, const auto &column) {
			                absl::StrAppend(out, SQLIdentifier::ToString(column));
		                }));
	}
	absl::StrAppend(&result, " ON ",
	                base_table->GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA));
	if (!referencing_new_table.empty() || !referencing_old_table.empty()) {
		result += " REFERENCING";
		if (!referencing_new_table.empty()) {
			absl::StrAppend(&result, " NEW TABLE AS ", SQLIdentifier::ToString(referencing_new_table));
		}
		if (!referencing_old_table.empty()) {
			absl::StrAppend(&result, " OLD TABLE AS ", SQLIdentifier::ToString(referencing_old_table));
		}
	}
	absl::StrAppend(&result, " FOR EACH ", magic_enum::enum_name(for_each), " ", trigger_action->ToString(), ";");
	return result;
}

bool TriggerCatalogEntry::Fires(ReplicationRole role) const {
	switch (firing) {
	case TriggerFiring::ORIGIN:
		return role != ReplicationRole::REPLICA;
	case TriggerFiring::REPLICA:
		return role == ReplicationRole::REPLICA;
	case TriggerFiring::ALWAYS:
		return true;
	case TriggerFiring::DISABLED:
		return false;
	}
	return false;
}

ReplicationRole GetReplicationRole(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting(Identifier("session_replication_role"), value) || value.IsNull()) {
		return ReplicationRole::ORIGIN;
	}
	const auto role = value.ToString();
	if (StringUtil::CIEquals(role, "replica")) {
		return ReplicationRole::REPLICA;
	}
	if (StringUtil::CIEquals(role, "local")) {
		return ReplicationRole::LOCAL;
	}
	return ReplicationRole::ORIGIN;
}

} // namespace duckdb
