#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

//! A trigger catalog entry
class TriggerCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::TRIGGER_ENTRY;
	static constexpr const char *Name = "trigger";

public:
	TriggerCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTriggerInfo &info);

	//! The table the trigger is on
	std::unique_ptr<BaseTableRef> base_table;
	//! When the trigger fires (BEFORE/AFTER/INSTEAD OF)
	TriggerTiming timing;
	//! The event that fires the trigger (INSERT/DELETE/UPDATE)
	TriggerEventType event_type;
	//! Columns for UPDATE OF
	std::vector<Identifier> columns;
	//! Whether this fires FOR EACH ROW or FOR EACH STATEMENT
	TriggerForEach for_each;
	//! Alias for the NEW TABLE transition table (empty if not specified)
	Identifier referencing_new_table;
	//! Alias for the OLD TABLE transition table (empty if not specified)
	Identifier referencing_old_table;
	//! The trigger action (INSERT/UPDATE/DELETE as QueryNode)
	std::unique_ptr<QueryNode> trigger_action;
	//! Which replication roles fire the trigger
	TriggerFiring firing;

public:
	bool Fires(ReplicationRole role) const;

	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	std::unique_ptr<CatalogEntry> AlterEntry(CatalogTransaction transaction, AlterInfo &info) override;
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CreateInfo> GetInfo(CatalogTransaction transaction) const override;
};

//! The session's session_replication_role, origin when the setting does not exist
ReplicationRole GetReplicationRole(ClientContext &context);

} // namespace duckdb
