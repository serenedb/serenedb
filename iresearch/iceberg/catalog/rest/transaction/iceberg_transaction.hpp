
#pragma once

#include "iresearch/common/reference_map.hpp"
#include "iresearch/transaction/transaction.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_schema_set.hpp"
#include "iresearch/iceberg/catalog/rest/api/iceberg_retry.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_update.hpp"

namespace duckdb {
class IcebergCatalog;
class IcebergSchemaEntry;
class IcebergTableSchemaVersion;

enum class IcebergTableStatus : uint8_t { ALIVE, DROPPED, RENAMED, MISSING };

struct IcebergTransactionTableState {
public:
	IcebergTransactionTableState();
	explicit IcebergTransactionTableState(std::shared_ptr<IcebergTable> catalog_table);
	explicit IcebergTransactionTableState(IcebergTable &&transaction_table);

public:
	IcebergTable &GetInfo() {
		if (transaction_table) {
			return *transaction_table;
		}
		if (!catalog_table) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("GetInfo called on IcebergTransactionTableState without a table, status: ",
			                        static_cast<int>(status)));
		}
		return *catalog_table;
	}
	IcebergTable &GetOrCreateTransactionInfo(IcebergTransaction &transaction);

public:
	bool IsDroppedOrRenamed() const {
		return status == IcebergTableStatus::DROPPED || status == IcebergTableStatus::RENAMED;
	}
	bool IsMissing() const {
		return status == IcebergTableStatus::MISSING;
	}
	bool IsAlive() const {
		return status == IcebergTableStatus::ALIVE;
	}
	void SetStatus(IcebergTableStatus value) {
		status = value;
	}

private:
	//! The catalog state is retained as the source for lazily materializing transaction-local state.
	std::shared_ptr<IcebergTable> catalog_table;
	//! Lazily materialized transaction-local state. Its stable address is referenced by table updates and schema
	//! entries.
	std::unique_ptr<IcebergTable> transaction_table;
	IcebergTableStatus status;
};

struct SchemaPropertyUpdates {
	case_insensitive_map_t<std::string> updates;
	std::set<std::string> removals;
};

class IcebergTransaction : public Transaction {
public:
	friend struct IcebergTransactionData;
	friend struct IcebergTransactionAlterUpdate;

	IcebergTransaction(IcebergCatalog &ic_catalog, TransactionManager &manager, ClientContext &context);
	~IcebergTransaction() override;

public:
	void Start();
	void Commit();
	void Rollback();
	static IcebergTransaction &Get(ClientContext &context, Catalog &catalog);
	AccessMode GetAccessMode() const {
		return access_mode;
	}
	void DoTableUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	void DoTableDeletes(IcebergTransactionDeleteUpdate &delete_update, ClientContext &context);
	void DoTableRename(IcebergTransactionRenameUpdate &rename_update, ClientContext &context);
	void DoSchemaCreates(ClientContext &context);
	void DoSchemaDeletes(ClientContext &context);
	void DoSchemaPropertyUpdates(ClientContext &context);
	void DoViewCreates(ClientContext &context);
	void DoViewDeletes(ClientContext &context);
	void InvalidateViewEntry(const std::string &view_key);
	void ReferenceTable(std::shared_ptr<IcebergTable> table);
	void DoMultiTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	void DoSingleTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	optional_ptr<IcebergTransactionTableState> GetLatestTableState(const std::string &table_key);
	IcebergTransactionTableState &SetCatalogTableState(std::shared_ptr<IcebergTable> table);
	IcebergTransactionTableState &SetTransactionTableState(const std::string &table_key, IcebergTable &&table,
	                                                       IcebergTableStatus status);
	IcebergTransactionTableState &GetOrCreateTransactionTableState(const IcebergTable &table);
	IcebergTransactionTableState &SetLatestTableState(const std::string &table_key, IcebergTableStatus status);
	bool StartedBefore(timestamp_ms_t timestamp_ms) const;
	IcebergTransactionAlterUpdate &GetOrCreateAlter();
	IcebergTable &DeleteTable(IcebergTable &table);
	IcebergTable &RenameTable(IcebergTable &table, const std::string &new_name);
	bool MultiTableCommitAvailable() const;

public:
	//! Set while a MERGE INTO is planned: its UPDATE and DELETE actions are governed by write.merge.mode, not by
	//! write.update.mode and write.delete.mode
	bool planning_merge_into = false;

private:
	bool HasTableUpdate() const;
	IcebergTransactionAlterUpdate *GetAlterUpdate();
	bool CanUseMultiTableCommit(const IcebergTransactionAlterUpdate &alter_update) const;
	void VerifyAlterUpdateAtomicity(const IcebergTransactionAlterUpdate &alter_update) const;
	void CleanupMetadataFiles(ClientContext &context, const std::vector<std::string> &paths);
	void RefreshRetryTables(IcebergTransactionAlterUpdate &alter_update, const irs::containers::NodeHashSet<std::string> &table_keys,
	                        ClientContext &context);
	void CleanupFiles();
	//! Evict the touched tables' cached LoadTableResult so a retry after a failed commit (e.g. a 409
	//! conflict) doesn't keep reusing the same stale metadata.
	void EvictCachedTables();
	//! Commit outcome unknown (5xx / no HTTP status); CleanupFiles() then keeps the written files.
	bool commit_state_unknown = false;

private:
	DatabaseInstance &db;
	IcebergCatalog &catalog;
	AccessMode access_mode;

public:
	//! Schemas referenced by this transaction that have to stay alive for the duration of the transaction.
	irs::containers::NodeHashMap<std::string, std::shared_ptr<IcebergSchemaEntry>> schemas;
	//! Schemas staged by this transaction. These are separate from catalog-referenced schemas so both generations stay
	//! alive when a transaction creates a schema after referencing a stale entry with the same name.
	irs::containers::NodeHashMap<std::string, std::shared_ptr<IcebergSchemaEntry>> created_schemas;
	//! Tables referenced by this transaction that have to stay alive for the duration of the transaction.
	reference_map_t<IcebergTable, std::shared_ptr<IcebergTable>> tables;
	//! The visible state of every resolved table in this transaction.
	irs::containers::NodeHashMap<std::string, IcebergTransactionTableState> current_table_data;
	//! Declared after the schema and table states so update references are destroyed before the referenced states.
	IcebergTransactionUpdate transaction_update;

	//! views that have been created in this transaction, to be committed on commit.
	//! keyed by view_key (schema_namespace + view_name)
	irs::containers::NodeHashMap<std::string, std::unique_ptr<CreateViewInfo>> created_views;
	//! Resolved views belong to this transaction, never to the shared schema cache.
	irs::containers::NodeHashMap<std::string, std::unique_ptr<ViewCatalogEntry>> views;
	//! Keep replaced entries alive for statements already bound in this transaction.
	std::vector<std::unique_ptr<ViewCatalogEntry>> retired_views;
	//! Catalog view listings, keyed by schema name, with transaction-local lifetime.
	irs::containers::NodeHashMap<std::string, irs::containers::NodeHashSet<std::string>> listed_views;
	//! views that have been deleted in this transaction, to be deleted on commit.
	struct DeletedViewInfo {
		std::vector<std::string> namespace_items;
		std::string view_name;
	};
	irs::containers::NodeHashMap<std::string, DeletedViewInfo> deleted_views;

	irs::containers::NodeHashSet<std::string> deleted_schemas;

	bool called_list_schemas = false;
	//! Set of schemas that this transaction has listed tables for
	irs::containers::NodeHashSet<std::string> listed_schemas;

	irs::containers::NodeHashSet<std::string> looked_up_entries;
	absl::Mutex lock;

	irs::containers::NodeHashMap<std::string, SchemaPropertyUpdates> schema_property_updates;
};

void ApplyTableUpdate(IcebergTable &table_info, IcebergTransaction &iceberg_transaction,
                      const std::function<void(IcebergTable &)> &callback);

} // namespace duckdb
