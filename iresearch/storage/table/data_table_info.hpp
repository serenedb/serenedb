//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/data_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/schema_info.hpp"
#include "iresearch/storage/storage_lock.hpp"
#include "iresearch/storage/table/table_index_list.hpp"

namespace duckdb {
class AttachedDatabase;
class DatabaseInstance;
struct CheckpointOptions;
class TableIOManager;
class RowGroupCollection;

struct DataTableInfo {
	friend class DataTable;

public:
	DataTableInfo(AttachedDatabase &db, shared_ptr<TableIOManager> table_io_manager_p,
	              shared_ptr<SchemaInfo> schema_info, Identifier table);

	//! Bind unknown indexes throwing an exception if binding fails.
	//! Only binds the specified index type, or all if no type is specified.
	void BindIndexes(ClientContext &context, const optional<string> &index_type = {});

	//! Whether or not the table is temporary
	bool IsTemporary() const;

	AttachedDatabase &GetDB() const {
		return db;
	}

	TableIOManager &GetIOManager() {
		return *table_io_manager;
	}

	TableIndexList &GetIndexes() {
		return indexes;
	}
	//! Find and move out an IndexStorageInfo by name from the stored collection.
	IndexStorageInfo ExtractIndexStorageInfo(const Identifier &name);
	bool AppendRequiresNewRowGroup(RowGroupCollection &collection, optional_idx checkpoint_id);
	optional_idx CheckpointRowGroupCount(const CheckpointOptions &options) const;
	void VerifyIndexBuffers() const;

	Identifier GetSchemaName();
	//! The full (possibly nested) schema path of the table
	vector<Identifier> GetSchemaPath() const;
	void SetSchemaInfo(shared_ptr<SchemaInfo> info);
	Identifier GetTableName();
	void SetTableName(Identifier name);
	idx_t GetTableOid() const {
		return table_oid;
	}
	void SetTableOid(idx_t oid) {
		table_oid = oid;
	}

	atomic<transaction_t> last_append_commit {0};
	StorageLock alter_lock;

private:
	//! The database instance of the table
	AttachedDatabase &db;
	//! The table IO manager
	shared_ptr<TableIOManager> table_io_manager;
	//! Lock for modifying the name
	mutable mutex name_lock;
	//! The schema of the table
	shared_ptr<SchemaInfo> schema_info;
	//! The name of the table
	Identifier table;
	atomic<idx_t> table_oid {0};
	//! The physical list of indexes of this table
	TableIndexList indexes;
	//! Index storage information of the indexes created by this table
	vector<IndexStorageInfo> index_storage_infos;
	//! The last seen checkpoint while doing a concurrent operation, if any
	optional_idx last_seen_checkpoint;
	//! The amount of row groups the checkpoint is processing
	optional_idx checkpoint_row_group_count;
};

} // namespace duckdb
