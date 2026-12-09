//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/helper.hpp"
#include "iresearch/storage/table_io_manager.hpp"
#include "iresearch/storage/write_ahead_log.hpp"
#include "iresearch/storage/database_size.hpp"
#include "iresearch/storage/checkpoint/checkpoint_options.hpp"
#include "iresearch/storage/storage_options.hpp"

namespace duckdb {
struct AttachOptions;
class BlockManager;
class Catalog;
class CheckpointWriter;
class DataTable;
class DatabaseInstance;
class TransactionManager;
class TableCatalogEntry;
struct PersistentCollectionData;

class StorageCommitState {
public:
	// Destruction of this object, without prior call to FlushCommit,
	// will roll back the committed changes.
	virtual ~StorageCommitState() {
	}

	//! Revert the commit
	virtual void RevertCommit() = 0;
	//! Write the commit's WAL flush marker. With sync_now the WAL is synced up to it before returning;
	//! otherwise the marker is only pushed to the OS and the WAL offset to sync up to is returned (0 if
	//! nothing was written, or it was synced here)
	virtual idx_t FlushCommit(bool sync_now) = 0;

	virtual void AddRowGroupData(DataTable &table, idx_t start_index, idx_t count,
	                             unique_ptr<PersistentCollectionData> row_group_data) = 0;
	virtual optional_ptr<PersistentCollectionData> GetRowGroupData(DataTable &table, idx_t start_index,
	                                                               idx_t &count) = 0;
	virtual bool HasRowGroupData() {
		return false;
	}
};

//! StorageManager is responsible for managing the in-memory storage of a database.
class StorageManager {
public:
	StorageManager(AttachedDatabase &db, string path, AttachOptions &options);
	~StorageManager();

public:
	static StorageManager &Get(AttachedDatabase &db);
	static StorageManager &Get(Catalog &catalog);

	//! Initialize the in-memory database.
	void Initialize(QueryContext context);

	static bool TargetAtLeastVersion(StorageVersion version, idx_t target_version);
	static bool TargetAtLeastVersion(StorageVersion version, StorageVersion target_version);
	static bool IsPriorToVersion(StorageVersion version, StorageVersion target_version);

	DatabaseInstance &GetDatabase();
	AttachedDatabase &GetAttached() const {
		return db;
	}

	//! Gets the size of the WAL, or zero, if there is no WAL.
	idx_t GetWALSize();
	bool HasWAL() const;
	void AddWALSize(idx_t size);
	void SetWALSize(idx_t size);
	//! Gets the WAL of the StorageManager, or nullptr, if there is no WAL.
	optional_ptr<WriteAheadLog> GetWAL();
	//! Acquires commit_lock
	unique_lock<mutex> GetCommitLock();

	//! Returns the database path
	string GetDBPath() const {
		return path;
	}
	bool IsLoaded() const {
		return load_complete;
	}
	bool InMemory() const;

	bool AutomaticCheckpoint(idx_t estimated_wal_bytes);
	void CreateCheckpoint(QueryContext context, CheckpointOptions options = CheckpointOptions());
	DatabaseSize GetDatabaseSize();
	vector<MetadataBlockInfo> GetMetadataInfo();
	shared_ptr<TableIOManager> GetTableIOManager(BoundCreateTableInfo *info);
	BlockManager &GetBlockManager();
	void Destroy();

	StorageVersion GetStorageVersion() const {
		D_ASSERT(HasStorageVersion());
		return storage_version;
	}
	bool HasStorageVersion() const {
		return storage_version != StorageVersion::INVALID;
	}
	bool CompressionIsEnabled() const {
		return storage_options.compress_in_memory == CompressInMemory::COMPRESS;
	}

protected:
	//! The attached database managed by this storage manager.
	AttachedDatabase &db;
	//! The path of the database
	string path;
	//! The WriteAheadLog of the storage manager
	unique_ptr<WriteAheadLog> wal;
	//! Held by every commit with changes from its append to its commit or revert, and by a checkpoint at start and end
	mutex commit_lock;
	//! Whether or not the database is opened in read-only mode
	bool read_only;
	//! When loading a database, we do not yet set the wal-field. Therefore, GetWriteAheadLog must
	//! return nullptr when loading a database
	bool load_complete = false;
	//! The storage compatibility version when reading and writing from this database
	StorageVersion storage_version;
	//! Estimated size of changes for determining automatic checkpointing on in-memory databases
	atomic<idx_t> wal_size;
	//! Storage options passed in through configuration
	StorageOptions storage_options;
	//! The BlockManager to read from and write to blocks, both for the metadata and the data itself.
	unique_ptr<BlockManager> block_manager;
	//! The table I/O manager.
	unique_ptr<TableIOManager> table_io_manager;
};
} // namespace duckdb
