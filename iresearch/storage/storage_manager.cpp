#include "iresearch/storage/storage_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/storage/checkpoint_manager.hpp"
#include "iresearch/storage/in_memory_block_manager.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/storage/table/column_data.hpp"
#include "iresearch/storage/table/in_memory_checkpoint.hpp"
#include "iresearch/catalog/duck_catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/transaction/duck_transaction.hpp"
#include "iresearch/transaction/duck_transaction_manager.hpp"
#include "iresearch/storage/data_table.hpp"

namespace duckdb {

void StorageOptions::Initialize(unordered_map<string, Value> &options) {
	for (auto &entry : options) {
		if (entry.first == "compress") {
			if (entry.second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>()) {
				compress_in_memory = CompressInMemory::COMPRESS;
			} else {
				compress_in_memory = CompressInMemory::DO_NOT_COMPRESS;
			}
		} else {
			throw BinderException("Unrecognized option for attach \"%s\"", entry.first);
		}
	}
}

StorageManager::StorageManager(AttachedDatabase &db, string path_p, AttachOptions &options)
    : db(db), path(std::move(path_p)), read_only(options.access_mode == AccessMode::READ_ONLY), wal_size(0) {
	if (path.empty()) {
		path = IN_MEMORY_PATH;
		return;
	}
	if (path != IN_MEMORY_PATH) {
		throw NotImplementedException("Cannot open \"%s\": DuckDB database files are not supported", path);
	}
	storage_options.Initialize(options.options);
}

StorageManager::~StorageManager() {
}

StorageManager &StorageManager::Get(AttachedDatabase &db) {
	return db.GetStorageManager();
}
StorageManager &StorageManager::Get(Catalog &catalog) {
	return StorageManager::Get(catalog.GetAttached());
}

DatabaseInstance &StorageManager::GetDatabase() {
	return db.GetDatabase();
}

ObjectCache &ObjectCache::GetObjectCache(ClientContext &context) {
	return context.db->GetObjectCache();
}

idx_t StorageManager::GetWALSize() {
	return wal_size;
}

void StorageManager::AddWALSize(idx_t size) {
	wal_size += size;
}

void StorageManager::SetWALSize(idx_t size) {
	wal_size = size;
}

optional_ptr<WriteAheadLog> StorageManager::GetWAL() {
	if (InMemory() || read_only || !load_complete) {
		return nullptr;
	}
	return wal.get();
}

// comparison used to see whether the storage version is compatible
bool StorageManager::TargetAtLeastVersion(StorageVersion target_version, idx_t storage_version) {
	if (storage_version < static_cast<idx_t>(target_version)) {
		// storage version is lower then required storage version
		return false;
	}
	return true;
}

// comparison used to see whether the storage version is compatible
bool StorageManager::IsPriorToVersion(StorageVersion target_version, StorageVersion storage_version) {
	if (storage_version < target_version) {
		// storage version is lower then required storage version
		return true;
	}
	return false;
}

bool StorageManager::TargetAtLeastVersion(StorageVersion target_version, StorageVersion storage_version) {
	if (storage_version < target_version) {
		// storage version is lower then required storage version
		return false;
	}
	return true;
}

bool StorageManager::HasWAL() const {
	if (InMemory() || read_only || !load_complete) {
		return false;
	}
	return true;
}

unique_lock<mutex> StorageManager::GetCommitLock() {
	return unique_lock<mutex>(commit_lock);
}

bool StorageManager::InMemory() const {
	D_ASSERT(!path.empty());
	return path == IN_MEMORY_PATH;
}

class InMemoryTableIOManager : public TableIOManager {
public:
	explicit InMemoryTableIOManager(BlockManager &block_manager) : block_manager(block_manager) {
	}

	BlockManager &block_manager;

public:
	BlockManager &GetIndexBlockManager() override {
		return block_manager;
	}
	BlockManager &GetBlockManagerForRowData() override {
		return block_manager;
	}
	MetadataManager &GetMetadataManager() override {
		return block_manager.GetMetadataManager();
	}
	idx_t GetRowGroupSize() const override {
		return DEFAULT_ROW_GROUP_SIZE;
	}
};

void StorageManager::Initialize(QueryContext context) {
	if (read_only) {
		throw CatalogException("Cannot launch in-memory database in read-only mode!");
	}
	block_manager = make_uniq<InMemoryBlockManager>(BufferManager::GetBufferManager(db), DEFAULT_BLOCK_ALLOC_SIZE,
	                                                DEFAULT_BLOCK_HEADER_STORAGE_SIZE);
	table_io_manager = make_uniq<InMemoryTableIOManager>(*block_manager);
	storage_version = StorageVersion::SDB_LATEST;
	load_complete = true;
}

void StorageManager::CreateCheckpoint(QueryContext context, CheckpointOptions options) {
	if (read_only || !load_complete) {
		return;
	}
	unique_ptr<StorageLockKey> vacuum_lock;
	if (options.type != CheckpointType::CONCURRENT_CHECKPOINT) {
		auto &transaction_manager = GetAttached().GetTransactionManager().Cast<DuckTransactionManager>();
		vacuum_lock = transaction_manager.TryGetVacuumLock();
		if (!vacuum_lock) {
			if (options.type == CheckpointType::FULL_CHECKPOINT) {
				options.type = CheckpointType::CONCURRENT_CHECKPOINT;
			} else {
				// nothing to do
				return;
			}
		}
	}

	if (db.GetStorageExtension()) {
		db.GetStorageExtension()->OnCheckpointStart(db, options);
	}

	auto &config = DBConfig::Get(db);
	// We only need to checkpoint if there is anything in the WAL.
	auto wal_size = GetWALSize();
	if (wal_size > 0 || config.options.force_checkpoint || options.action == CheckpointAction::ALWAYS_CHECKPOINT) {
		try {
			// Start timing the checkpoint.
			auto client_context = context.GetClientContext();
			MetricsTimer timer;
			if (client_context) {
				timer = client_context->client_data->profiler->StartTimer<MetricStorageCheckpointLatency>();
			}

			// Write the checkpoint.
			InMemoryCheckpointer checkpointer(context, db, *block_manager, *this, options);
			checkpointer.CreateCheckpoint();
			timer.EndTimer();

		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (db.IsInitialDatabase()) {
				ValidChecker::Invalidate(db.GetDatabase(), error.RawMessage());
				throw FatalException("Failed to create checkpoint because of error: %s", error.RawMessage());
			}
			// A non-initial database can be detached and reattached, so scope invalidation to this db.
			db.Invalidate(error.RawMessage());
			throw IOException("Checkpoint failed for database %s. The database has been invalidated. Original "
			                  "error: %s",
			                  db.GetName(), error.RawMessage());
		}
	}

	if (db.GetStorageExtension()) {
		db.GetStorageExtension()->OnCheckpointEnd(db, options);
	}
}

void StorageManager::Destroy() {
	if (!load_complete) {
		return;
	}
	vector<reference<SchemaCatalogEntry>> schemas;
	// we scan the set of committed schemas
	auto &catalog = Catalog::GetCatalog(db).Cast<DuckCatalog>();
	catalog.ScanSchemas([&](SchemaCatalogEntry &entry) { schemas.push_back(entry); });

	vector<reference<DuckTableEntry>> tables;
	for (auto &schema : schemas) {
		schema.get().Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal) {
				return;
			}
			if (entry.type == CatalogType::TABLE_ENTRY) {
				tables.push_back(entry.Cast<DuckTableEntry>());
			}
		});
	}

	for (auto &table : tables) {
		auto &data_table = table.get().GetStorage();
		data_table.Destroy();
	}
}

DatabaseSize StorageManager::GetDatabaseSize() {
	return DatabaseSize();
}

vector<MetadataBlockInfo> StorageManager::GetMetadataInfo() {
	auto &metadata_manager = block_manager->GetMetadataManager();
	return metadata_manager.GetMetadataInfo();
}

bool StorageManager::AutomaticCheckpoint(idx_t estimated_wal_bytes) {
	auto &config = DBConfig::Get(db).options;
	auto initial_size = NumericCast<idx_t>(GetWALSize());
	idx_t expected_wal_size = initial_size + estimated_wal_bytes;
	return expected_wal_size > config.checkpoint_wal_size;
}

shared_ptr<TableIOManager> StorageManager::GetTableIOManager(BoundCreateTableInfo *info /*info*/) {
	// This is an unmanaged reference. No ref/deref overhead. Lifetime of the
	// TableIoManager follows lifetime of the StorageManager (this).
	return shared_ptr<TableIOManager>(shared_ptr<char>(nullptr), table_io_manager.get());
}

BlockManager &StorageManager::GetBlockManager() {
	return *block_manager;
}

} // namespace duckdb
