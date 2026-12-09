//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/checkpoint_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/catalog/duck_catalog.hpp"
#include "iresearch/storage/partial_block_manager.hpp"

namespace duckdb {

// Forward declaration.
class AttachedDatabase;
class BlockManager;
class CatalogEntry;
struct CatalogTransaction;
class ClientContext;
class ColumnSegment;
class DatabaseInstance;
class Deserializer;
class Connection;
class DuckTransaction;
class DuckTransactionManager;
class IndexCatalogEntry;

class MetadataManager;
class MetadataReader;
class SchemaCatalogEntry;
class SequenceCatalogEntry;
class Serializer;
class ScalarMacroCatalogEntry;
class TableMacroCatalogEntry;
class TableCatalogEntry;
class TriggerCatalogEntry;
class ViewCatalogEntry;
class TableDataWriter;
class TypeCatalogEntry;
struct BoundCreateTableInfo;
struct CheckpointOptions;

//! Wrapper to manage the lifetime of a checkpoint connection and transaction.
class ActiveCheckpointWrapper {
public:
	//! Creates a connection if we have a context.
	//! If there is no context, we are on shutdown and a checkpoint connection/transaction is not created.
	ActiveCheckpointWrapper(optional_ptr<ClientContext> context, AttachedDatabase &db,
	                        DuckTransactionManager &transaction_manager);

	~ActiveCheckpointWrapper();

	//! Registers the checkpoint (id, bound, active checkpoint), through a checkpoint transaction if there is a context
	void Begin(CheckpointOptions &options);
	void Commit();
	//! The context of the checkpoint connection, null when there is none (shutdown path)
	optional_ptr<ClientContext> GetCheckpointContext() const;

private:
	AttachedDatabase &db;
	DuckTransactionManager &transaction_manager;
	unique_ptr<Connection> checkpoint_connection;
	optional_ptr<ClientContext> checkpoint_context;
	optional_ptr<DuckTransaction> checkpoint_transaction;
	//! Whether Begin registered an active checkpoint that Commit has not reset yet
	bool active = false;
};

class CheckpointWriter {
public:
	explicit CheckpointWriter(AttachedDatabase &db) : db(db) {
	}
	virtual ~CheckpointWriter() {
	}

	//! The database
	AttachedDatabase &db;

	virtual void CreateCheckpoint() = 0;
	virtual MetadataManager &GetMetadataManager() = 0;
	virtual MetadataWriter &GetMetadataWriter() = 0;
	virtual unique_ptr<TableDataWriter> GetTableDataWriter(TableCatalogEntry &table) = 0;

protected:
	virtual void WriteTable(TableCatalogEntry &table, Serializer &serializer) = 0;
};

} // namespace duckdb
