//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/storage/object_cache.hpp"

namespace duckdb {

class AttachedDatabase;
class ClientContext;
class CatalogSearchPath;
class FileOpener;
class FileSystem;
class QueryProfiler;
class QueryResult;
class PreparedStatementEntry;
class RandomEngine;
class BufferManager;

struct ShellData {
	std::unique_ptr<QueryResult> last_result;
	bool last_result_referenced = false;
};

struct ClientData {
public:
	explicit ClientData(ClientContext &context, std::shared_ptr<AttachedDatabase> shared_temporary_objects);
	~ClientData();

public:
	//! The query profiler of this client.
	std::shared_ptr<QueryProfiler> profiler;

	//! The set of temporary objects belonging to this client.
	std::shared_ptr<AttachedDatabase> temporary_objects;
	//! The set of bound prepared statements belonging to this client.
	identifier_map_t<std::shared_ptr<PreparedStatementEntry>> prepared_statements;
	std::unique_ptr<SequenceSession> sequence_session;

	//! The random generator used by random().
	//! Its seed value can be set by setseed().
	std::unique_ptr<RandomEngine> random_engine;

	//! The catalog search path.
	std::unique_ptr<CatalogSearchPath> catalog_search_path;
	//! The instance's default database as it was when this client connected; later DatabaseManager::SetDefaultDatabase
	//! calls only affect new clients. Empty when there was none.
	Identifier default_database;
	GlobalObjectCache::Handle object_cache;
	void SetDefaultDatabase(DatabaseInstance &db, const Identifier &name);

	//! The file opener of the client context.
	std::unique_ptr<FileOpener> file_opener;
	//! The clients' file system wrapper.
	std::unique_ptr<FileSystem> client_file_system;
	//! The clients' buffer manager wrapper.
	std::unique_ptr<BufferManager> client_buffer_manager;
	std::unique_ptr<ShellData> shell;

public:
	DUCKDB_API static ClientData &Get(ClientContext &context);
	DUCKDB_API static const ClientData &Get(const ClientContext &context);
};

} // namespace duckdb
