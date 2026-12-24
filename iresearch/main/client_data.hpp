//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/client_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/storage/object_cache.hpp"

namespace duckdb {

class ClientContext;
class FileOpener;
class FileSystem;
class QueryProfiler;
class PreparedStatementEntry;
class RandomEngine;
class BufferManager;

struct ClientData {
public:
	explicit ClientData(ClientContext &context);
	~ClientData();

public:
	//! The query profiler of this client.
	std::shared_ptr<QueryProfiler> profiler;

	//! The set of bound prepared statements belonging to this client.
	identifier_map_t<std::shared_ptr<PreparedStatementEntry>> prepared_statements;

	//! The random generator used by random().
	//! Its seed value can be set by setseed().
	std::unique_ptr<RandomEngine> random_engine;

	//! The file opener of the client context.
	std::unique_ptr<FileOpener> file_opener;
	//! The clients' file system wrapper.
	std::unique_ptr<FileSystem> client_file_system;
	//! The clients' buffer manager wrapper.
	std::unique_ptr<BufferManager> client_buffer_manager;

public:
	DUCKDB_API static ClientData &Get(ClientContext &context);
	DUCKDB_API static const ClientData &Get(const ClientContext &context);
};

} // namespace duckdb
