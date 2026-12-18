//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/csv_rejects_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include "iresearch/common/typedefs.hpp"
#include <string>
#include <utility>
#include "iresearch/common/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class TableCatalogEntry;
class ClientContext;

class CSVRejectsTable {
public:
	CSVRejectsTable(std::string rejects_scan, std::string rejects_error)
	    : count(0), scan_table(std::move(rejects_scan)), errors_table(std::move(rejects_error)) {
	}
	absl::Mutex write_lock;
	idx_t file_index_query_id = DConstants::INVALID_INDEX;
	idx_t next_file_index = 0;
	irs::containers::NodeHashMap<const void *, idx_t> scan_file_index_base;
	idx_t count;
	std::string scan_table;
	std::string errors_table;

	static CSVRejectsTable &GetOrCreate(ClientContext &context, const std::string &rejects_scan,
	                                    const std::string &rejects_error);

	void InitializeTable(ClientContext &context);
	//! The first file index of a scan. The files of a scan get a block of indexes, so that they keep the order they
	//! have in the scan, and the scans of a query do not report their files under the same indexes
	idx_t GetFileIndexBase(idx_t query_id, const void *scan_key, idx_t file_count) ABSL_EXCLUSIVE_LOCKS_REQUIRED(write_lock);
	TableCatalogEntry &GetErrorsTable(ClientContext &context);
	TableCatalogEntry &GetScansTable(ClientContext &context);
};

struct CSVRejectsTables {
	absl::Mutex lock;
	irs::containers::NodeHashMap<std::pair<std::string, std::string>, CSVRejectsTable> entries ABSL_GUARDED_BY(lock);
};

} // namespace duckdb
