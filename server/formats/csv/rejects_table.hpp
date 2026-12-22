//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/csv_rejects_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/storage/object_cache.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/typedefs.hpp"
#include <memory>
#include <string>
#include "iresearch/common/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

struct ReadCSVData;
class TableCatalogEntry;
class ClientContext;

class CSVRejectsTable : public ObjectCacheEntry {
public:
	CSVRejectsTable(std::string rejects_scan, std::string rejects_error)
	    : count(0), scan_table(std::move(rejects_scan)), errors_table(std::move(rejects_error)) {
	}
	absl::Mutex write_lock;
	//! Guards the file indexes below - separate from the write lock, which is held while the tables are written
	absl::Mutex file_index_lock;
	idx_t file_index_query_id = DConstants::INVALID_INDEX;
	idx_t next_file_index = 0;
	irs::containers::NodeHashMap<const void *, idx_t> scan_file_index_base;
	std::string name;
	idx_t count;
	std::string scan_table;
	std::string errors_table;

	static std::shared_ptr<CSVRejectsTable> GetOrCreate(ClientContext &context, const std::string &rejects_scan,
	                                               const std::string &rejects_error);

	void InitializeTable(ClientContext &context, const ReadCSVData &options);
	//! The first file index of a scan. The files of a scan get a block of indexes, so that they keep the order they
	//! have in the scan, and the scans of a query do not report their files under the same indexes
	idx_t GetFileIndexBase(idx_t query_id, const void *scan_key, idx_t file_count);
	TableCatalogEntry &GetErrorsTable(ClientContext &context);
	TableCatalogEntry &GetScansTable(ClientContext &context);

	static std::string ObjectType() {
		return "csv_rejects_table_cache";
	}

	std::string GetObjectType() override {
		return ObjectType();
	}

	// Rejects table records the overall error counts, which is relatively small and should not be evicted.
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx {};
	}

private:
	//! Current File Index being used in the query
	//! Current Query ID being executed
};

} // namespace duckdb
