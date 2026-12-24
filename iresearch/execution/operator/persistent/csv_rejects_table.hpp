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
#include "iresearch/common/constants.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class ClientContext;
class PhysicalOperator;
class TableCatalogEntry;

struct CSVRejectsState {
	absl::Mutex lock;
	idx_t query_id = DConstants::INVALID_INDEX;
	idx_t next_file_index = 0;
	irs::containers::FlatHashMap<const PhysicalOperator *, idx_t> scan_file_index_base;
};

struct CSVRejectsTables {
	optional_ptr<TableCatalogEntry> scans;
	optional_ptr<TableCatalogEntry> errors;
};

CSVRejectsTables GetOrCreateCSVRejectsTables(ClientContext &context, const std::string &rejects_scan,
                                             const std::string &rejects_error);

} // namespace duckdb
