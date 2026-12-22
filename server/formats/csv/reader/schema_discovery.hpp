//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_schema_discovery.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/formats/multi_file/list.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/reader/buffer_manager.hpp"
#include "server/formats/csv/reader/schema.hpp"

namespace duckdb {

struct CSVSchemaDiscovery {
	//! "replace_null_with_varchar" is false when the caller combines this schema with the schemas of other files -
	//! columns without any value must stay SQLNULL until every file has been seen, or they widen the other schemas
	static CSVSchema SchemaDiscovery(ClientContext &context, std::shared_ptr<CSVBufferManager> &buffer_manager,
	                                 CSVReaderOptions &options, const MultiFileOptions &file_options,
	                                 std::vector<LogicalType> &return_types, std::vector<Identifier> &names,
	                                 MultiFileList &multi_file_list, bool replace_null_with_varchar = true);
};

} // namespace duckdb
