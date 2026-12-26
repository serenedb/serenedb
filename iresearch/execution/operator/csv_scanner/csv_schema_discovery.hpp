////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_schema.hpp"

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
