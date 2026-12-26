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

#include "iresearch/common/types/column/partitioned_column_data.hpp"
#include "iresearch/common/open_file_info.hpp"

#include <absl/container/btree_map.h>

namespace duckdb {
struct MultiFilePushdownInfo;

struct HivePartitioningFilterInfo {
	irs::containers::NodeHashMap<std::string, column_t> column_map;
	bool hive_enabled;
	bool filename_enabled;
};

class HivePartitioning {
public:
	//! The directory name that is written for a NULL partition value
	static constexpr const char *DEFAULT_PARTITION_NAME = "__HIVE_DEFAULT_PARTITION__";

public:
	//! Parse a filename that follows the hive partitioning scheme
	DUCKDB_API static absl::btree_map<std::string, std::string> Parse(std::string_view filename);
	//! Prunes a list of filenames based on a set of filters, can be used by TableFunctions in the
	//! pushdown_complex_filter function to skip files with filename-based filters. Also removes the filters that always
	//! evaluate to true.
	DUCKDB_API static void ApplyFiltersToFileList(ClientContext &context, std::vector<OpenFileInfo> &files,
	                                              std::vector<std::unique_ptr<Expression>> &filters,
	                                              const HivePartitioningFilterInfo &filter_info,
	                                              MultiFilePushdownInfo &info);

	DUCKDB_API static Value GetValue(ClientContext &context, std::string_view key, std::string_view value,
	                                 const LogicalType &type);
	//! Escape a hive partition key or value using URL encoding
	DUCKDB_API static std::string Escape(std::string_view input);
	//! Escape a non-NULL hive partition value, avoiding a collision with the NULL partition directory
	DUCKDB_API static std::string EscapeValue(std::string_view input);
	//! Unescape a hive partition key or value encoded using URL encoding
	DUCKDB_API static std::string Unescape(std::string_view input);
	//! Whether the value is a null marker when detecting Hive partition types
	DUCKDB_API static bool IsNull(std::string_view input);
};

} // namespace duckdb
