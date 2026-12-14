//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/read_file.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/multi_file_function.hpp"
#include "iresearch/common/allocator.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

struct ReadFileOptions : public BaseFileReaderOptions {
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
};

struct ReadFileBindData : public TableFunctionData {
	std::unique_ptr<BaseFileReaderOptions> options;

	static constexpr const idx_t FILE_NAME_COLUMN = 0;
	static constexpr const idx_t FILE_CONTENT_COLUMN = 1;
	static constexpr const idx_t FILE_SIZE_COLUMN = 2;
	static constexpr const idx_t FILE_LAST_MODIFIED_COLUMN = 3;
};

struct ReadFileGlobalState : public GlobalTableFunctionState {
	ReadFileGlobalState() {
	}

	std::shared_ptr<MultiFileList> file_list;
	std::vector<idx_t> column_ids;
	bool requires_file_open = false;
	FileCompressionType compression;
	bool requires_file_metadata = false;
};

struct ReadFileLocalState : public LocalTableFunctionState {
	AllocatedData content;
};

} // namespace duckdb
