//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_file_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_binary_parser.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/file_system.hpp"

namespace duckdb {

class PostgresBinaryFileReader {
public:
	static constexpr idx_t DEFAULT_BUFFER_SIZE = 32 * 1024 * 1024;
	//! Size of the binary COPY file header: the signature, followed by the flags field and the header
	//! extension area length (4 bytes each). Must match the header consumed by PostgresBinaryParser::CheckHeader.
	static constexpr idx_t COPY_FILE_HEADER_SIZE = PostgresConversion::COPY_HEADER_LENGTH + 8;

	PostgresBinaryFileReader(ClientContext &context, const std::string &file_path, std::vector<LogicalType> types,
	                         std::vector<PostgresType> postgres_types, PostgresTypeConfig type_config,
	                         const FileCompressionType &compression, idx_t buffer_size);

	bool ReadChunk(DataChunk &output);

private:
	bool FillBuffer();
	static idx_t FindLastCompleteRow(data_ptr_t buf, idx_t len);

private:
	std::vector<column_t> column_ids;
	PostgresBinaryParser parser;
	std::unique_ptr<FileHandle> file_handle;
	std::unique_ptr<data_t[]> read_buffer;
	idx_t buffer_size;
	idx_t leftover = 0;
	idx_t leftover_offset = 0;
	bool eof = false;
	bool header_scanned = false;
};

} // namespace duckdb
