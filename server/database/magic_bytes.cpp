#include "server/database/magic_bytes.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/session/client_context.hpp"
#include "iresearch/utils/serializer/storage_info.hpp"

#include <cstring>

namespace duckdb {

static constexpr idx_t MAGIC_BYTES_READ_SIZE = 16;

static DataFileType ClassifyMagicBytes(const char *buffer) {
	if (memcmp(buffer, "SQLite format 3\0", 16) == 0) {
		return DataFileType::SQLITE_FILE;
	}
	if (memcmp(buffer, "PAR1", 4) == 0) {
		return DataFileType::PARQUET_FILE;
	}
	if (memcmp(buffer + MainHeader::MAGIC_BYTE_OFFSET, MainHeader::MAGIC_BYTES, MainHeader::MAGIC_BYTE_SIZE) == 0) {
		return DataFileType::DUCKDB_FILE;
	}
	return DataFileType::UNKNOWN_FILE;
}

DataFileType MagicBytes::CheckMagicBytes(QueryContext context, FileSystem &fs, const std::string &path) {
	if (path.empty() || path == IN_MEMORY_PATH) {
		return DataFileType::DUCKDB_FILE;
	}

	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
	if (!handle) {
		return DataFileType::FILE_DOES_NOT_EXIST;
	}

	// Zero-initialized so a short read at EOF still yields a well-defined (non-matching) classification.
	char buffer[MAGIC_BYTES_READ_SIZE] = {};
	const idx_t to_read = MinValue<idx_t>(MAGIC_BYTES_READ_SIZE, handle->GetFileSize());
	if (to_read > 0) {
		handle->Read(context, buffer, to_read, 0);
	}
	return ClassifyMagicBytes(buffer);
}

} // namespace duckdb
