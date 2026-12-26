#include "iresearch/storage/magic_bytes.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/storage_info.hpp"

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

	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS |
	                                    FileCompressionType::AUTO_DETECT);
	if (!handle) {
		return DataFileType::FILE_DOES_NOT_EXIST;
	}

	if (handle->IsPipe() || handle->IsAnonymousInput()) {
		return DataFileType::UNKNOWN_FILE;
	}
	// Zero-initialized so a short read at EOF still yields a well-defined (non-matching) classification.
	char buffer[MAGIC_BYTES_READ_SIZE] = {};
	if (handle->CanSeek()) {
		const auto to_read = std::min<idx_t>(MAGIC_BYTES_READ_SIZE, handle->GetFileSize());
		if (to_read) {
			handle->Read(context, buffer, to_read, 0);
		}
	} else {
		ReadUpTo(*handle, data_ptr_cast(buffer), sizeof(buffer), context);
	}

	return ClassifyMagicBytes(buffer);
}

} // namespace duckdb
