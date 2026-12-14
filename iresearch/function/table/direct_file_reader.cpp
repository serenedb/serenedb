#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/table/direct_file_reader.hpp"

#include "iresearch/formats/row_input.hpp"
#include "iresearch/function/table/read_file.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"
#include "iresearch/storage/caching_mode.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

DirectFileReader::DirectFileReader(OpenFileInfo file_p, const LogicalType &type)
    : BaseFileReader(std::move(file_p)), done(false), type(type) {
	columns.push_back(MultiFileColumnDefinition("filename", LogicalType::VARCHAR));
	columns.push_back(MultiFileColumnDefinition("content", type));
	columns.push_back(MultiFileColumnDefinition("size", LogicalType::BIGINT));
	columns.push_back(MultiFileColumnDefinition("last_modified", LogicalType::TIMESTAMP_TZ));
}

DirectFileReader::~DirectFileReader() {
}

std::unique_ptr<BaseStatistics> DirectFileReader::GetStatistics(ClientContext &context, const Identifier &name) {
	return nullptr;
}

bool DirectFileReader::TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
                                         LocalTableFunctionState &lstate) {
	auto &state = gstate.Cast<ReadFileGlobalState>();
	return file_list_idx.GetIndex() < state.file_list->GetTotalFileCount() && !done.load(std::memory_order_relaxed);
}

static void AssertMaxFileSize(const std::string &file_name, idx_t file_size) {
	const auto max_file_size = NumericLimits<uint32_t>::Maximum();
	if (file_size > max_file_size) {
		throw InvalidInputException(absl::StrCat("File '", file_name, "' size (",
		                                         StringUtil::BytesToHumanReadableString(file_size),
		                                         ") exceeds maximum allowed file (",
		                                         StringUtil::BytesToHumanReadableString(max_file_size), ")"));
	}
}

static inline void VERIFY(const std::string &filename, const string_t &content) {
	if (!Utf8Proc::IsValid(content.GetData(), content.GetSize())) {
		throw InvalidInputException("read_text: could not read content of file '%s' as valid UTF-8 encoded text. You "
		                            "may want to use read_blob instead.",
		                            filename);
	}
}

AsyncResult DirectFileReader::Scan(ClientContext &context, GlobalTableFunctionState &global_state,
                                   LocalTableFunctionState &local_state, DataChunk &output,
                                   optional_ptr<const InterruptState>) {
	auto &state = global_state.Cast<ReadFileGlobalState>();
	if (done.load(std::memory_order_relaxed) || file_list_idx.GetIndex() >= state.file_list->GetTotalFileCount()) {
		return AsyncResult(SourceResultType::FINISHED);
	}

	auto files = state.file_list;

	auto &fs = FileSystem::GetFileSystem(context);
	const idx_t out_idx = 0;

	std::unique_ptr<FileHandle> file_handle = nullptr;
	std::optional<FileMetadata> file_metadata;
	const bool is_remote = FileSystem::IsRemoteFile(file.path);

	// Remote metadata is obtained from the opened handle so it can use the remote file cache and validators.
	if (state.requires_file_open || (state.requires_file_metadata && is_remote)) {
		auto flags = FileFlags::FILE_FLAGS_READ;
		if (is_remote) {
			flags |= FileFlags::FILE_FLAGS_DIRECT_IO;
		}
		flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
		if (state.requires_file_open) {
			flags.SetCompression(state.compression);
		}
		file_handle = fs.OpenFile(file, flags);
	} else if (state.requires_file_metadata) {
		file_metadata = fs.GetStatsIfExists(file);
		if (!file_metadata) {
			done.store(true, std::memory_order_relaxed);
			return SourceResultType::FINISHED;
		}
	} else {
		// At least verify that the file exist
		// The globbing behavior in remote filesystems can lead to files being listed that do not actually exist
		if (is_remote && !fs.FileExists(file.path)) {
			done.store(true, std::memory_order_relaxed);
			return SourceResultType::FINISHED;
		}
	}

	for (idx_t col_idx = 0; col_idx < state.column_ids.size(); col_idx++) {
		// We utilize projection pushdown to avoid potentially expensive fs operations.
		auto proj_idx = state.column_ids[col_idx];
		if (proj_idx == COLUMN_IDENTIFIER_ROW_ID) {
			continue;
		}
		if (proj_idx == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
			FlatVector::GetDataMutable<int64_t>(output.data[col_idx])[out_idx] = 0;
			continue;
		}
		if (IsVirtualColumn(proj_idx)) {
			continue;
		}
		try {
			switch (proj_idx) {
			case ReadFileBindData::FILE_NAME_COLUMN: {
				auto &file_name_vector = output.data[col_idx];
				auto file_name_string = StringVector::AddString(file_name_vector, file.path);
				FlatVector::GetDataMutable<string_t>(file_name_vector)[out_idx] = file_name_string;
			} break;
			case ReadFileBindData::FILE_CONTENT_COLUMN: {
				AssertMaxFileSize(file.path, file_handle->GetFileSize());
				auto &content = local_state.Cast<ReadFileLocalState>().content;
				const auto max_size = NumericLimits<uint32_t>::Maximum();
				const auto size = ReadFileToEnd(context, *file_handle, file.path, BufferAllocator::Get(context),
				                                content, 0, max_size);
				AssertMaxFileSize(file.path, size);

				auto &file_content_vector = output.data[col_idx];
				auto &content_string = FlatVector::GetDataMutable<string_t>(file_content_vector)[out_idx];
				content_string = string_t(char_ptr_cast(content.get()), NumericCast<uint32_t>(size));

				if (type == LogicalType::VARCHAR) {
					VERIFY(file.path, content_string);
				}
			} break;
			case ReadFileBindData::FILE_SIZE_COLUMN: {
				auto &file_size_vector = output.data[col_idx];
				D_ASSERT(file_metadata.has_value() || file_handle);
				auto file_size =
				    file_metadata ? file_metadata->file_size : NumericCast<int64_t>(file_handle->GetFileSize());
				FlatVector::GetDataMutable<int64_t>(file_size_vector)[out_idx] = file_size;
			} break;
			case ReadFileBindData::FILE_LAST_MODIFIED_COLUMN: {
				auto &last_modified_vector = output.data[col_idx];
				// This can sometimes fail (e.g. httpfs file system cant always parse the last modified time
				// correctly)
				try {
					D_ASSERT(file_metadata.has_value() || file_handle);
					const auto timestamp_seconds = file_metadata
					                                   ? file_metadata->last_modification_time
					                                   : file_handle->file_system.GetLastModifiedTime(*file_handle);
					FlatVector::GetDataMutable<timestamp_tz_t>(last_modified_vector)[out_idx] =
					    timestamp_tz_t(timestamp_seconds);
				} catch (std::exception &ex) {
					ErrorData error(ex);
					if (error.Type() == ExceptionType::CONVERSION) {
						FlatVector::SetNull(last_modified_vector, out_idx, true);
					} else {
						throw;
					}
				}
			} break;
			default:
				break;
			}
		}
		// Filesystems are not required to support all operations, so we just set the column to NULL if not
		// implemented
		catch (std::exception &ex) {
			ErrorData error(ex);
			if (error.Type() == ExceptionType::NOT_IMPLEMENTED) {
				FlatVector::SetNull(output.data[col_idx], out_idx, true);
			} else {
				throw;
			}
		}
	}
	output.SetChildCardinality(1);
	done.store(true, std::memory_order_relaxed);
	return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
}

void DirectFileReader::Lookup(ClientContext &context, GlobalTableFunctionState &global_state,
                              LocalTableFunctionState &local_state, std::span<const int64_t> rows,
                              std::span<idx_t> survivors, DataChunk &chunk) {
	for (idx_t i = 0; i < rows.size(); i++) {
		if (rows[i] != 0) {
			continue;
		}
		done.store(false, std::memory_order_relaxed);
		Scan(context, global_state, local_state, chunk, nullptr);
		if (chunk.size() != 0) {
			survivors[0] = i;
		}
		return;
	}
}

void DirectFileReader::FinishFile(ClientContext &context, GlobalTableFunctionState &gstate) {
	return;
}

double DirectFileReader::GetProgressInFile(ClientContext &context) {
	return done.load(std::memory_order_relaxed) ? 100.0 : 0.0;
}

void DirectFileReader::AddVirtualColumn(column_t virtual_column_id) {
	if (virtual_column_id != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
		throw InternalException("read_text/read_blob only supports file_row_number as a virtual column (got id %llu)",
		                        static_cast<uint64_t>(virtual_column_id));
	}
}

} // namespace duckdb
