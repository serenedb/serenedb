#include "iresearch/azure/azure_filesystem.hpp"

#include "iresearch/common/exception.hpp"
#include <memory>
#include "iresearch/common/types/value.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/client_context.hpp"

#include <azure/storage/common/storage_exception.hpp>

#include <absl/strings/str_cat.h>

#include "iresearch/azure/azure_storage_account_client.hpp"

namespace duckdb {

AzureContextState::AzureContextState(const AzureOptions &options) : options(options), is_valid(true) {
}

bool AzureContextState::IsValid() const {
	return is_valid;
}

void AzureContextState::QueryEnd() {
	is_valid = false;
}

AzureFileHandle::AzureFileHandle(AzureStorageFileSystem &fs, const OpenFileInfo &info, FileOpenFlags flags,
                                 FileType file_type, const AzureOptions &options)
    : FileHandle(fs, info.path, flags), flags(flags),
      // File info
      is_remote_loaded(false), file_type(file_type), length(0), last_modified(0),
      // Read info
      buffer_available(0), buffer_idx(0), file_offset(0), buffer_start(0), buffer_end(0),
      // Options
      options(options) {
	if (!flags.RequireParallelAccess() && !flags.DirectIO()) {
		read_buffer = std::unique_ptr<data_t[]>(new data_t[options.read_buffer_size]);
	}

	// Set metadata of file when available, it avoids to invoke to the storage to get them.
	if (info.extended_info) {
		auto &opts = info.extended_info->options;
		auto entry1 = opts.find("file_size");
		if (entry1 != opts.end()) {
			length = entry1->second.GetValue<uint64_t>();
		}
		auto entry2 = opts.find("last_modified");
		if (entry2 != opts.end()) {
			last_modified = entry2->second.GetValue<timestamp_t>();
		}
		auto entry3 = opts.find("etag");
		if (entry3 != opts.end()) {
			etag = StringValue::Get(entry3->second);
		}
		// When glob supplied the full metadata triplet for a read, skip the HEAD (GetProperties) on open.
		// Exclude trailing-slash paths: those follow the S3/Azure "foo/" dir-marker convention and must
		// still be resolved to FILE_TYPE_DIR by LoadRemoteFileInfo rather than pre-typed as a regular file.
		const bool have_all = entry1 != opts.end() && entry2 != opts.end() && entry3 != opts.end();
		const bool looks_like_dir = !info.path.empty() && info.path.back() == '/';
		if (have_all && !looks_like_dir && flags.OpenForReading() && !flags.OpenForWriting()) {
			file_type = FileType::FILE_TYPE_REGULAR;
			is_remote_loaded = true;
		}
	}
}

bool AzureFileHandle::PostConstruct() {
	return static_cast<AzureStorageFileSystem &>(file_system).LoadFileInfo(*this);
}

void AzureFileHandle::Abort() {
	aborted = true;
}

bool AzureStorageFileSystem::LoadFileInfo(AzureFileHandle &handle) {
	try {
		LoadRemoteFileInfo(handle);
		if (handle.flags.ReturnNullIfExists()) {
			return false;
		}
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && handle.flags.ReturnNullIfNotExists()) {
			return false;
		}
		throw IOException(
		    {{"status_code", absl::StrCat(e.StatusCode)}},
		    "AzureStorageFileSystem open file '%s' failed with code '%s', Reason Phrase: '%s', Message: '%s'",
		    handle.path, e.ErrorCode, e.ReasonPhrase, e.Message);
	} catch (const IOException &e) {
		throw;
	} catch (const std::exception &e) {
		throw IOException("AzureStorageFileSystem could not open file: '%s', unknown error occurred, this could mean "
		                  "the credentials used were wrong. Original error message: '%s' ",
		                  handle.path, e.what());
	}
	return true;
}

std::unique_ptr<FileHandle> AzureStorageFileSystem::OpenFileExtended(const OpenFileInfo &info, FileOpenFlags flags,
                                                                optional_ptr<FileOpener> opener) {
	auto handle = CreateHandle(info, flags, opener);
	if (handle && opener) {
		handle->TryAddLogger(*opener);
		DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));
	}
	return std::move(handle);
}

std::unique_ptr<FileHandle> AzureStorageFileSystem::OpenFile(const std::string &path, FileOpenFlags flags,
                                                        optional_ptr<FileOpener> opener) {
	return OpenFileExtended(OpenFileInfo(path), flags, opener);
}

int64_t AzureStorageFileSystem::GetFileSize(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.length;
}

timestamp_t AzureStorageFileSystem::GetLastModifiedTime(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.last_modified;
}

std::string AzureStorageFileSystem::GetVersionTag(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.etag;
}

void AzureStorageFileSystem::Seek(FileHandle &handle, idx_t location) {
	auto &sfh = handle.Cast<AzureFileHandle>();
	sfh.file_offset = location;
}

idx_t AzureStorageFileSystem::SeekPosition(FileHandle &handle) {
	auto &afh = handle.Cast<AzureFileHandle>();
	return afh.file_offset;
}

void AzureStorageFileSystem::AbortFileWrite(FileHandle &handle) {
	handle.Cast<AzureFileHandle>().Abort();
}

// TODO: this code is identical to HTTPFS, look into unifying it
void AzureStorageFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	auto &hfh = handle.Cast<AzureFileHandle>();

	idx_t to_read = nr_bytes;
	idx_t buffer_offset = 0;

	// Don't buffer when DirectIO is set.
	if (hfh.flags.DirectIO() || hfh.flags.RequireParallelAccess()) {
		if (to_read == 0) {
			DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
			return;
		}
		const FileReadTarget target {data_ptr_cast(buffer), to_read};
		ReadRange(hfh, location, std::span(&target, 1), nullptr);
		DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
		return;
	}

	if (location >= hfh.buffer_start && location < hfh.buffer_end) {
		hfh.file_offset = location;
		hfh.buffer_idx = location - hfh.buffer_start;
		hfh.buffer_available = (hfh.buffer_end - hfh.buffer_start) - hfh.buffer_idx;
	} else {
		// reset buffer
		hfh.buffer_available = 0;
		hfh.buffer_idx = 0;
		hfh.file_offset = location;
	}
	while (to_read > 0) {
		auto buffer_read_len = MinValue<idx_t>(hfh.buffer_available, to_read);
		if (buffer_read_len > 0) {
			D_ASSERT(hfh.buffer_start + hfh.buffer_idx + buffer_read_len <= hfh.buffer_end);
			memcpy((char *)buffer + buffer_offset, hfh.read_buffer.get() + hfh.buffer_idx, buffer_read_len);

			buffer_offset += buffer_read_len;
			to_read -= buffer_read_len;

			hfh.buffer_idx += buffer_read_len;
			hfh.buffer_available -= buffer_read_len;
			hfh.file_offset += buffer_read_len;
		}

		if (to_read > 0 && hfh.buffer_available == 0) {
			auto new_buffer_available = MinValue<idx_t>(hfh.options.read_buffer_size, hfh.length - hfh.file_offset);

			// Bypass buffer if we read more than buffer size
			if (to_read > new_buffer_available) {
				const FileReadTarget target {data_ptr_cast(buffer) + buffer_offset, to_read};
				ReadRange(hfh, location + buffer_offset, std::span(&target, 1), nullptr);
				hfh.buffer_available = 0;
				hfh.buffer_idx = 0;
				hfh.file_offset += to_read;
				break;
			} else {
				const FileReadTarget target {data_ptr_cast(hfh.read_buffer.get()), new_buffer_available};
				ReadRange(hfh, hfh.file_offset, std::span(&target, 1), nullptr);
				hfh.buffer_available = new_buffer_available;
				hfh.buffer_idx = 0;
				hfh.buffer_start = hfh.file_offset;
				hfh.buffer_end = hfh.buffer_start + new_buffer_available;
			}
		}
	}
	DUCKDB_LOG_FILE_SYSTEM_READ(handle, nr_bytes, location);
}

void AzureStorageFileSystem::ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets,
                                           idx_t location) {
	const auto size = FileReadTarget::TotalSize(targets);
	if (size != 0) {
		ReadRange(handle.Cast<AzureFileHandle>(), location, targets, nullptr);
	}
	DUCKDB_LOG_FILE_SYSTEM_READ(handle, size, location);
}

void AzureStorageFileSystem::ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
                                          FileReadProgress &progress) {
	const auto size = FileReadTarget::TotalSize(targets);
	if (size != 0) {
		ReadRange(handle.Cast<AzureFileHandle>(), location, targets, &progress);
	}
	DUCKDB_LOG_FILE_SYSTEM_READ(handle, size, location);
}

int64_t AzureStorageFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &hfh = handle.Cast<AzureFileHandle>();
	idx_t max_read = hfh.length - hfh.file_offset;
	nr_bytes = MinValue<idx_t>(max_read, nr_bytes);
	const auto location = hfh.file_offset;
	Read(handle, buffer, nr_bytes, location);
	// LOG handled in Read()
	hfh.file_offset = location + nr_bytes;
	return nr_bytes;
}

static std::string GetContextKeyPath(optional_ptr<FileOpener> opener, const std::string &path, const AzureParsedUrl &parsed) {
	// context key == proto://{storage_account}{.}{endpoint}
	// when storage account / endpoint unavailable, try to fetch via secret manager
	std::string account;
	std::string endpoint;

	if (parsed.is_fully_qualified) {
		account = parsed.storage_account_name;
		endpoint = parsed.endpoint;
	} else {
		// no storage account? map it from the secret if possible
		auto secret_match = LookupSecret(opener, path);
		if (secret_match.HasMatch()) {
			const auto &secret = dynamic_cast<const KeyValueSecret &>(secret_match.GetSecret());

			const auto account_from_secret = secret.TryGetValue("account_name", false);
			if (!account_from_secret.IsNull()) {
				account = account_from_secret.ToString();
			}
			const auto endpoint_from_secret = secret.TryGetValue("endpoint", false);
			if (!endpoint_from_secret.IsNull()) {
				endpoint = endpoint_from_secret.ToString();
			}
		}
	}

	// build key from account and/or endpoint, ow return ""
	const auto has_account = !account.empty();
	const auto has_endpoint = !endpoint.empty();
	if (!has_account && !has_endpoint) {
		return "";
	}
	if (has_account && has_endpoint) {
		return absl::StrCat(account, ".", endpoint);
	}
	return has_account ? account : endpoint;
}

std::shared_ptr<AzureContextState> AzureStorageFileSystem::GetOrCreateStorageContext(optional_ptr<FileOpener> opener,
                                                                                const std::string &path,
                                                                                const AzureParsedUrl &parsed_url) {
	Value value;
	bool azure_context_caching = true;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_context_caching", value)) {
		azure_context_caching = value.GetValue<bool>();
	}
	auto client_context = FileOpener::TryGetClientContext(opener);

	std::shared_ptr<AzureContextState> result;
	if (azure_context_caching && client_context) {
		std::string key_path = GetContextKeyPath(opener, path, parsed_url);
		auto &registered_state = client_context->registered_state;

		// Ok, now use account in key, or otherwise skip the cache
		if (!key_path.empty()) {
			auto context_key = absl::StrCat(GetContextPrefix(), key_path);
			result = registered_state->Get<AzureContextState>(context_key);
			if (!result || !result->IsValid()) {
				result = CreateStorageContext(opener, path, parsed_url);
				registered_state->Insert(context_key, result);
				return result;
			}
		}
	}

	return CreateStorageContext(opener, path, parsed_url);
}

AzureOptions AzureStorageFileSystem::ParseAzureOptions(optional_ptr<FileOpener> opener) {
	AzureOptions options;

	Value buffer_size_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_read_buffer_size", buffer_size_val)) {
		options.read_buffer_size = buffer_size_val.GetValue<idx_t>();
	}

	Value write_block_size_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_write_block_size", write_block_size_val)) {
		auto size = write_block_size_val.GetValue<idx_t>();
		if (size > AzureOptions::WRITE_BLOCK_SIZE_MAX) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("azure_write_block_size must be at most 4000 MiB"));
		}
		options.write_block_size = (size > 0) ? size : AzureOptions::WRITE_BLOCK_SIZE_DEFAULT;
	}

	Value write_staged_blocks_per_commit_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_write_staged_blocks_per_commit",
	                                     write_staged_blocks_per_commit_val)) {
		options.write_staged_blocks_per_commit = write_staged_blocks_per_commit_val.GetValue<idx_t>();
	}

	Value write_blocks_in_flight_val;
	if (FileOpener::TryGetCurrentSetting(opener, "azure_write_blocks_in_flight", write_blocks_in_flight_val)) {
		options.write_blocks_in_flight = write_blocks_in_flight_val.GetValue<idx_t>();
	}

	return options;
}

timestamp_t AzureStorageFileSystem::ToTimestamp(const Azure::DateTime &dt) {
	auto time_point = static_cast<std::chrono::system_clock::time_point>(dt);
	auto micros = std::chrono::duration_cast<std::chrono::microseconds>(time_point.time_since_epoch()).count();
	return timestamp_t(micros);
}

std::string AzureStorageFileSystem::StripETagQuotes(std::string etag) {
	if (etag.size() >= 2 && etag.front() == '"' && etag.back() == '"') {
		return etag.substr(1, etag.size() - 2);
	}
	return etag;
}

} // namespace duckdb
