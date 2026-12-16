#include "iresearch/azure/azure_dfs_filesystem.hpp"

#include "iresearch/azure/azure_duckdb_transport.hpp"
#include "iresearch/azure/azure_storage_account_client.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/helper.hpp"
#include <memory>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/database_file_opener.hpp"

#include <algorithm>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/common/storage_exception.hpp>
#include <azure/storage/files/datalake.hpp>
#include <azure/storage/files/datalake/datalake_directory_client.hpp>
#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>
#include <azure/storage/files/datalake/datalake_options.hpp>
#include <azure/storage/files/datalake/datalake_responses.hpp>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <cstddef>
#include <filesystem>

namespace duckdb {
const std::string AzureDfsStorageFileSystem::SCHEME = "abfss";
const std::string AzureDfsStorageFileSystem::PATH_PREFIX = "abfss://";
const std::string AzureDfsStorageFileSystem::UNSECURE_SCHEME = "abfs";
const std::string AzureDfsStorageFileSystem::UNSECURE_PATH_PREFIX = "abfs://";

inline static bool IsDfsScheme(const std::string &fpath) {
	return fpath.rfind(AzureDfsStorageFileSystem::PATH_PREFIX, 0) == 0 ||
	       fpath.rfind(AzureDfsStorageFileSystem::UNSECURE_PATH_PREFIX, 0) == 0;
}

static void Walk(const Azure::Storage::Files::DataLake::DataLakeFileSystemClient &fs, const std::string &path,
                 const std::string &path_pattern, std::size_t end_match, std::vector<OpenFileInfo> *out_result) {
	auto directory_client = fs.GetDirectoryClient(path);

	bool recursive = false;
	const auto double_star = path_pattern.rfind("**", end_match);
	if (double_star != std::string::npos) {
		if (path_pattern.length() > end_match) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("abfss do not manage recursive lookup patterns, ", path_pattern,
			                        " is therefor illegal, only pattern ending by ** are allowed."));
		}
		// pattern end with a **, perform recursive listing from this point
		recursive = true;
	}

	Azure::Storage::Files::DataLake::ListPathsOptions options;
	while (true) {
		auto res = directory_client.ListPaths(recursive, options);

		for (const auto &elt : res.Paths) {
			if (elt.IsDirectory) {
				if (!recursive) { // Only perform recursive call if we are not already processing recursive result
					if (Glob(elt.Name.data(), elt.Name.length(), path_pattern.data(), end_match)) {
						if (end_match >= path_pattern.length()) {
							// Skip, no way there will be matches anymore
							continue;
						}
						Walk(fs, elt.Name, path_pattern,
						     std::min(path_pattern.length(), path_pattern.find('/', end_match + 1)), out_result);
					}
				}
			} else {
				// File
				if (Glob(elt.Name.data(), elt.Name.length(), path_pattern.data(), path_pattern.length())) {
					OpenFileInfo info(elt.Name);
					info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
					auto &options = info.extended_info->options;
					options.emplace("file_size", Value::BIGINT(elt.FileSize));
					options.emplace("last_modified",
					                Value::TIMESTAMP(AzureStorageFileSystem::ToTimestamp(elt.LastModified)));
					auto etag = AzureStorageFileSystem::StripETagQuotes(elt.ETag);
					if (!etag.empty()) {
						options.emplace("etag", Value(std::move(etag)));
					}
					out_result->push_back(std::move(info));
				}
			}
		}

		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}
}

//////// AzureDfsContextState ////////
AzureDfsContextState::AzureDfsContextState(Azure::Storage::Files::DataLake::DataLakeServiceClient client,
                                           const AzureOptions &options)
    : AzureContextState(options), service_client(std::move(client)) {
}

Azure::Storage::Files::DataLake::DataLakeFileSystemClient
AzureDfsContextState::GetDfsFileSystemClient(const std::string &file_system_name) const {
	return service_client.GetFileSystemClient(file_system_name);
}

//////// AzureDfsContextState ////////
AzureDfsStorageFileHandle::AzureDfsStorageFileHandle(AzureDfsStorageFileSystem &fs, const OpenFileInfo &info,
                                                     FileOpenFlags flags, const AzureOptions &options,
                                                     Azure::Storage::Files::DataLake::DataLakeFileClient client,
                                                     DatabaseInstance &db_p)
    : AzureFileHandle(fs, info, flags, FileType::FILE_TYPE_INVALID, options), db(db_p), file_client(std::move(client)) {
}

Azure::Storage::Files::DataLake::DataLakeFileClient AzureDfsStorageFileHandle::CurrentFileClient() {
	return file_system.Cast<AzureDfsStorageFileSystem>().ConnectFile(db, path);
}

void AzureDfsStorageFileHandle::StageWriteBuffer() {
	if (write_buffer_offset == 0) {
		return;
	}
	const HTTPBodyPiece body {write_buffer.get(), write_buffer_offset};
	Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
		AzureWriteBodyStream body_stream({&body, 1});
		client.Append(body_stream, staged_offset, Azure::Storage::Files::DataLake::AppendFileOptions(),
		              Azure::Core::Context().WithValue(AzureWriteBodyKey(), &body_stream));
	});
	staged_offset += write_buffer_offset;
	staged_block_count++;
	write_buffer_offset = 0;
}

void AzureDfsStorageFileHandle::Sync(bool close) {
	if (!(flags.OpenForWriting() || flags.OpenForAppending())) {
		return;
	}
	if (aborted) {
		throw IOException("Cannot sync '%s': its write was aborted", path);
	}
	try {
		StageWriteBuffer();
		if (staged_block_count == 0 && !close) {
			return;
		}
		Azure::Storage::Files::DataLake::FlushFileOptions flush_opts;
		flush_opts.Close = close;
		auto res = Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
			return client.Flush(staged_offset, flush_opts);
		});
		last_modified = AzureStorageFileSystem::ToTimestamp(res.Value.LastModified);
		etag = AzureStorageFileSystem::StripETagQuotes(res.Value.ETag.ToString());
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s", GetPath(),
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

void AzureDfsStorageFileHandle::Close() {
	if (aborted) {
		return;
	}
	Sync(true);
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
}

void AzureDfsStorageFileHandle::Abort() {
	AzureFileHandle::Abort();
	write_buffer.reset();
	write_buffer_offset = 0;
}

//////// AzureDfsStorageFileSystem ////////
static Azure::Storage::Files::DataLake::DataLakeFileClient FileClientOf(AzureContextState &context,
                                                                        const AzureParsedUrl &url) {
	// A trailing '/' is only a directory hint, not part of the resource name. Some DFS endpoints (e.g. OneLake)
	// reject a GetProperties on a trailing-slash path with 403 AuthenticationFailed, so strip it for the client.
	auto file_path = url.path;
	if (file_path.size() > 1 && file_path.back() == '/') {
		file_path.pop_back();
	}
	return context.As<AzureDfsContextState>().GetDfsFileSystemClient(url.container).GetFileClient(file_path);
}

std::unique_ptr<AzureFileHandle> AzureDfsStorageFileSystem::CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
                                                                    optional_ptr<FileOpener> opener) {
	if (!opener) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unsupported(INTERNAL): cannot create an Azure file Handle without FileOpener"));
	}
	if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unsupported(INTERNAL): cannot open an Azure file in compressed mode"));
	}
	if (flags.OpenForAppending()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported: cannot open an Azure file in append mode"));
	}
	if (flags.OpenForReading() && (flags.OpenForWriting() || flags.OpenForAppending())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported: cannot open an Azure file in read+write mode"));
	}

	auto parsed_url = ParseUrl(info.path);
	auto storage_context = GetOrCreateStorageContext(opener, info.path, parsed_url);
	auto handle = std::make_unique<AzureDfsStorageFileHandle>(*this, info, flags, storage_context->options,
	                                                   FileClientOf(*storage_context, parsed_url),
	                                                   *FileOpener::TryGetDatabase(opener));
	if (!handle->PostConstruct()) {
		return nullptr;
	}
	return std::move(handle);
}

Azure::Storage::Files::DataLake::DataLakeFileClient AzureDfsStorageFileSystem::ConnectFile(DatabaseInstance &db,
                                                                                           const std::string &path) {
	DatabaseFileOpener opener(db);
	const auto parsed_url = ParseUrl(path);
	return FileClientOf(*GetOrCreateStorageContext(&opener, path, parsed_url), parsed_url);
}

bool AzureDfsStorageFileSystem::CanHandleFile(const std::string &fpath) {
	return IsDfsScheme(fpath);
}

FileExistence AzureDfsStorageFileSystem::TryDirectoryExists(const std::string &dirname, optional_ptr<FileOpener> opener,
                                                            optional_ptr<ErrorData> error) {
	try {
		if (ParseUrl(dirname).path.empty()) {
			return FileExistence::EXISTS;
		}
		auto handle = OpenFile(dirname, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, opener);
		const bool is_dir = handle && handle->Cast<AzureDfsStorageFileHandle>().GetType() == FileType::FILE_TYPE_DIR;
		return is_dir ? FileExistence::EXISTS : FileExistence::MISSING;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void AzureDfsStorageFileSystem::CreateDirectory(const std::string &dirname, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(dirname, {CreateDirectoryMode::SINGLE}, opener);
}

bool AzureDfsStorageFileSystem::CreateDirectoryExtended(const std::string &dirname, const CreateDirectoryOptions &options,
                                                        optional_ptr<FileOpener> opener) {
	if (!opener) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unsupported(INTERNAL): cannot create an Azure directory without FileOpener"));
	}
	auto dir_url = ParseUrl(dirname);
	if (dir_url.path.empty()) {
		return false;
	}
	auto storage_context = GetOrCreateStorageContext(opener, dirname, dir_url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(dir_url.container);
	try {
		return file_system_client.GetDirectoryClient(dir_url.path).CreateIfNotExists().Value.Created;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException({{"status_code", absl::StrCat(e.StatusCode)}},
		                  "AzureDfsStorageFileSystem creating directory '%s' failed with %s Reason Phrase: %s", dirname,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

FileExistence AzureDfsStorageFileSystem::TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
                                                       optional_ptr<ErrorData> error) {
	try {
		auto handle = OpenFile(filename, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, opener);
		const bool is_file =
		    handle && handle->Cast<AzureDfsStorageFileHandle>().GetType() == FileType::FILE_TYPE_REGULAR;
		return is_file ? FileExistence::EXISTS : FileExistence::MISSING;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void AzureDfsStorageFileSystem::RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(opener, filename, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto file_client = file_system_client.GetFileClient(url.path);
	try {
		file_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem Delete of %s failed with %s Reason Phrase: %s", filename,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

bool AzureDfsStorageFileSystem::TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(opener, filename, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto file_client = file_system_client.GetFileClient(url.path);
	return file_client.DeleteIfExists().Value.Deleted;
}

void AzureDfsStorageFileSystem::RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	auto url = ParseUrl(directory);
	auto storage_context = GetOrCreateStorageContext(opener, directory, url);
	auto file_system_client = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	try {
		file_system_client.GetDirectoryClient(url.path).DeleteRecursiveIfExists();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem removal of directory %s failed with %s Reason Phrase: %s",
		                  directory, e.ErrorCode, e.ReasonPhrase);
	}
}

std::vector<OpenFileInfo> AzureDfsStorageFileSystem::Glob(const std::string &path, FileOpener *opener) {
	if (opener == nullptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot do Azure storage Glob without FileOpener"));
	}

	auto azure_url = ParseUrl(path);

	// If path does not contains any wildcard, we assume that an absolute path therefor nothing to do
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == std::string::npos) {
		std::vector<OpenFileInfo> rv;
		if (FileExists(path, opener)) {
			rv.emplace_back(path);
		}
		return rv;
	}

	// The path contains wildcard try to list file with the minimum calls
	auto dfs_storage_service = ConnectToDfsStorageAccount(opener, path, azure_url);
	auto dfs_filesystem_client = dfs_storage_service.GetFileSystemClient(azure_url.container);

	auto index_root_dir = azure_url.path.rfind('/', first_wildcard_pos);
	if (index_root_dir == std::string::npos) {
		index_root_dir = 0;
	}
	auto shared_path = azure_url.path.substr(0, index_root_dir);

	std::vector<OpenFileInfo> result;
	Walk(dfs_filesystem_client, shared_path,
	     // pattern to match
	     azure_url.path, std::min(azure_url.path.length(), azure_url.path.find('/', index_root_dir + 1)),
	     // output result
	     &result);

	if (!result.empty()) {
		const auto path_result_prefix =
		    azure_url.is_fully_qualified ? absl::StrCat(azure_url.prefix, azure_url.storage_account_name, ".",
		                                                azure_url.endpoint, "/", azure_url.container, "/")
		                                 : absl::StrCat(azure_url.prefix, azure_url.container, "/");
		for (auto &elt : result) {
			elt.path = absl::StrCat(path_result_prefix, elt.path);
		}
	}

	return result;
}

bool AzureDfsStorageFileSystem::ListFilesExtended(const std::string &path_in,
                                                  const std::function<void(OpenFileInfo &info)> &callback,
                                                  optional_ptr<FileOpener> opener, const ListFilesOptions &listing) {
	if (path_in.find('*') != std::string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ListFiles does not support globs"));
	}
	// Normalize: to end with '/' so it's a clear dir prefix
	auto url = ParseUrl(path_in);
	auto storage_context = GetOrCreateStorageContext(opener, path_in, url);
	auto fs = storage_context->As<AzureDfsContextState>().GetDfsFileSystemClient(url.container);
	auto dir_client = fs.GetDirectoryClient(url.path);

	auto child_strip_len = url.path.size() + (absl::EndsWith(url.path, "/") ? 0 : 1);
	bool rv = false;
	for (auto page = dir_client.ListPaths(listing.recursive); page.HasPage(); page.MoveToNextPage()) {
		for (auto &child : page.Paths) {
			if (listing.recursive && child.IsDirectory) {
				continue;
			}
			rv = true;
			// Strangely, the DataLake API returns whole path, where the Blob API (correctly?)
			// only returns the child name without prefix.
			OpenFileInfo info(child.Name.substr(child_strip_len));
			info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
			auto &options = info.extended_info->options;
			Value file_type(child.IsDirectory ? "directory" : "file");
			options.emplace("type", std::move(file_type));
			options.emplace("file_size", Value::BIGINT(UnsafeNumericCast<int64_t>(child.FileSize)));
			options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(child.LastModified)));
			if (!child.IsDirectory) {
				auto etag = StripETagQuotes(child.ETag);
				if (!etag.empty()) {
					options.emplace("etag", Value(std::move(etag)));
				}
			}

			// NOTE: there's a LOT of metadata available, and tags, etc. -- see
			// https://github.com/Azure/azure-sdk-for-cpp/blob/main/sdk/storage/azure-storage-blobs/inc/azure/storage/blobs/rest_client.hpp#L1134
			// (struct BlobItemDetails) and
			// https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
			callback(info);
		}
	}
	return rv;
}

void AzureDfsStorageFileSystem::LoadRemoteFileInfo(AzureFileHandle &handle) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();

	if (afh.IsRemoteLoaded()) {
		return;
	}

	// handling a couple situations here:
	// - does exist, but want exclusive create
	// - does exist, just get the data
	// - does exist, truncate (same API as create)
	// - doesn't exist, must be created (file; dir create doesn't happen here)
	// - doesn't exist, don't create

	auto set_props = [&](bool is_dir, idx_t length, timestamp_t last_mod, const std::string &etag) {
		afh.is_remote_loaded = true; // always set loaded
		afh.file_type = is_dir ? FileType::FILE_TYPE_DIR : FileType::FILE_TYPE_REGULAR;
		afh.length = is_dir ? 0 : length;
		afh.last_modified = last_mod;
		afh.etag = StripETagQuotes(etag);
		afh.file_offset = 0; // always reset offset state
	};

	auto create_file = [&]() {
		Azure::Storage::Files::DataLake::CreateFileOptions options;
		if (afh.flags.ExclusiveCreate()) {
			options.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		}
		auto res_create = afh.FileClient()->Create(options);
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (afh.flags.ExclusiveCreate()) {
		return create_file();
	}
	try {
		auto res_props = afh.FileClient()->GetProperties();
		if (afh.flags.OpenForWriting() && afh.flags.OverwriteExistingFile()) {
			return truncate_file();
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = absl::EndsWith(afh.GetPath(), "/") || res_props.Value.IsDirectory;
		return set_props(is_dir, res_props.Value.FileSize, ToTimestamp(res_props.Value.LastModified),
		                 res_props.Value.ETag.ToString());
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && afh.flags.OpenForWriting() &&
		    (afh.flags.OverwriteExistingFile() || afh.flags.CreateFileIfNotExists())) {
			return create_file();
		}
		throw;
	}
}

void AzureDfsStorageFileSystem::ReadRange(AzureFileHandle &handle, idx_t file_offset,
                                          std::span<const FileReadTarget> targets,
                                          optional_ptr<FileReadProgress> progress) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	FileReadTargetWriter sink(targets, progress);
	const auto buffer_out_len = sink.Capacity();
	if (buffer_out_len == 0) {
		return;
	}

	try {
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = (int64_t)buffer_out_len;
		Azure::Storage::Files::DataLake::DownloadFileOptions options;
		options.Range = range;
		afh.Send([&](const Azure::Storage::Files::DataLake::DataLakeFileClient &client) {
			client.Download(options, Azure::Core::Context().WithValue(AzureReadTargetsKey(), &sink));
		});
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' failed with %s Reason Phrase: "
		                  "%s",
		                  afh.path, e.ErrorCode, e.ReasonPhrase);
	} catch (const Azure::Core::RequestFailedException &e) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' failed: %s", afh.path, e.what());
	}
	if (sink.Written() < buffer_out_len) {
		throw IOException("AzureDfsStorageFileSystem Read to '%s' returned %llu of %llu requested "
		                  "bytes",
		                  afh.path, (uint64_t)sink.Written(), (uint64_t)buffer_out_len);
	}
}

std::shared_ptr<AzureContextState> AzureDfsStorageFileSystem::CreateStorageContext(optional_ptr<FileOpener> opener,
                                                                              const std::string &path,
                                                                              const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(opener);

	return std::make_shared<AzureDfsContextState>(ConnectToDfsStorageAccount(opener, path, parsed_url), azure_options);
}

int64_t AzureDfsStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	Write(handle, buffer, nr_bytes, afh.file_offset);
	return nr_bytes;
}

// Write pipeline: data accumulates in write_buffer; full blocks are Append'd to Azure (staged, not yet visible);
// on Sync/Close, staged blocks are committed via Flush.
void AzureDfsStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	D_ASSERT(nr_bytes >= 0);
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	D_ASSERT(afh.file_offset + nr_bytes >= afh.file_offset); // no overflow

	if (!(afh.flags.OpenForWriting() || afh.flags.OpenForAppending())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Write called on file opened in read mode"));
	}
	if (afh.aborted) {
		throw IOException("Cannot write to '%s': its write was aborted", afh.path);
	}

	if (location != afh.file_offset || location != afh.length) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Write supported only sequentially or at location=0"));
	}

	const idx_t block_sz = afh.options.write_block_size;
	auto *src = static_cast<const uint8_t *>(buffer);
	idx_t remaining = static_cast<idx_t>(nr_bytes);

	while (remaining > 0) {
		if (!afh.write_buffer) {
			afh.write_buffer = std::unique_ptr<data_t[]>(new data_t[block_sz]);
		}
		idx_t space = block_sz - afh.write_buffer_offset;
		idx_t to_copy = MinValue<idx_t>(space, remaining);
		memcpy(afh.write_buffer.get() + afh.write_buffer_offset, src, to_copy);
		afh.write_buffer_offset += to_copy;
		src += to_copy;
		remaining -= to_copy;

		if (afh.write_buffer_offset == block_sz) {
			afh.StageWriteBuffer();
			if (afh.options.write_staged_blocks_per_commit > 0 &&
			    afh.staged_block_count >= afh.options.write_staged_blocks_per_commit) {
				afh.Sync();
			}
		}
	}

	afh.file_offset += nr_bytes;
	afh.length += nr_bytes;
	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, nr_bytes, afh.file_offset - nr_bytes);
}

void AzureDfsStorageFileSystem::FileSync(FileHandle &handle) {
	auto &afh = handle.Cast<AzureDfsStorageFileHandle>();
	afh.Sync();
}

} // namespace duckdb
