#include "iresearch/azure/azure_blob_filesystem.hpp"

#include "iresearch/azure/azure_duckdb_transport.hpp"
#include "iresearch/azure/azure_http_state.hpp"
#include "iresearch/azure/azure_storage_account_client.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/helper.hpp"
#include <memory>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_file_opener.hpp"
#include "iresearch/azure/azure_blob_filesystem.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <azure/core/base64.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs.hpp>
#include <azure/storage/blobs/blob_batch.hpp>
#include <azure/storage/blobs/blob_options.hpp>

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <cstdlib>

namespace duckdb {

// Encode uint32 as big-endian 4 bytes → base64 (always 8 chars, same length for all IDs)
static std::string MakeBlockId(uint32_t i) {
	uint8_t bytes[4] = {uint8_t(i >> 24), uint8_t(i >> 16), uint8_t(i >> 8), uint8_t(i)};
	return Azure::Core::Convert::Base64Encode({bytes, bytes + 4});
}

const std::string AzureBlobStorageFileSystem::SCHEME = "azure";
const std::string AzureBlobStorageFileSystem::SHORT_SCHEME = "az";

const std::string AzureBlobStorageFileSystem::PATH_PREFIX = "azure://";
const std::string AzureBlobStorageFileSystem::SHORT_PATH_PREFIX = "az://";

// taken from s3fs.cpp TODO: deduplicate!
static bool Match(std::vector<std::string_view>::const_iterator key, std::vector<std::string_view>::const_iterator key_end,
                  std::vector<std::string_view>::const_iterator pattern,
                  std::vector<std::string_view>::const_iterator pattern_end) {
	while (key != key_end && pattern != pattern_end) {
		if (*pattern == "**") {
			if (std::next(pattern) == pattern_end) {
				return true;
			}
			while (key != key_end) {
				if (Match(key, key_end, std::next(pattern), pattern_end)) {
					return true;
				}
				key++;
			}
			return false;
		}
		if (!Glob(key->data(), key->length(), pattern->data(), pattern->length())) {
			return false;
		}
		key++;
		pattern++;
	}
	return key == key_end && pattern == pattern_end;
}

static void ForEachBlob(const Azure::Storage::Blobs::BlobContainerClient &container, const std::string &path,
                        const std::string &prefix,
                        const std::function<void(Azure::Storage::Blobs::Models::BlobItem &blob)> &callback) {
	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = prefix;
	try {
		for (auto page = container.ListBlobs(options); page.HasPage(); page.MoveToNextPage()) {
			for (auto &blob : page.Blobs) {
				callback(blob);
			}
		}
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem listing of '%s' failed with %s Reason Phrase: %s", path,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

static bool ListBlob(const Azure::Storage::Blobs::Models::BlobItem &blob, idx_t prefix_size,
                     const std::function<void(OpenFileInfo &info)> &callback) {
	OpenFileInfo info(blob.Name.substr(prefix_size));
	if (info.path.empty() || info.path.back() == '/') {
		return false;
	}
	info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
	auto &options = info.extended_info->options;
	options.emplace("type", Value("file"));
	options.emplace("file_size", Value::BIGINT(blob.BlobSize));
	options.emplace("last_modified", Value::TIMESTAMP(AzureStorageFileSystem::ToTimestamp(blob.Details.LastModified)));
	auto etag = AzureStorageFileSystem::StripETagQuotes(blob.Details.ETag.ToString());
	if (!etag.empty()) {
		options.emplace("etag", Value(std::move(etag)));
	}
	callback(info);
	return true;
}

static void DeleteBlobs(const Azure::Storage::Blobs::BlobContainerClient &container, const std::vector<std::string> &names) {
	static constexpr idx_t MAX_BATCH_SIZE = 256;
	for (idx_t begin = 0; begin < names.size(); begin += MAX_BATCH_SIZE) {
		const auto end = MinValue<idx_t>(begin + MAX_BATCH_SIZE, names.size());
		auto batch = container.CreateBatch();
		std::vector<Azure::Storage::DeferredResponse<Azure::Storage::Blobs::Models::DeleteBlobResult>> deletes;
		deletes.reserve(end - begin);
		for (idx_t i = begin; i < end; i++) {
			deletes.push_back(batch.DeleteBlob(names[i]));
		}
		try {
			container.SubmitBatch(batch);
			for (auto &deleted : deletes) {
				try {
					deleted.GetResponse();
				} catch (const Azure::Storage::StorageException &e) {
					if (e.StatusCode != Azure::Core::Http::HttpStatusCode::NotFound) {
						throw;
					}
				}
			}
		} catch (const Azure::Storage::StorageException &e) {
			throw IOException("AzureBlobStorageFileSystem delete of %llu blobs in '%s' failed with %s Reason "
			                  "Phrase: %s",
			                  end - begin, container.GetUrl(), e.ErrorCode, e.ReasonPhrase);
		}
	}
}

static std::string DirectoryPrefix(const std::string &directory) {
	return !directory.empty() && directory.back() == '/' ? directory : absl::StrCat(directory, "/");
}

static constexpr const char *CREATE_ID_METADATA = "duckdb_create_id";

static bool TryCreateEmptyBlob(const Azure::Storage::Blobs::BlockBlobClient &blob) {
	const auto create_id = UUID::ToString(UUID::GenerateRandomUUID());
	Azure::Storage::Blobs::CommitBlockListOptions options;
	options.AccessConditions.IfNoneMatch = Azure::ETag::Any();
	options.Metadata.emplace(CREATE_ID_METADATA, create_id);
	try {
		blob.CommitBlockList({}, options);
		return true;
	} catch (const Azure::Storage::StorageException &e) {
		if (e.ErrorCode != "BlobAlreadyExists" && e.ErrorCode != "ConditionNotMet") {
			throw;
		}
	}
	try {
		auto properties = blob.GetProperties();
		auto entry = properties.Value.Metadata.find(CREATE_ID_METADATA);
		return entry != properties.Value.Metadata.end() && entry->second == create_id;
	} catch (const Azure::Storage::StorageException &e) {
		if (e.StatusCode != Azure::Core::Http::HttpStatusCode::NotFound) {
			throw;
		}
		return false;
	}
}

//////// AzureBlobContextState ////////
AzureBlobContextState::AzureBlobContextState(Azure::Storage::Blobs::BlobServiceClient client,
                                             const AzureOptions &options)
    : AzureContextState(options), service_client(std::move(client)) {
}

Azure::Storage::Blobs::BlobContainerClient
AzureBlobContextState::GetBlobContainerClient(const std::string &blobContainerName) const {
	return service_client.GetBlobContainerClient(blobContainerName);
}

//////// AzureWriteBlock ////////
namespace {

class CopiedBytes final : public FileWriteHold {
public:
	explicit CopiedBytes(AllocatedData data_p) : data(std::move(data_p)) {
	}

	AllocatedData data;
};

} // namespace

void AzureWriteBlock::Hold(const_data_ptr_t data, idx_t count, std::unique_ptr<FileWriteHold> hold) {
	pieces.push_back({data, count});
	holds.push_back(std::move(hold));
	size += count;
	room = 0;
}

idx_t AzureWriteBlock::Copy(Allocator &allocator, idx_t block_size, const_data_ptr_t data, idx_t count) {
	if (room == 0) {
		D_ASSERT(size < block_size);
		room = block_size - size;
		auto buffer = std::make_unique<CopiedBytes>(allocator.Allocate(room));
		tail = buffer->data.get();
		pieces.push_back({tail, 0});
		holds.push_back(std::move(buffer));
	}
	const auto copied = MinValue(count, room);
	memcpy(tail, data, copied);
	tail += copied;
	room -= copied;
	pieces.back().size += copied;
	size += copied;
	return copied;
}

//////// AzureBlobStorageFileHandle ////////
AzureBlobStorageFileHandle::AzureBlobStorageFileHandle(AzureBlobStorageFileSystem &fs, const OpenFileInfo &info,
                                                       FileOpenFlags flags, const AzureOptions &opts,
                                                       Azure::Storage::Blobs::BlockBlobClient blob_client_p,
                                                       DatabaseInstance &db_p)
    : AzureFileHandle(fs, info, flags, FileType::FILE_TYPE_INVALID, opts), db(db_p),
      blob_client(std::move(blob_client_p)) {
}

Azure::Storage::Blobs::BlockBlobClient AzureBlobStorageFileHandle::CurrentBlobClient() {
	return file_system.Cast<AzureBlobStorageFileSystem>().ConnectBlob(db, path);
}

AzureBlobStorageFileHandle::~AzureBlobStorageFileHandle() {
	staging.reset();
}

void AzureBlobStorageFileHandle::PutBlock(const std::string &block_id, std::span<const HTTPBodyPiece> body) {
	Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) {
		AzureWriteBodyStream body_stream(body);
		client.StageBlock(block_id, body_stream, Azure::Storage::Blobs::StageBlockOptions(),
		                  staging_context.WithValue(AzureWriteBodyKey(), &body_stream));
	});
}

void AzureBlobStorageFileHandle::StageBlock(const std::string &block_id, std::span<const HTTPBodyPiece> body) {
	try {
		PutBlock(block_id, body);
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem staging a block of '%s' failed with %s Reason Phrase: %s", path,
		                  e.ErrorCode, e.ReasonPhrase);
	} catch (const Exception &) {
		throw;
	} catch (const irs::SqlException &) {
		throw;
	} catch (const std::exception &e) {
		throw IOException("AzureBlobStorageFileSystem staging a block of '%s' failed: %s", path, e.what());
	}
}

void AzureBlobStorageFileHandle::StageWriteBuffer() {
	if (write_block.Size() == 0) {
		return;
	}
	auto block_id = MakeBlockId(static_cast<uint32_t>(committed_block_count) + staged_block_count);
	if (options.write_blocks_in_flight <= 1) {
		PutBlock(block_id, write_block.Pieces());
		staged_block_count++;
		write_block = AzureWriteBlock();
		return;
	}
	if (!staging) {
		staging = std::make_unique<TaskExecutor>(TaskScheduler::GetScheduler(db), TaskSchedulerType::ASYNC);
	}
	if (staging->HasError()) {
		staging->ThrowError();
	}
	staged_block_count++;
	staging->ScheduleTask([this, block_id = std::move(block_id),
	                       block = std::exchange(write_block, {})]() mutable { StageBlock(block_id, block.Pieces()); },
	                      "AzureStageBlockTask", options.write_blocks_in_flight);
}

void AzureBlobStorageFileHandle::StageIfFull() {
	if (write_block.Size() < options.write_block_size) {
		return;
	}
	StageWriteBuffer();
	if (options.write_staged_blocks_per_commit > 0 && staged_block_count >= options.write_staged_blocks_per_commit) {
		Sync();
	}
}

void AzureBlobStorageFileHandle::Sync() {
	if (!(flags.OpenForWriting() || flags.OpenForAppending())) {
		return;
	}
	if (aborted) {
		throw IOException("Cannot sync '%s': its write was aborted", path);
	}
	try {
		StageWriteBuffer();
		if (staging) {
			staging->WorkOnTasks();
		}
		if (staged_block_count == 0) {
			return;
		}
		std::vector<std::string> all_ids;
		const auto total = static_cast<uint32_t>(committed_block_count) + staged_block_count;
		all_ids.reserve(total);
		for (uint32_t i = 0; i < total; i++) {
			all_ids.push_back(MakeBlockId(i));
		}
		auto res =
		    Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) { return client.CommitBlockList(all_ids); });
		last_modified = AzureBlobStorageFileSystem::ToTimestamp(res.Value.LastModified);
		etag = AzureBlobStorageFileSystem::StripETagQuotes(res.Value.ETag.ToString());
		committed_block_count += staged_block_count;
		staged_block_count = 0;
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem FileSync of '%s' failed with %s Reason Phrase: %s", GetPath(),
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

void AzureBlobStorageFileHandle::Close() {
	if (aborted) {
		return;
	}
	Sync();
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
}

void AzureBlobStorageFileHandle::Abort() {
	if (aborted) {
		return;
	}
	AzureFileHandle::Abort();
	staging_context.Cancel();
	if (staging) {
		staging->CancelAndDrain();
	}
	write_block = AzureWriteBlock();
}

//////// AzureBlobStorageFileSystem ////////
std::unique_ptr<AzureFileHandle> AzureBlobStorageFileSystem::CreateHandle(const OpenFileInfo &info, FileOpenFlags flags,
                                                                     optional_ptr<FileOpener> opener) {
	if (!opener) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unsupported(INTERNAL): cannot create an Azure blob Handle without FileOpener"));
	}
	if (flags.Compression() != FileCompressionType::UNCOMPRESSED) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unsupported(INTERNAL): cannot open an Azure blob in compressed mode"));
	}
	if (flags.OpenForReading() && (flags.OpenForWriting() || flags.OpenForAppending())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported: cannot open an Azure blob in read+write mode"));
	}
	if (flags.OpenForAppending()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Unsupported: cannot open an Azure blob in append mode"));
	}

	auto parsed_url = ParseUrl(info.path);
	auto storage_context = GetOrCreateStorageContext(opener, info.path, parsed_url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(parsed_url.container);
	auto blob_client = container.GetBlockBlobClient(parsed_url.path);

	auto handle = std::make_unique<AzureBlobStorageFileHandle>(*this, info, flags, storage_context->options,
	                                                    std::move(blob_client), *FileOpener::TryGetDatabase(opener));
	if (!handle->PostConstruct()) {
		return nullptr;
	}
	return std::move(handle);
}

bool AzureBlobStorageFileSystem::CanHandleFile(const std::string &fpath) {
	return fpath.rfind(PATH_PREFIX, 0) * fpath.rfind(SHORT_PATH_PREFIX, 0) == 0;
}

std::vector<OpenFileInfo> AzureBlobStorageFileSystem::Glob(const std::string &path, FileOpener *opener) {
	if (opener == nullptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot do Azure storage Glob without FileOpener"));
	}

	auto azure_url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(opener, path, azure_url);

	// Azure matches on prefix, not glob pattern, so we take a substring until the first wildcard
	auto first_wildcard_pos = azure_url.path.find_first_of("*[\\");
	if (first_wildcard_pos == std::string::npos) {
		std::vector<OpenFileInfo> rv;
		if (FileExists(path, opener)) {
			rv.emplace_back(path);
		}
		return rv;
	}

	auto container_client = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(azure_url.container);

	const std::vector<std::string_view> pattern_splits = absl::StrSplit(azure_url.path, '/', absl::SkipEmpty());
	std::vector<OpenFileInfo> result;

	Azure::Storage::Blobs::ListBlobsOptions options;
	options.Prefix = azure_url.path.substr(0, first_wildcard_pos);

	const auto path_result_prefix =
	    azure_url.is_fully_qualified ? absl::StrCat(azure_url.prefix, azure_url.storage_account_name, ".",
	                                                azure_url.endpoint, "/", azure_url.container)
	                                 : absl::StrCat(azure_url.prefix, azure_url.container);
	while (true) {
		// Perform query
		Azure::Storage::Blobs::ListBlobsPagedResponse res;
		try {
			res = container_client.ListBlobs(options);
		} catch (Azure::Storage::StorageException &e) {
			throw IOException("AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s", path,
			                  e.ErrorCode, e.ReasonPhrase);
		}

		// Assuming that in the majority of the case it's wildcard
		result.reserve(result.size() + res.Blobs.size());

		// Ensure that the retrieved element match the expected pattern
		for (const auto &key : res.Blobs) {
			if (absl::EndsWith(key.Name, "/")) {
				continue;
			}
			std::vector<std::string_view> key_splits = absl::StrSplit(key.Name, '/', absl::SkipEmpty());
			if (key_splits.empty()) {
				key_splits.emplace_back(key.Name);
			}
			bool is_match = Match(key_splits.begin(), key_splits.end(), pattern_splits.begin(), pattern_splits.end());

			if (is_match) {
				OpenFileInfo info(absl::StrCat(path_result_prefix, "/", key.Name));
				info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
				auto &options = info.extended_info->options;
				options.emplace("file_size", Value::BIGINT(key.BlobSize));
				options.emplace("last_modified", Value::TIMESTAMP(ToTimestamp(key.Details.LastModified)));
				auto etag = StripETagQuotes(key.Details.ETag.ToString());
				if (!etag.empty()) {
					options.emplace("etag", Value(std::move(etag)));
				}
				result.push_back(std::move(info));
			}
		}

		// Manage Azure pagination
		if (res.NextPageToken) {
			options.ContinuationToken = res.NextPageToken;
		} else {
			break;
		}
	}

	return result;
}

bool AzureBlobStorageFileSystem::ListFilesExtended(const std::string &path_in,
                                                   const std::function<void(OpenFileInfo &info)> &callback,
                                                   optional_ptr<FileOpener> opener, const ListFilesOptions &options) {
	if (path_in.find('*') != std::string::npos) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ListFiles does not support globs"));
	}
	auto path = DirectoryPrefix(path_in);
	auto url = ParseUrl(path);
	auto storage_context = GetOrCreateStorageContext(opener, path, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);

	bool rv = false;
	if (options.recursive) {
		ForEachBlob(container, path, url.path, [&](Azure::Storage::Blobs::Models::BlobItem &blob) {
			rv = ListBlob(blob, url.path.size(), callback) || rv;
		});
		return rv;
	}
	// NOTE: there's a LOT of metadata available, and tags, etc. -- see
	// https://github.com/Azure/azure-sdk-for-cpp/blob/main/sdk/storage/azure-storage-blobs/inc/azure/storage/blobs/rest_client.hpp#L1134
	// (struct BlobItemDetails) and
	// https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs
	Azure::Storage::Blobs::ListBlobsOptions list_options;
	list_options.Prefix = url.path;
	for (auto page = container.ListBlobsByHierarchy("/", list_options); page.HasPage(); page.MoveToNextPage()) {
		for (auto &blob : page.Blobs) {
			rv = ListBlob(blob, url.path.size(), callback) || rv;
		}
		for (auto &prefix : page.BlobPrefixes) {
			OpenFileInfo info(prefix.substr(url.path.size()));
			StringUtil::RTrim(info.path, "/");
			if (info.path.empty()) {
				continue;
			}
			rv = true;
			info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
			info.extended_info->options.emplace("type", Value("directory"));
			callback(info);
		}
	}
	return rv;
}

void AzureBlobStorageFileSystem::LoadRemoteFileInfo(AzureFileHandle &handle) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();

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
		Azure::Storage::Blobs::CommitBlockListOptions options;
		if (afh.flags.ExclusiveCreate()) {
			options.AccessConditions.IfNoneMatch = Azure::ETag::Any();
		}
		auto res_create = afh.BlobClient()->CommitBlockList({}, options);
		set_props(false, 0, ToTimestamp(res_create.Value.LastModified), res_create.Value.ETag.ToString());
	};
	auto truncate_file = create_file;

	if (afh.flags.ExclusiveCreate()) {
		return create_file();
	}
	try {
		auto res_props = afh.BlobClient()->GetProperties();
		if (afh.flags.OpenForWriting() && afh.flags.OverwriteExistingFile()) {
			return truncate_file();
		}
		// NOTE: honor convention for S3/Azure "foo/" empty file -> "foo" dir marker
		auto is_dir = absl::EndsWith(afh.GetPath(), "/");
		if (!is_dir) {
			// NOTE: IFF blob proto connection to ADLSv2, check header `X-Ms-Meta-Hdi_isfolder` in raw resp
			// for is_dir;
			// The function MetadataIncidatesIsDirectory does this, albeit as `_detail` non-public api.
			// see https://forum.rclone.org/t/does-rclone-support-azure-data-lake-gen2/23940/5
			// and
			auto ite = res_props.Value.Metadata.find("hdi_isFolder"); // NOTE: Metadata is case-insensitive
			is_dir |= (ite != res_props.Value.Metadata.end() && ite->second == "true");
		}
		return set_props(is_dir, res_props.Value.BlobSize, ToTimestamp(res_props.Value.LastModified),
		                 res_props.Value.ETag.ToString());
	} catch (const Azure::Storage::StorageException &e) {
		if (int(e.StatusCode) == 404 && afh.flags.OpenForWriting() &&
		    (afh.flags.OverwriteExistingFile() || afh.flags.CreateFileIfNotExists())) {
			return create_file();
		}
		throw;
	}
}

bool AzureBlobStorageFileSystem::CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
                                                         optional_ptr<FileOpener> opener) {
	const auto prefix = DirectoryPrefix(directory);
	auto url = ParseUrl(prefix);
	if (url.path.empty()) {
		return false;
	}
	auto storage_context = GetOrCreateStorageContext(opener, prefix, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	try {
		return TryCreateEmptyBlob(container.GetBlockBlobClient(url.path));
	} catch (const Azure::Storage::StorageException &e) {
		throw IOException({{"status_code", absl::StrCat(e.StatusCode)}},
		                  "AzureBlobStorageFileSystem creating directory '%s' failed with %s Reason Phrase: %s",
		                  directory, e.ErrorCode, e.ReasonPhrase);
	} catch (const Azure::Core::RequestFailedException &e) {
		throw IOException("AzureBlobStorageFileSystem creating directory '%s' failed: %s", directory, e.what());
	}
}

FileExistence AzureBlobStorageFileSystem::TryDirectoryExists(const std::string &dirname, optional_ptr<FileOpener> opener,
                                                             optional_ptr<ErrorData> error) {
	if (opener == nullptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot do Azure storage directory test without FileOpener"));
	}
	const auto prefix = DirectoryPrefix(dirname);
	try {
		auto url = ParseUrl(prefix);
		if (url.path.empty()) {
			return FileExistence::EXISTS;
		}
		auto storage_context = GetOrCreateStorageContext(opener, prefix, url);
		auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
		try {
			container.GetBlobClient(url.path).GetProperties();
			return FileExistence::EXISTS;
		} catch (const Azure::Storage::StorageException &e) {
			if (e.StatusCode != Azure::Core::Http::HttpStatusCode::NotFound) {
				throw;
			}
		}
		Azure::Storage::Blobs::ListBlobsOptions options;
		options.Prefix = url.path;
		options.PageSizeHint = 1;
		return container.ListBlobs(options).Blobs.empty() ? FileExistence::MISSING : FileExistence::EXISTS;
	} catch (Azure::Storage::StorageException &e) {
		return ClassifyExistenceFailure(
		    IOException({{"status_code", absl::StrCat(e.StatusCode)}},
		                "AzureBlobStorageFileSystem Read to %s failed with %s Reason Phrase: %s", prefix, e.ErrorCode,
		                e.ReasonPhrase),
		    error);
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

FileExistence AzureBlobStorageFileSystem::TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
                                                        optional_ptr<ErrorData> error) {
	try {
		auto handle = OpenFile(filename, FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, opener);
		return handle ? FileExistence::EXISTS : FileExistence::MISSING;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void AzureBlobStorageFileSystem::RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(opener, filename, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	auto blob_client = container.GetBlockBlobClient(url.path);
	try {
		blob_client.Delete();
	} catch (Azure::Storage::StorageException &e) {
		throw IOException("AzureBlobStorageFileSystem Delete of %s failed with %s Reason Phrase: %s", filename,
		                  e.ErrorCode, e.ReasonPhrase);
	}
}

bool AzureBlobStorageFileSystem::TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	auto url = ParseUrl(filename);
	auto storage_context = GetOrCreateStorageContext(opener, filename, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	auto blob_client = container.GetBlockBlobClient(url.path);
	return blob_client.DeleteIfExists().Value.Deleted;
}

void AzureBlobStorageFileSystem::RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener) {
	struct ContainerBlobs {
		//! The file the storage context of the container is resolved for
		const std::string &filename;
		AzureParsedUrl url;
		std::vector<std::string> names;
	};
	irs::containers::NodeHashMap<std::string, ContainerBlobs> containers;
	for (auto &filename : filenames) {
		auto url = ParseUrl(filename);
		std::string key;
		if (!url.is_fully_qualified) {
			auto secret = LookupSecret(opener, filename);
			if (secret.HasMatch()) {
				key = secret.GetSecret().GetName().GetIdentifierName();
			}
		}
		absl::StrAppend(&key, "/", url.storage_account_name, ".", url.endpoint, "/", url.container);
		auto entry = containers.try_emplace(std::move(key), filename, url).first;
		entry->second.names.push_back(url.path);
	}
	for (auto &entry : containers) {
		auto &blobs = entry.second;
		auto storage_context = GetOrCreateStorageContext(opener, blobs.filename, blobs.url);
		DeleteBlobs(storage_context->As<AzureBlobContextState>().GetBlobContainerClient(blobs.url.container),
		            blobs.names);
	}
}

void AzureBlobStorageFileSystem::RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	std::vector<std::string> names;
	const auto prefix = DirectoryPrefix(directory);
	auto url = ParseUrl(prefix);
	auto storage_context = GetOrCreateStorageContext(opener, prefix, url);
	auto container = storage_context->As<AzureBlobContextState>().GetBlobContainerClient(url.container);
	ForEachBlob(container, prefix, url.path,
	            [&](Azure::Storage::Blobs::Models::BlobItem &blob) { names.push_back(std::move(blob.Name)); });
	DeleteBlobs(container, names);
}

void AzureBlobStorageFileSystem::ReadRange(AzureFileHandle &handle, idx_t file_offset,
                                           std::span<const FileReadTarget> targets,
                                           optional_ptr<FileReadProgress> progress) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	FileReadTargetWriter sink(targets, progress);
	const auto buffer_out_len = sink.Capacity();
	if (buffer_out_len == 0) {
		return;
	}

	// Transport failures are retried below (duckdb retry);
	// a delivered-but-short body is deterministic, so it fails immediately.
	try {
		Azure::Core::Http::HttpRange range;
		range.Offset = (int64_t)file_offset;
		range.Length = (int64_t)buffer_out_len;
		Azure::Storage::Blobs::DownloadBlobOptions options;
		options.Range = range;
		if (!afh.etag.empty()) {
			options.AccessConditions.IfMatch = Azure::ETag(absl::StrCat("\"", afh.etag, "\""));
		}
		afh.Send([&](const Azure::Storage::Blobs::BlockBlobClient &client) {
			client.Download(options, Azure::Core::Context().WithValue(AzureReadTargetsKey(), &sink));
		});
	} catch (const Azure::Storage::StorageException &e) {
		if (e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed) {
			throw IOException(
			    "AzureBlobStorageFileSystem Read to '%s' failed: the blob changed after it was opened, its "
			    "ETag is no longer %s",
			    afh.path, afh.etag);
		}
		throw IOException("AzureBlobStorageFileSystem Read to '%s' failed with %s Reason Phrase: %s", afh.path,
		                  e.ErrorCode, e.ReasonPhrase);
	} catch (const Azure::Core::RequestFailedException &e) {
		throw IOException("AzureBlobStorageFileSystem Read to '%s' failed: %s", afh.path, e.what());
	}
	if (sink.Written() < buffer_out_len) {
		throw IOException("AzureBlobStorageFileSystem Read to '%s' returned %llu of %llu requested bytes", afh.path,
		                  (uint64_t)sink.Written(), (uint64_t)buffer_out_len);
	}
}

Azure::Storage::Blobs::BlockBlobClient AzureBlobStorageFileSystem::ConnectBlob(DatabaseInstance &db,
                                                                               const std::string &path) {
	DatabaseFileOpener opener(db);
	const auto parsed_url = ParseUrl(path);
	return GetOrCreateStorageContext(&opener, path, parsed_url)
	    ->As<AzureBlobContextState>()
	    .GetBlobContainerClient(parsed_url.container)
	    .GetBlockBlobClient(parsed_url.path);
}

std::shared_ptr<AzureContextState> AzureBlobStorageFileSystem::CreateStorageContext(optional_ptr<FileOpener> opener,
                                                                               const std::string &path,
                                                                               const AzureParsedUrl &parsed_url) {
	auto azure_options = ParseAzureOptions(opener);

	return std::make_shared<AzureBlobContextState>(ConnectToBlobStorageAccount(opener, path, parsed_url), azure_options);
}

int64_t AzureBlobStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	Write(handle, buffer, nr_bytes, afh.file_offset);
	// LOG in Write()
	return nr_bytes;
}

void AzureBlobStorageFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	D_ASSERT(nr_bytes >= 0);
	WriteAt(handle, static_cast<const_data_ptr_t>(buffer), static_cast<idx_t>(nr_bytes), location, nullptr);
}

void AzureBlobStorageFileSystem::WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location,
                                           uint32_t crc32c, std::unique_ptr<FileWriteHold> hold) {
	WriteAt(handle, buffer, nr_bytes, location, std::move(hold));
}

void AzureBlobStorageFileSystem::WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t size, idx_t location,
                                         std::unique_ptr<FileWriteHold> hold) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();

	if (!(afh.flags.OpenForWriting() || afh.flags.OpenForAppending())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Write called on file opened in read mode"));
	}
	if (afh.aborted) {
		throw IOException("Cannot write to '%s': its write was aborted", afh.path);
	}

	D_ASSERT(location == afh.file_offset);

	if (hold) {
		afh.write_block.Hold(data, size, std::move(hold));
		afh.StageIfFull();
	} else {
		auto &allocator = BufferManager::GetBufferManager(afh.Database()).GetBufferAllocator();
		for (idx_t done = 0; done < size;) {
			done += afh.write_block.Copy(allocator, afh.options.write_block_size, data + done, size - done);
			afh.StageIfFull();
		}
	}

	afh.file_offset += size;
	afh.length += size;
	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, size, afh.file_offset);
}

void AzureBlobStorageFileSystem::FileSync(FileHandle &handle) {
	auto &afh = handle.Cast<AzureBlobStorageFileHandle>();
	afh.Sync();
}

} // namespace duckdb
