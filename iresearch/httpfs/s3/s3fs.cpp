#include "iresearch/httpfs/s3/s3fs.hpp"

#include "iresearch/httpfs/s3/s3_list.hpp"
#include "iresearch/httpfs/s3/s3_provider.hpp"
#include "iresearch/httpfs/s3/s3_upload_session.hpp"
#include "iresearch/httpfs/s3/s3_url.hpp"
#include "iresearch/httpfs/s3/s3_xml_response.hpp"

#include "iresearch/common/helper.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

S3FileSystem::S3FileSystem(BufferManager &buffer_manager_p) : buffer_manager(buffer_manager_p) {
}

S3FileHandle::UploadClaim::UploadClaim(S3FileHandle &handle_p, optional_ptr<S3UploadSession> session_p)
    : handle(handle_p), session(session_p) {
}

S3FileHandle::UploadClaim::UploadClaim(UploadClaim &&other) noexcept : handle(other.handle), session(other.session) {
	other.session = nullptr;
}

S3FileHandle::UploadClaim::~UploadClaim() {
	if (session) {
		handle.get().ReleaseUpload();
	}
}

S3FileHandle::S3FileHandle(FileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
                           std::shared_ptr<HTTPRequestSession> request_session_p, const S3AuthParams &auth_params_p,
                           const S3UploadConfig &upload_config,
                           std::optional<S3MultipartUploadPolicy> multipart_upload_policy)
    : HTTPFileHandle(fs, file, flags, std::move(request_session_p),
                     file.extended_info ? auth_params_p.GetProvider().ReadObjectVersion(*file.extended_info)
                                        : HTTPObjectVersion()),
      requested_version(S3Url::Parse(file.path, auth_params_p).GetObjectVersion()) {
	if (flags.OpenForWriting() && requested_version.IsSet()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG(S3Provider::GetVersionParameterName(requested_version.GetType()),
		                        " is only supported for reading"));
	}
	auto captured = request_session->Capture();
	request_session->TryPublish(captured.snapshot,
	                            std::make_shared<S3RequestSnapshot>(captured.snapshot->Params(), auth_params_p,
	                                                               file.path, std::weak_ptr<ClientContext>(), true, false, 0,
	                                                               std::move(multipart_upload_policy)));
	auto_fallback_to_full_file_download = false;
	if (flags.OpenForReading() && flags.OpenForWriting()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot open an HTTP file for both reading and writing"));
	} else if (flags.OpenForAppending()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Cannot open an HTTP file for appending"));
	}
	if (file.extended_info) {
		auto entry = file.extended_info->options.find("s3_region");
		if (entry != file.extended_info->options.end()) {
			SetRegion(entry->second.ToString());
		}
	}
	if (flags.OpenForWriting()) {
		upload_session = std::make_unique<S3UploadSession>(fs.Cast<S3FileSystem>(), request_session, file.path, upload_config);
	}
}

HTTPReadConfig S3FileHandle::BuildReadConfig() const {
	auto result = HTTPFileHandle::BuildReadConfig();
	if (requested_version.IsSet()) {
		result.object_version = requested_version;
	} else if (GetObjectVersion().GetType() == HTTPObjectVersionType::GCS_GENERATION) {
		if (result.validate_etag) {
			result.condition.type = HTTPReadConditionType::GCS_GENERATION_MATCH;
			result.condition.value = GetObjectVersion().GetValue();
			result.validate_etag = false;
		}
	} else if (request_session->Capture().snapshot->Params().s3_version_id_pinning) {
		result.object_version = GetObjectVersion();
	}
	if (result.object_version.IsSet()) {
		result.condition = {};
		if (result.object_version.GetType() == HTTPObjectVersionType::GCS_GENERATION) {
			result.validate_etag = false;
		}
	}
	return result;
}

HTTPObjectVersion S3FileHandle::ReadObjectVersion(const HTTPHeaders &headers) const {
	auto captured = request_session->Capture();
	auto version = captured.snapshot->Cast<S3RequestSnapshot>().auth_params.GetProvider().ReadObjectVersion(headers);
	if (version.GetType() == HTTPObjectVersionType::S3_VERSION_ID &&
	    !captured.snapshot->Params().s3_version_id_pinning) {
		return {};
	}
	return version;
}

std::string S3FileSystem::GetVersionTag(FileHandle &handle) {
	auto &s3_handle = handle.Cast<S3FileHandle>();
	auto captured = s3_handle.request_session->Capture();
	return captured.snapshot->Cast<S3RequestSnapshot>().auth_params.GetProvider().GetVersionTag(
	    s3_handle.GetObjectVersion(), s3_handle.etag);
}

std::shared_ptr<const HTTPRequestSnapshot> S3FileHandle::CreateRequestSnapshot(const HTTPFSParams &params) const {
	auto captured = request_session->Capture();
	return std::make_shared<S3RequestSnapshot>(params, captured.snapshot->Cast<S3RequestSnapshot>());
}

S3FileHandle::~S3FileHandle() {
	try {
		AbortUpload();
	} catch (...) { // NOLINT: a destructor cannot report the failed abort
	}
}

void S3FileHandle::SetRegion(const std::string &region) {
	std::string previous_region;
	S3RequestExecutor::SetSessionRegion(*request_session, region, previous_region);
}

void S3FileHandle::Close() {
	FinalizeUpload();
}

void S3FileHandle::FinalizeUpload() {
	auto upload_claim = ClaimUpload(false);
	if (upload_claim) {
		auto uploaded_etag = upload_claim.Get().Finalize();
		if (!uploaded_etag.empty()) {
			etag = std::move(uploaded_etag);
		}
	}
}

S3FileHandle::UploadClaim S3FileHandle::ClaimUpload(bool write) {
	absl::MutexLock guard(upload_lock);
	if (upload_state != UploadState::ACTIVE) {
		if (write) {
			throw IOException("Cannot write to an aborted S3 upload");
		}
		throw IOException("Cannot finalize an aborted S3 upload");
	}
	if (!upload_session) {
		if (write) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("S3 write handle has no upload session"));
		}
		return UploadClaim(*this, nullptr);
	}
	active_upload_calls++;
	return UploadClaim(*this, upload_session);
}

void S3FileHandle::ReleaseUpload() {
	absl::MutexLock guard(upload_lock);
	D_ASSERT(active_upload_calls > 0);
	active_upload_calls--;
}

void S3FileHandle::AbortUpload() {
	optional_ptr<S3UploadSession> session;
	{
		absl::MutexLock guard(upload_lock);
		auto settled = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
			return upload_state != UploadState::ABORTING;
		};
		upload_lock.Await(absl::Condition(&settled));
		if (upload_state == UploadState::ABORTED || !upload_session) {
			return;
		}
		upload_state = UploadState::ABORTING;
		session = upload_session;
	}

	std::exception_ptr abort_error;
	bool terminal_abort = true;
	try {
		terminal_abort = session->Abort();
	} catch (...) {
		abort_error = std::current_exception();
	}

	std::unique_ptr<S3UploadSession> detached_session;
	{
		absl::MutexLock guard(upload_lock);
		if (!terminal_abort) {
			upload_state = UploadState::ACTIVE;
			return;
		}
		auto drained = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
			return active_upload_calls == 0;
		};
		upload_lock.Await(absl::Condition(&drained));
		detached_session = std::move(upload_session);
		upload_state = UploadState::ABORTED;
	}
	detached_session.reset();

	if (abort_error) {
		std::rethrow_exception(abort_error);
	}
}

EncryptionUtil &S3FileSystem::GetEncryptionUtil() {
	auto &config = DBConfig::GetConfig(GetBufferManager().GetDatabase());
	if (!config.encryption_util) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("HTTPFS encryption util has not been initialized"));
	}
	return *config.encryption_util;
}

BufferManager &S3FileSystem::GetBufferManager() {
	return buffer_manager;
}

std::unique_ptr<HTTPFileHandle> S3FileSystem::CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
                                                      optional_ptr<FileOpener> opener) {
	FileOpenerInfo info = {file.path};
	auto auth_params = S3AuthResolver::Resolve(opener, info);

	auto request_session = HTTPRequestSession::Create(opener, info);
	S3UploadConfig upload_config;
	std::optional<S3MultipartUploadPolicy> multipart_upload_policy;
	if (flags.OpenForWriting()) {
		multipart_upload_policy = auth_params.GetProvider().GetMultipartUploadPolicy();
		upload_config = S3UploadConfig::ReadFrom(opener, auth_params.GetProvider());
		upload_config.exclusive = flags.ExclusiveCreate();
	}

	return std::make_unique<S3FileHandle>(*this, file, flags, std::move(request_session), auth_params, upload_config,
	                               std::move(multipart_upload_policy));
}

void S3FileHandle::InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) {
	HTTPFileHandle::InitializeFromCacheEntry(cache_entry);
	auto entry = cache_entry.properties.find("s3_region");
	if (entry != cache_entry.properties.end()) {
		SetRegion(entry->second);
	}
}

HTTPMetadataCacheEntry S3FileHandle::GetCacheEntry() const {
	auto result = HTTPFileHandle::GetCacheEntry();
	auto captured = request_session->Capture();
	auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
	if (snapshot.region_redirected) {
		D_ASSERT(!snapshot.auth_params.GetCredentials().region.empty());
		result.properties["s3_region"] = snapshot.auth_params.GetCredentials().region;
	}
	return result;
}

void S3FileHandle::Initialize(const OpenFileInfo &file, optional_ptr<FileOpener> opener) {
	auto context = FileOpener::TryGetClientContext(opener);
	auto database = FileOpener::TryGetDatabase(opener);
	auto refresh_enabled = S3RequestExecutor::CredentialRefreshEnabled(opener);
	{
		auto captured = request_session->Capture();
		auto &snapshot = captured.snapshot->Cast<S3RequestSnapshot>();
		auto replacement = std::make_shared<S3RequestSnapshot>(snapshot.Params(), snapshot);
		replacement->credential_refresh_enabled = refresh_enabled;
		if (context && refresh_enabled) {
			replacement->client_context = context->shared_from_this();
		} else if (database && refresh_enabled) {
			replacement->database = database->shared_from_this();
		}
		request_session->TryPublish(captured.snapshot, std::move(replacement));
	}
	HTTPFileHandle::Initialize(file, opener);
}

bool S3FileSystem::CanHandleFile(const std::string &fpath) {
	// This runs for every path the VFS probes, so keep local paths and built-in schemes off the
	// setting lookup, which takes the database-wide settings lock
	if (S3UrlScheme::TryMatch(fpath)) {
		return true;
	}
	if (fpath.find("://") == std::string::npos) {
		return false;
	}
	auto &config = DBConfig::GetConfig(GetBufferManager().GetDatabase());
	return S3UrlScheme::TryMatch(fpath, S3UrlScheme::GetAliasPrefixes(config)).has_value();
}

bool S3FileSystem::OnDiskFile(FileHandle &) {
	return false;
}

FileWriteMode S3FileSystem::GetWriteMode(FileHandle &) {
	return FileWriteMode::CONCURRENT_SEQUENTIAL;
}

std::string S3FileSystem::GetDirectoryPath(const std::string &directory) {
	const auto sep = PathSeparator(directory);
	return absl::StrCat(std::string_view {directory}.substr(0, directory.find_last_not_of(sep) + 1), sep);
}

FileExistence S3FileSystem::TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener,
                                               optional_ptr<ErrorData> error) {
	try {
		auto path = GetDirectoryPath(directory);
		FileOpenerInfo info = {path};
		auto auth_params = S3AuthResolver::Resolve(opener, info);
		if (S3Url::Parse(path, auth_params).GetKey().empty()) {
			return FileExistence::EXISTS;
		}
		auto marker = TryFileExists(path, opener, error);
		if (marker != FileExistence::MISSING) {
			return marker;
		}
		auto session = S3RequestExecutor::CreateSession(opener, path, auth_params);
		auto response = AWSListObjectV2::Request(GetEncryptionUtil(), *session, path, "", S3ListMode::FLAT, 1);
		return response.objects.empty() ? FileExistence::MISSING : FileExistence::EXISTS;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

void S3FileSystem::CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	if (!CanHandleFile(target)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG(GetName(), ": CopyFile copies \"", source,
		                        "\" only to an object of the same store, not to \"", target, "\""));
	}
	EraseGlobalCacheEntry(target);
	FileOpenerInfo info = {target};
	auto auth_params = S3AuthResolver::Resolve(opener, info);
	const auto parsed_source = S3Url::Parse(source, auth_params);
	const auto gcs = auth_params.GetProvider().GetType() == S3ProviderType::GCS;
	HTTPHeaders headers;
	headers[gcs ? "x-goog-copy-source" : "x-amz-copy-source"] =
	    absl::StrCat("/", parsed_source.GetBucket(), "/", S3Url::Encode(parsed_source.GetKey(), S3URLEncodeMode::PATH));
	if (const auto &key = auth_params.GetRequestOptions().sse_customer_key) {
		headers["x-amz-copy-source-server-side-encryption-customer-algorithm"] = "AES256";
		headers["x-amz-copy-source-server-side-encryption-customer-key"] = key->GetKey();
		headers["x-amz-copy-source-server-side-encryption-customer-key-md5"] = key->GetKeyMD5();
	}
	auto session = S3RequestExecutor::CreateSession(opener, target, auth_params);
	auto copied =
	    PutRequest(*session, S3RequestOperation::COPY_OBJECT, target, {}, S3RequestQuery(), std::move(headers));
	auto &response = *copied.response;
	if (response.HasRequestError()) {
		throw IOException("S3 copy request for \"%s\" could not be completed: %s", copied.context.display_url,
		                  response.GetRequestError());
	}
	S3XMLError error;
	if (response.status != HTTPStatusCode::OK_200 || S3XMLResponseParser::TryParseError(response.body, error)) {
		throw S3RequestUtil::GetRequestError(copied.context, response);
	}
}

void S3FileSystem::MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	CopyFile(source, target, opener);
	RemoveFile(source, opener);
}

void S3FileSystem::CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener) {
	CreateDirectoryExtended(directory, {CreateDirectoryMode::SINGLE}, opener);
}

bool S3FileSystem::CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &,
                                           optional_ptr<FileOpener> opener) {
	auto path = GetDirectoryPath(directory);
	FileOpenerInfo info = {path};
	auto auth_params = S3AuthResolver::Resolve(opener, info);
	if (S3Url::Parse(path, auth_params).GetKey().empty()) {
		return false;
	}
	static constexpr const char *CREATE_ID = "x-amz-meta-duckdb-create-id";
	const auto create_id = UUID::ToString(UUID::GenerateRandomUUID());
	HTTPHeaders headers;
	headers["If-None-Match"] = "*";
	headers[CREATE_ID] = create_id;
	if (S3UploadConfig::ChecksumEnabled(opener, auth_params.GetProvider())) {
		headers["x-amz-checksum-crc32c"] = S3UploadSession::EncodeChecksum(absl::crc32c_t {0});
	}
	auto verify = [](const S3RequestResult &result) {
		auto &response = *result.response;
		if (response.HasRequestError()) {
			throw IOException("S3 request to create directory \"%s\" could not be completed: %s",
			                  result.context.display_url, response.GetRequestError());
		}
		if (response.status != HTTPStatusCode::OK_200) {
			throw S3RequestUtil::GetRequestError(result.context, response);
		}
	};
	auto session = S3RequestExecutor::CreateSession(opener, path, auth_params);
	auto created = PutRequest(*session, S3RequestOperation::PUT_OBJECT, path, {}, S3RequestQuery(), std::move(headers));
	if (created.response->status != HTTPStatusCode::PreconditionFailed_412) {
		verify(created);
		return true;
	}
	auto marker = S3RequestExecutor::RunSession(
	    GetEncryptionUtil(), *session, S3RequestSpec {path, S3RequestOperation::HEAD_OBJECT, {}, "", "", ""},
	    [&](S3RequestData &request_data) {
		    auto &params = request_data.http_params->Cast<HTTPFSParams>();
		    return RunHeadRequest(request_data.http_url, request_data.headers, params, [&](BaseRequest &request) {
			    return S3RequestExecutor::SendSessionRequest(*session, request_data, request);
		    });
	    });
	if (marker.response->status == HTTPStatusCode::NotFound_404) {
		return false;
	}
	verify(marker);
	auto &marker_headers = marker.response->headers;
	return marker_headers.HasHeader(CREATE_ID) && marker_headers.GetHeaderValue(CREATE_ID) == create_id;
}

bool S3FileSystem::SupportsListFilesExtended() const {
	return true;
}

bool S3FileSystem::SupportsGlobExtended() const {
	return true;
}

void S3FileSystem::FileSync(FileHandle &handle) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	s3fh.FinalizeUpload();
}

void S3FileSystem::AbortFileWrite(FileHandle &handle) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	s3fh.AbortUpload();
}

void S3FileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	if (nr_bytes < 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("S3 write size cannot be negative"));
	}
	WriteAt(handle, const_data_ptr_cast(buffer), NumericCast<idx_t>(nr_bytes), location, 0, nullptr);
}

void S3FileSystem::WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location, uint32_t crc32c,
                             std::unique_ptr<FileWriteHold> hold) {
	WriteAt(handle, buffer, nr_bytes, location, crc32c, std::move(hold));
}

void S3FileSystem::WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t write_size, idx_t location, uint32_t crc32c,
                           std::unique_ptr<FileWriteHold> hold) {
	auto &s3fh = handle.Cast<S3FileHandle>();
	if (!s3fh.flags.OpenForWriting()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Write called on file not opened in write mode"));
	}
	auto upload_claim = s3fh.ClaimUpload(true);
	auto write_claim = upload_claim.Get().Write(data, write_size, location, absl::crc32c_t {crc32c}, std::move(hold));
	{
		absl::MutexLock guard(s3fh.cursor_mutex);
		auto write_end = location + write_size;
		s3fh.file_offset = MaxValue(s3fh.file_offset, write_end);
		s3fh.length = MaxValue(s3fh.length, write_end);
	}
	write_claim.Finish();

	DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, write_size, location);
}

std::string S3FileSystem::GetName() const {
	return "S3FileSystem";
}

} // namespace duckdb
