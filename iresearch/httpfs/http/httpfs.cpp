#include "iresearch/httpfs/http/httpfs.hpp"
#include "iresearch/httpfs/s3/s3_provider.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/logging/log_manager.hpp"

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/main/http/http_util.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/thread.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"
#include "iresearch/httpfs/http/http_state.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <map>
#include <string>

namespace duckdb {

void RangeRequestNotSupportedException::Throw() {
	throw HTTPException(MESSAGE);
}

HTTPUtil &HTTPFSUtil::GetHTTPUtil(optional_ptr<FileOpener> opener) {
	if (opener) {
		return opener->GetHTTPUtil();
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("FileOpener not provided, can't get HTTPUtil"));
}

void HTTPFSUtil::LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response) {
	if (!request.params.logger || !request.params.logger->ShouldLog(HTTPLogType::NAME, HTTPLogType::LEVEL)) {
		return;
	}
	if (!request.headers.HasHeader("x-amz-server-side-encryption-customer-key")) {
		HTTPUtil::LogRequest(request, response);
		return;
	}
	auto sanitized_request = request;
	sanitized_request.headers["x-amz-server-side-encryption-customer-key"] = "redacted";
	HTTPUtil::LogRequest(sanitized_request, response);
}

struct HTTPParametersInitializer {
private:
	HTTPParametersInitializer(HTTPUtil &http_util, optional_ptr<FileOpener> opener_p,
	                          optional_ptr<FileOpenerInfo> info_p)
	    : opener(opener_p), info(info_p), result(std::make_unique<HTTPFSParams>(http_util)) {
	}

public:
	static std::unique_ptr<HTTPFSParams> Create(HTTPUtil &http_util, optional_ptr<FileOpener> opener,
	                                       optional_ptr<FileOpenerInfo> info) {
		HTTPParametersInitializer initializer(http_util, opener, info);
		return initializer.Initialize();
	}

private:
	std::unique_ptr<HTTPFSParams> Initialize() {
		result->Initialize(opener);
		result->state = HTTPState::TryGetState(opener);
		if (!opener) {
			return std::move(result);
		}
		ReadSettings();
		SetUserAgent();
		auto settings_reader = CreateSettingsReader();
		ReadSecrets(*settings_reader);
		return std::move(result);
	}

	void ReadSettings() {
		FileOpener::TryGetCurrentSetting(opener, "http_timeout", result->timeout, info);
		FileOpener::TryGetCurrentSetting(opener, "http_connect_timeout_ms", result->connect_timeout_ms, info);
		FileOpener::TryGetCurrentSetting(opener, "force_download", result->force_download, info);
		FileOpener::TryGetCurrentSetting(opener, "force_download_threshold", result->force_download_threshold, info);
		FileOpener::TryGetCurrentSetting(opener, "auto_fallback_to_full_download",
		                                 result->auto_fallback_to_full_download, info);
		FileOpener::TryGetCurrentSetting(opener, "http_retries", result->retries, info);
		FileOpener::TryGetCurrentSetting(opener, "http_retry_wait_ms", result->retry_wait_ms, info);
		FileOpener::TryGetCurrentSetting(opener, "http_retry_backoff", result->retry_backoff, info);
		FileOpener::TryGetCurrentSetting(opener, "http_keep_alive", result->keep_alive, info);
		FileOpener::TryGetCurrentSetting(opener, "enable_curl_server_cert_verification",
		                                 result->enable_curl_server_cert_verification, info);
		FileOpener::TryGetCurrentSetting(opener, "enable_server_cert_verification",
		                                 result->enable_server_cert_verification, info);
		FileOpener::TryGetCurrentSetting(opener, "ca_cert_file", result->ca_cert_file, info);
		FileOpener::TryGetCurrentSetting(opener, "hf_max_per_page", result->hf_max_per_page, info);
		FileOpener::TryGetCurrentSetting(opener, "unsafe_disable_etag_checks", result->unsafe_disable_etag_checks,
		                                 info);
		FileOpener::TryGetCurrentSetting(opener, "s3_version_id_pinning", result->s3_version_id_pinning, info);
		auto context = FileOpener::TryGetClientContext(opener);
		Value external_cache_enabled;
		if (context &&
		    context->TryGetCurrentUserSetting(EnableExternalFileCacheSetting::SettingIndex, external_cache_enabled) &&
		    external_cache_enabled.GetValue<bool>()) {
			result->override_response_cache_policy = true;
		}

		// The base set of headers for every request - a matching secret merges over these per key
		Value extra_http_headers;
		if (TryGetSetting("extra_http_headers", extra_http_headers)) {
			MergeExtraHeaders(extra_http_headers);
		}
	}

	SettingLookupResult TryGetSetting(const Identifier &key, Value &value) {
		if (info) {
			return FileOpener::TryGetCurrentSetting(opener, key, value, *info);
		}
		return FileOpener::TryGetCurrentSetting(opener, key, value);
	}

	void MergeExtraHeaders(const Value &headers) {
		if (headers.IsNull()) {
			return;
		}
		if (headers.type().id() != LogicalTypeId::MAP) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			    ERR_MSG("extra_http_headers must be a MAP(VARCHAR, VARCHAR), got \"", headers.type().ToString(), "\""));
		}
		for (const auto &child : MapValue::GetChildren(headers)) {
			auto key_value = StructValue::GetChildren(child);
			if (key_value[1].IsNull()) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				    ERR_MSG("extra_http_headers value for \"", key_value[0].GetValue<std::string>(), "\" must not be NULL"));
			}
			result->extra_headers[key_value[0].GetValue<std::string>()] = key_value[1].GetValue<std::string>();
		}
	}

	void SetUserAgent() {
		auto db = FileOpener::TryGetDatabase(opener);
		if (db) {
			result->user_agent = absl::StrCat(db->config.UserAgent(), " ", DuckDB::SourceID());
		}
	}

	bool IsS3Path() {
		if (!info) {
			return false;
		}
		auto db = FileOpener::TryGetDatabase(opener);
		auto aliases = db ? S3UrlScheme::GetAliasPrefixes(db->config) : std::vector<std::string>();
		return S3UrlScheme::TryMatch(info->file_path, aliases).has_value();
	}

	std::unique_ptr<KeyValueSecretReader> CreateSettingsReader() {
		if (IsS3Path()) {
			auto provider_secret_types = S3SecretConfig::SecretTypes();
			std::vector<const char *> s3_secret_types(provider_secret_types.begin(), provider_secret_types.end());
			s3_secret_types.push_back("http");
			idx_t secret_type_count = s3_secret_types.size();
			Value merge_http_secret_into_s3_request;
			FileOpener::TryGetCurrentSetting(opener, "merge_http_secret_into_s3_request",
			                                 merge_http_secret_into_s3_request);
			if (!merge_http_secret_into_s3_request.IsNull() && !merge_http_secret_into_s3_request.GetValue<bool>()) {
				secret_type_count = provider_secret_types.size();
			}
			return std::make_unique<KeyValueSecretReader>(*opener, info, s3_secret_types.data(), secret_type_count);
		}
		return std::make_unique<KeyValueSecretReader>(*opener, info, "http");
	}

	void ReadSecrets(KeyValueSecretReader &settings_reader) {
		std::string proxy_setting;
		if (settings_reader.TryGetSecretKey<std::string>("http_proxy", proxy_setting) && !proxy_setting.empty()) {
			idx_t port;
			std::string host;
			HTTPUtil::ParseHTTPProxyHost(proxy_setting, host, port);
			result->http_proxy = host;
			result->http_proxy_port = port;
		}
		result->override_verify_ssl = settings_reader.TryGetSecretKey<bool>("verify_ssl", result->verify_ssl);
		settings_reader.TryGetSecretKey<std::string>("http_proxy_username", result->http_proxy_username);
		settings_reader.TryGetSecretKey<std::string>("http_proxy_password", result->http_proxy_password);
		settings_reader.TryGetSecretKey<std::string>("bearer_token", result->bearer_token);

		Value extra_headers;
		if (settings_reader.TryGetSecretKey("extra_http_headers", extra_headers)) {
			MergeExtraHeaders(extra_headers);
		}
	}

private:
	optional_ptr<FileOpener> opener;
	optional_ptr<FileOpenerInfo> info;
	std::unique_ptr<HTTPFSParams> result;
};

std::unique_ptr<HTTPParams> HTTPFSUtil::InitializeParameters(optional_ptr<FileOpener> opener,
                                                        optional_ptr<FileOpenerInfo> info) {
	auto result = InitializeRawParameters(*this, opener, info);
	result->RefreshTransportReuseDomain();
	return result;
}

std::unique_ptr<HTTPFSParams> HTTPFSUtil::InitializeRawParameters(HTTPFSUtil &http_util, optional_ptr<FileOpener> opener,
                                                             optional_ptr<FileOpenerInfo> info) {
	return HTTPParametersInitializer::Create(http_util, opener, info);
}

static bool IsStrongETag(std::string etag) {
	absl::StripAsciiWhitespace(&etag);
	if (etag.size() < 2 || etag.front() != '"' || etag.back() != '"' || absl::StartsWith(etag, "W/")) {
		return false;
	}
	for (idx_t i = 1; i + 1 < etag.size(); i++) {
		const auto character = static_cast<uint8_t>(etag[i]);
		if (character <= 0x20 || character == 0x22 || character == 0x7F) {
			return false;
		}
	}
	return true;
}

HTTPFileHandle::HTTPFileHandle(FileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
                               std::shared_ptr<HTTPRequestSession> request_session_p, HTTPObjectVersion object_version_p)
    : FileHandle(fs, file.path, flags), request_session(std::move(request_session_p)), flags(flags), length(0),
      last_modified(0), force_full_download(false), file_offset(0), object_version(std::move(object_version_p)) {
	D_ASSERT(request_session);
	// check if the handle has extended properties that can be set directly in the handle
	// if we have these properties we don't need to do a head request to obtain them later
	if (file.extended_info) {
		auto &info = file.extended_info->options;
		auto lm_entry = info.find("last_modified");
		if (lm_entry != info.end()) {
			last_modified = lm_entry->second.GetValue<timestamp_t>();
		}
		auto etag_entry = info.find("etag");
		if (etag_entry != info.end()) {
			etag = StringValue::Get(etag_entry->second);
		}
		auto fs_entry = info.find("file_size");
		if (fs_entry != info.end()) {
			length = fs_entry->second.GetValue<uint64_t>();
		}
		auto force_full_download_entry = info.find("force_full_download");
		if (force_full_download_entry != info.end()) {
			force_full_download = force_full_download_entry->second.GetValue<bool>();
		}
		if (lm_entry != info.end() && etag_entry != info.end() && fs_entry != info.end()) {
			// we found all relevant entries (last_modified, etag and file size)
			// skip head request
			initialized = true;
		}
	}
}

HTTPReadConfig HTTPFileHandle::BuildReadConfig() const {
	auto captured = request_session->Capture();
	auto &params = captured.snapshot->Params();

	HTTPReadConfig result;
	result.etag = etag;
	result.validate_etag = !params.unsafe_disable_etag_checks;
	result.auto_fallback_to_full_download =
	    auto_fallback_to_full_file_download && params.auto_fallback_to_full_download;
	if (result.validate_etag && IsStrongETag(result.etag)) {
		result.condition.type = HTTPReadConditionType::ETAG;
		result.condition.value = result.etag;
		absl::StripAsciiWhitespace(&result.condition.value);
	}
	return result;
}

void HTTPFileHandle::FinalizeReadConfig() {
	D_ASSERT(!read_config_initialized);
	read_config = BuildReadConfig();
	read_config_initialized = true;
}

const HTTPReadConfig &HTTPFileHandle::GetReadConfig() const {
	D_ASSERT(read_config_initialized);
	return read_config;
}

const HTTPObjectVersion &HTTPFileHandle::GetObjectVersion() const {
	return object_version;
}

HTTPObjectVersion HTTPFileHandle::ReadObjectVersion(const HTTPHeaders &headers) const {
	return {};
}

std::unique_ptr<HTTPFileHandle> HTTPFileSystem::CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
                                                        optional_ptr<FileOpener> opener) {
	D_ASSERT(flags.Compression() == FileCompressionType::UNCOMPRESSED);

	FileOpenerInfo info;
	info.file_path = file.path;

	auto request_session = HTTPRequestSession::Create(opener, info);

	auto secret_manager = FileOpener::TryGetSecretManager(opener);
	auto transaction = FileOpener::TryGetCatalogTransaction(opener);
	if (secret_manager && transaction) {
		auto secret_match = secret_manager->LookupSecret(*transaction, file.path, "bearer");

		if (secret_match.HasMatch()) {
			const auto &kv_secret = secret_match.secret_entry->secret->Cast<KeyValueSecret>();
			auto captured = request_session->Capture();
			auto httpfs_params = captured.snapshot->Params();
			httpfs_params.bearer_token = kv_secret.TryGetValue("token", true).ToString();
			request_session->TryPublish(captured.snapshot, std::make_shared<HTTPRequestSnapshot>(httpfs_params));
		}
	}
	return std::make_unique<HTTPFileHandle>(*this, file, flags, std::move(request_session));
}

std::unique_ptr<FileHandle> HTTPFileSystem::OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
                                                        optional_ptr<FileOpener> opener) {
	D_ASSERT(flags.Compression() == FileCompressionType::UNCOMPRESSED);

	auto handle = CreateHandle(file, flags, opener);

	if (flags.OpenForWriting() && !flags.OpenForAppending() && !flags.OpenForReading()) {
		handle->write_overwrite_mode = true;
	}

	handle->Initialize(file, opener);
	if (handle->file_not_found) {
		return nullptr;
	}

	DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));

	return std::move(handle);
}

bool HTTPFileSystem::SupportsOpenFileExtended() const {
	return true;
}

void HTTPFileHandle::RecordNetworkSample(double total_seconds, idx_t bytes, bool sample_has_ttfb, double ttfb_seconds) {
	if (!(total_seconds > 0)) {
		return;
	}
	absl::MutexLock guard(network_estimator_lock);
	const idx_t n = tp_sample_count + 1;
	const double alpha = MaxValue<double>(0.2, 1.0 / static_cast<double>(n));

	if (sample_has_ttfb && ttfb_seconds > 0) {
		tp_latency_seconds =
		    tp_latency_seconds <= 0 ? ttfb_seconds : alpha * ttfb_seconds + (1.0 - alpha) * tp_latency_seconds;
	}

	const double transfer_seconds = sample_has_ttfb ? (total_seconds - ttfb_seconds) : total_seconds;
	if (bytes >= MIN_BANDWIDTH_SAMPLE_BYTES && transfer_seconds > 0) {
		const double bandwidth = static_cast<double>(bytes) / transfer_seconds;
		tp_bandwidth_bps = tp_bandwidth_bps <= 0 ? bandwidth : alpha * bandwidth + (1.0 - alpha) * tp_bandwidth_bps;
	}
	tp_sample_count = n;
}

bool HTTPFileHandle::GetNetworkThroughputEstimate(NetworkThroughputEstimate &result) {
	absl::MutexLock guard(network_estimator_lock);
	if (tp_sample_count == 0 || tp_latency_seconds <= 0 || tp_bandwidth_bps <= 0) {
		return false;
	}
	result.latency_seconds = tp_latency_seconds;
	result.bandwidth_bytes_per_s = tp_bandwidth_bps;
	return true;
}

static bool RespondedWithRangeRequestNotSupported(const HTTPResponse &res) {
	if (!res.HasRequestError()) {
		return false;
	}
	ErrorData error(res.GetRequestError());
	return error.Type() == RangeRequestNotSupportedException::TYPE &&
	       error.RawMessage() == RangeRequestNotSupportedException::MESSAGE;
}

bool HTTPFileSystem::TryRangeRequest(FileHandle &handle, const std::string &url, const HTTPHeaders &header_map,
                                     const HTTPReadConfig &read_config, idx_t file_offset,
                                     std::span<const FileReadTarget> targets) {
	auto &hfh = handle.Cast<HTTPFileHandle>();

	auto res = GetRangeRequest(handle, url, header_map, read_config, file_offset, targets);

	if (res) {
		ThrowIfReadConditionFailed(hfh, read_config, *res);
		// Request failed and we have a request error
		if (res->HasRequestError()) {
			// Special case: we can do a retry with a full file download
			if (RespondedWithRangeRequestNotSupported(*res) && read_config.auto_fallback_to_full_download) {
				return false;
			}
			ErrorData error(res->GetRequestError());
			error.Throw();
		}

		// Request succeeded TODO: fix upstream that 206 is not considered success
		if (res->Success() || res->status == HTTPStatusCode::PartialContent_206 ||
		    res->status == HTTPStatusCode::Accepted_202) {
			return true;
		}

		throw GetHTTPError(handle, *res, RequestType::GET_REQUEST, url);
	}
	throw IOException("Unknown error for HTTP %s to '%s'", magic_enum::enum_name(RequestType::GET_REQUEST), url);
}

bool HTTPFileSystem::ReadAt(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
                            const HTTPReadConfig &read_config) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	FileReadTargetWriter writer(targets);
	const auto read_size = writer.Capacity();
	if (read_size > NumericLimits<idx_t>::Maximum() - location) {
		throw IOException("HTTP read range overflow for file \"%s\"", hfh.path);
	}
	auto read_end = location + read_size;

	D_ASSERT(hfh.file_state);
	auto cached_file = hfh.file_state->TryGetCachedFileHandle();
	if (cached_file) {
		ValidateCachedFile(hfh, read_config, *cached_file);
		if (cached_file->GetSize() < read_end) {
			throw IOException("Cached file length can't satisfy the requested Read. You can try to resolve this by "
			                  "enabling `SET force_download=true`");
		}
		writer.Write(const_data_ptr_cast(cached_file->GetData() + location), read_size);
	} else if (read_size > 0) {
		if (!TryRangeRequest(hfh, hfh.path, {}, read_config, location, targets)) {
			return false;
		}
	}

	DUCKDB_LOG_FILE_SYSTEM_READ(handle, NumericCast<int64_t>(read_size), location);
	return true;
}

void HTTPFileSystem::ReadAtWithFallback(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
                                        const HTTPReadConfig &read_config) {
	auto success = ReadAt(handle, targets, location, read_config);
	if (success) {
		return;
	}

	// ReadAt returned false. This means the regular path of querying the file with range requests failed. We will
	// attempt to download the full file and retry.

	if (handle.logger) {
		DUCKDB_LOG_WARNING(handle.logger,
		                   "Falling back to full file download for file '%s': the server does not support HTTP range "
		                   "requests. Performance and memory usage are potentially degraded.",
		                   handle.path);
	}

	auto &hfh = handle.Cast<HTTPFileHandle>();
	const auto head_reported_length = hfh.length;

	bool should_write_cache = false;
	auto cached_file = FullDownload(hfh, read_config, should_write_cache);

	const auto downloaded_length = cached_file->GetSize();
	if (downloaded_length != head_reported_length) {
		hfh.file_state->InvalidateCachedFile();
		hfh.request_session->Capture().snapshot->Params().state->EraseFileState(hfh.path);
		throw HTTPException(Exception::ConstructMessage(
		    "The size reported by HEAD for '%s' was %llu bytes, but the full GET downloaded %llu bytes. You can try "
		    "to resolve this by enabling `SET force_download=true`",
		    hfh.path, static_cast<uint64_t>(head_reported_length), static_cast<uint64_t>(downloaded_length)));
	}

	if (!ReadAt(handle, targets, location, read_config)) {
		throw HTTPException("Failed to read from HTTP file after automatically retrying a full file download.");
	}
}

void HTTPFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	const FileReadTarget target {data_ptr_cast(buffer), NumericCast<idx_t>(nr_bytes)};
	ReadScattered(handle, std::span(&target, 1), location);
}

void HTTPFileSystem::ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	if (FileReadTarget::TotalSize(targets) == 0) {
		return;
	}
	auto read_config = hfh.GetReadConfig();
	ReadAtWithFallback(handle, targets, location, read_config);
}

void HTTPFileSystem::ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
                                  FileReadProgress &progress) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	if (FileReadTarget::TotalSize(targets) == 0) {
		return;
	}
	auto read_config = hfh.GetReadConfig();
	read_config.progress = &progress;
	ReadAtWithFallback(handle, targets, location, read_config);
}

int64_t HTTPFileSystem::Read(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	auto read_size = NumericCast<idx_t>(nr_bytes);
	absl::MutexLock guard(hfh.cursor_mutex);
	if (read_size == 0 || hfh.file_offset >= hfh.length) {
		return 0;
	}
	read_size = MinValue<idx_t>(hfh.length - hfh.file_offset, read_size);
	const auto location = hfh.file_offset;
	auto read_config = hfh.GetReadConfig();
	const FileReadTarget target {data_ptr_cast(buffer), read_size};
	ReadAtWithFallback(handle, std::span(&target, 1), location, read_config);
	hfh.file_offset += read_size;
	return NumericCast<int64_t>(read_size);
}

void HTTPFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Writing to HTTP files not implemented"));
}

int64_t HTTPFileSystem::Write(FileHandle &handle, void *buffer, int64_t nr_bytes) {
	auto &hfh = handle.Cast<HTTPFileHandle>();
	idx_t location;
	{
		absl::MutexLock guard(hfh.cursor_mutex);
		location = hfh.file_offset;
	}
	Write(handle, buffer, nr_bytes, location);
	return nr_bytes;
}

void HTTPFileSystem::FileSync(FileHandle &handle) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("FileSync for HTTP files not implemented"));
}

int64_t HTTPFileSystem::GetFileSize(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	return NumericCast<int64_t>(sfh.length);
}

timestamp_t HTTPFileSystem::GetLastModifiedTime(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	return sfh.last_modified;
}

std::string HTTPFileSystem::GetVersionTag(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	return sfh.etag;
}

std::optional<timestamp_t> HTTPFileSystem::GetCacheValidUntil(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	return sfh.GetCacheValidUntil();
}

FileMetadata HTTPFileSystem::Stats(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	FileMetadata metadata;
	metadata.file_size = NumericCast<int64_t>(sfh.length);
	metadata.last_modification_time = sfh.last_modified;
	metadata.file_type = FileType::FILE_TYPE_REGULAR;
	metadata.cache_valid_until = sfh.GetCacheValidUntil();
	metadata.version_tag = GetVersionTag(handle);
	return metadata;
}

FileExistence HTTPFileSystem::TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
                                            optional_ptr<ErrorData> error) {
	try {
		OpenFileInfo file(filename);
		auto handle = CreateHandle(file, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS, opener);
		handle->metadata_only = true;
		handle->Initialize(file, opener);
		return handle->file_not_found ? FileExistence::MISSING : FileExistence::EXISTS;
	} catch (std::exception &ex) {
		return ClassifyExistenceFailure(ex, error);
	}
}

bool HTTPFileSystem::CanHandleFile(const std::string &fpath) {
	return fpath.rfind("https://", 0) == 0 || fpath.rfind("http://", 0) == 0;
}

std::vector<OpenFileInfo> HTTPFileSystem::Glob(const std::string &path, FileOpener *opener) {
	if (path.find('*') != std::string::npos && opener) {
		Value setting_val;
		if (FileOpener::TryGetCurrentSetting(opener, "allow_asterisks_in_http_paths", setting_val) &&
		    !setting_val.GetValue<bool>()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Globs (`*`) for generic HTTP file is are not supported."),
			                ERR_HINT("Consider `SET allow_asterisks_in_http_paths = true;` to allow this behaviour"));
		}
	}
	return {path}; // FIXME
}

bool HTTPFileSystem::CanSeek() {
	return true;
}

bool HTTPFileSystem::OnDiskFile(FileHandle &) {
	return false;
}

bool HTTPFileSystem::TryGetNetworkThroughput(FileHandle &handle, NetworkThroughputEstimate &result) {
	return handle.Cast<HTTPFileHandle>().GetNetworkThroughputEstimate(result);
}

bool HTTPFileSystem::IsPipe(const std::string &, optional_ptr<FileOpener>) {
	return false;
}

std::string HTTPFileSystem::GetName() const {
	return "HTTPFileSystem";
}

std::string HTTPFileSystem::PathSeparator(const std::string &) {
	return "/";
}

void HTTPFileSystem::Seek(FileHandle &handle, idx_t location) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	absl::MutexLock guard(sfh.cursor_mutex);
	sfh.file_offset = location;
}

idx_t HTTPFileSystem::SeekPosition(FileHandle &handle) {
	auto &sfh = handle.Cast<HTTPFileHandle>();
	absl::MutexLock guard(sfh.cursor_mutex);
	return sfh.file_offset;
}

optional_ptr<HTTPMetadataCache> HTTPFileSystem::GetGlobalCache() {
	absl::MutexLock lock(global_cache_lock);
	if (!global_metadata_cache) {
		global_metadata_cache = std::make_unique<HTTPMetadataCache>(HTTPMetadataCacheMode::GLOBAL);
	}
	return global_metadata_cache;
}

void HTTPFileSystem::EraseGlobalCacheEntry(const std::string &path) {
	absl::MutexLock lock(global_cache_lock);
	if (global_metadata_cache) {
		global_metadata_cache->Erase(path);
	}
}

// Get either the local, global, or no cache depending on settings
static optional_ptr<HTTPMetadataCache> TryGetMetadataCache(optional_ptr<FileOpener> opener, HTTPFileSystem &httpfs) {
	auto db = FileOpener::TryGetDatabase(opener);
	auto client_context = FileOpener::TryGetClientContext(opener);
	if (!db) {
		return nullptr;
	}

	Value use_shared_cache_val;
	bool use_shared_cache = false;
	FileOpener::TryGetCurrentSetting(opener, "enable_http_metadata_cache", use_shared_cache_val);
	if (!use_shared_cache_val.IsNull()) {
		use_shared_cache = use_shared_cache_val.GetValue<bool>();
	}

	if (use_shared_cache) {
		return httpfs.GetGlobalCache();
	} else if (client_context) {
		return client_context->registered_state->GetOrCreate<HTTPMetadataCache>("http_cache",
		                                                                        HTTPMetadataCacheMode::QUERY_LOCAL);
	}
	return nullptr;
}

std::unique_ptr<CachedFileHandle> HTTPFileSystem::FullDownload(HTTPFileHandle &hfh, const HTTPReadConfig &read_config,
                                                          bool &should_write_cache) {
	D_ASSERT(hfh.file_state);
	D_ASSERT(hfh.buffer_allocator);
	should_write_cache = false;

	while (true) {
		if (auto cached_file = hfh.file_state->TryGetCachedFileHandle()) {
			ValidateCachedFile(hfh, read_config, *cached_file);
			if (!hfh.initialized) {
				hfh.InitializeFromCacheEntry(cached_file->GetMetadata());
			}
			return cached_file;
		}

		auto download = hfh.file_state->StartCachedFileDownload(*hfh.buffer_allocator);
		if (!download) {
			continue;
		}
		const auto request_time = Timestamp::GetCurrentTimestamp();
		auto full_download_result = GetRequest(hfh, hfh.path, {}, read_config, *download);
		ThrowIfReadConditionFailed(hfh, read_config, *full_download_result);
		if (full_download_result->HasRequestError()) {
			ErrorData(full_download_result->GetRequestError()).Throw();
		}
		if (!hfh.initialized && hfh.flags.ReturnNullIfNotExists() &&
		    full_download_result->status == HTTPStatusCode::NotFound_404) {
			hfh.file_not_found = true;
			return nullptr;
		}
		if (full_download_result->status != HTTPStatusCode::OK_200) {
			throw GetHTTPError(hfh, *full_download_result, RequestType::GET_REQUEST, hfh.path);
		}
		auto metadata = hfh.ReadFileInfo(*full_download_result, request_time, Timestamp::GetCurrentTimestamp());
		// A successful conditional or version-selected GET also identifies bytes when a response header is absent.
		if (!metadata.object_version.IsSet()) {
			if (read_config.object_version.IsSet()) {
				metadata.object_version = read_config.object_version;
			} else if (read_config.condition.type == HTTPReadConditionType::GCS_GENERATION_MATCH) {
				metadata.object_version =
				    HTTPObjectVersion(HTTPObjectVersionType::GCS_GENERATION, read_config.condition.value);
			}
		}
		if (metadata.etag.empty() && read_config.condition.type == HTTPReadConditionType::ETAG) {
			metadata.etag = read_config.condition.value;
		}
		if (!hfh.initialized) {
			hfh.InitializeFromCacheEntry(metadata);
		}
		// Publish unconditionally: this buffer is query-scoped and shared only among identical requests,
		// so HTTP cache policy (no-store/Vary/freshness) does not restrict it.
		return download->Finalize(std::move(metadata));
	}
}

bool HTTPFileSystem::TryParseLastModifiedTime(const std::string &timestamp, timestamp_t &result) {
	StrpTimeFormat::ParseResult parse_result;
	if (!StrpTimeFormat::TryParse("%a, %d %h %Y %T %Z", timestamp, parse_result)) {
		return false;
	}
	if (!parse_result.TryToTimestamp(result)) {
		return false;
	}
	return true;
}

static bool TryParseNonNegativeSeconds(std::string_view input, int64_t &result) {
	return TryCast::Operation<string_t, int64_t>(string_t(input), result) && result >= 0;
}

// Commas inside RFC quoted-strings (e.g., no-cache="a,b") are also split; the resulting
// fragments are either unparseable (ignored) or match a directive name (conservative).
static std::span<const std::string> GetCacheControlValues(const HTTPHeaders &headers) {
	if (!headers.HasHeader("Cache-Control")) {
		return {};
	}
	return headers.GetHeaderValues("Cache-Control");
}

static bool HasCacheControlDirective(const HTTPHeaders &headers, std::string_view name) {
	for (const auto &header_value : GetCacheControlValues(headers)) {
		for (const auto directive : absl::StrSplit(header_value, ',')) {
			if (absl::EqualsIgnoreCase(absl::StripAsciiWhitespace(directive.substr(0, directive.find('='))), name)) {
				return true;
			}
		}
	}
	return false;
}

static bool VaryProhibitsReuse(const HTTPHeaders &headers, const irs::containers::NodeHashMap<std::string, std::string> &request_headers) {
	if (!headers.HasHeader("Vary")) {
		return false;
	}
	for (const auto &header_value : headers.GetHeaderValues("Vary")) {
		if (header_value.empty()) {
			continue;
		}
		for (const auto piece : absl::StrSplit(absl::StripSuffix(header_value, ","), ',')) {
			const auto field = absl::StripAsciiWhitespace(piece);
			if (field == "*") {
				return true;
			}
			for (const auto &request_header : request_headers) {
				if (absl::EqualsIgnoreCase(field, request_header.first)) {
					return true;
				}
			}
		}
	}
	return false;
}

static bool TryGetCacheControlSeconds(const HTTPHeaders &headers, std::string_view name, bool &found,
                                      int64_t &result) {
	found = false;
	for (const auto &header_value : GetCacheControlValues(headers)) {
		for (const auto directive : absl::StrSplit(header_value, ',')) {
			const auto separator = directive.find('=');
			if (separator == std::string_view::npos) {
				continue;
			}
			if (!absl::EqualsIgnoreCase(absl::StripAsciiWhitespace(directive.substr(0, separator)), name)) {
				continue;
			}
			if (found) {
				return false;
			}
			found = true;
			auto value = absl::StripAsciiWhitespace(directive.substr(separator + 1));
			if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
				value = value.substr(1, value.size() - 2);
			}
			if (!TryParseNonNegativeSeconds(value, result)) {
				return false;
			}
		}
	}
	return true;
}

std::optional<timestamp_t> HTTPFileSystem::ComputeCacheValidUntil(const HTTPHeaders &headers, timestamp_t request_time,
                                                             timestamp_t response_time) {
	// Freshness lifetime in seconds (RFC 9111): s-maxage takes precedence over max-age, then Expires.
	if (HasCacheControlDirective(headers, "no-cache")) {
		return timestamp_t::ninfinity();
	}
	int64_t freshness_lifetime = 0;
	bool has_freshness_lifetime;
	if (!TryGetCacheControlSeconds(headers, "s-maxage", has_freshness_lifetime, freshness_lifetime)) {
		return timestamp_t::ninfinity();
	}
	if (!has_freshness_lifetime &&
	    !TryGetCacheControlSeconds(headers, "max-age", has_freshness_lifetime, freshness_lifetime)) {
		return timestamp_t::ninfinity();
	}
	if (!has_freshness_lifetime && headers.HasHeader("Expires")) {
		timestamp_t expires;
		if (TryParseLastModifiedTime(headers.GetHeaderValue("Expires"), expires)) {
			timestamp_t reference_time;
			bool has_reference_time = true;
			if (headers.HasHeader("Date")) {
				has_reference_time = TryParseLastModifiedTime(headers.GetHeaderValue("Date"), reference_time);
			} else {
				reference_time = response_time;
			}
			int64_t freshness_micros;
			if (has_reference_time && TrySubtractOperator::Operation(expires, reference_time, freshness_micros)) {
				freshness_lifetime = freshness_micros / Interval::MICROS_PER_SEC;
				has_freshness_lifetime = true;
			}
		}
	}
	if (!has_freshness_lifetime) {
		if (headers.HasHeader("Expires")) {
			return timestamp_t::ninfinity();
		}
		return std::nullopt;
	}

	// Account for Age, response delay, and the apparent age derived from Date (RFC 9111).
	int64_t age = 0;
	if (headers.HasHeader("Age")) {
		if (!TryParseNonNegativeSeconds(headers.GetHeaderValue("Age"), age)) {
			age = 0;
		}
	}
	int64_t age_micros = 0;
	int64_t response_delay_micros = 0;
	if (!TryMultiplyOperator::Operation(age, Interval::MICROS_PER_SEC, age_micros) ||
	    !TrySubtractOperator::Operation(response_time, request_time, response_delay_micros)) {
		return timestamp_t::ninfinity();
	}
	response_delay_micros = MaxValue<int64_t>(0, response_delay_micros);
	int64_t current_age_micros = 0;
	if (!TryAddOperator::Operation(age_micros, response_delay_micros, current_age_micros)) {
		return timestamp_t::ninfinity();
	}
	if (headers.HasHeader("Date")) {
		timestamp_t date;
		if (TryParseLastModifiedTime(headers.GetHeaderValue("Date"), date)) {
			int64_t apparent_age_micros;
			if (!TrySubtractOperator::Operation(response_time, date, apparent_age_micros)) {
				return timestamp_t::ninfinity();
			}
			current_age_micros = MaxValue<int64_t>(current_age_micros, MaxValue<int64_t>(0, apparent_age_micros));
		}
	}

	int64_t freshness_micros = 0;
	if (freshness_lifetime <= 0 ||
	    !TryMultiplyOperator::Operation(freshness_lifetime, Interval::MICROS_PER_SEC, freshness_micros) ||
	    current_age_micros >= freshness_micros) {
		return timestamp_t::ninfinity();
	}
	// Absurd server-provided lifetimes that would overflow the deadline grant no freshness
	int64_t deadline_micros = 0;
	const auto remaining_micros = freshness_micros - current_age_micros;
	if (!TryAddOperator::Operation(response_time.value, remaining_micros, deadline_micros)) {
		return timestamp_t::ninfinity();
	}
	return timestamp_t(deadline_micros);
}

void HTTPFileHandle::ApplyCachePolicy(const HTTPResponse &response, timestamp_t request_time,
                                      timestamp_t response_time) {
	auto request_snapshot = request_session->Capture().snapshot;
	if (request_snapshot->Params().override_response_cache_policy) {
		return;
	}
	auto response_valid_until = HTTPFileSystem::ComputeCacheValidUntil(response.headers, request_time, response_time);
	// TODO(hjiang): Prevent shared reuse of authenticated requests without explicit permission.
	if (HasCacheControlDirective(response.headers, "no-store")) {
		// no-store applies to this response, so only blocks populated by this read are retired.
		response_valid_until = timestamp_t::ninfinity();
	}
	if (HasCacheControlDirective(response.headers, "private")) {
		// Private responses cannot be stored in caches shared across connections.
		response_valid_until = timestamp_t::ninfinity();
	}
	if (VaryProhibitsReuse(response.headers, request_snapshot->Params().extra_headers)) {
		// The cache key does not include request headers, so responses varying on a supplied header cannot be reused.
		response_valid_until = timestamp_t::ninfinity();
	}

	absl::MutexLock guard(cache_policy_lock);
	if (response_valid_until && (!cache_valid_until || *response_valid_until < *cache_valid_until)) {
		cache_valid_until = response_valid_until;
	}
}

std::optional<timestamp_t> HTTPFileHandle::GetCacheValidUntil() const {
	absl::MutexLock guard(cache_policy_lock);
	return cache_valid_until;
}

bool HTTPFileHandle::CanReuseCachedData() const {
	absl::MutexLock guard(cache_policy_lock);
	return !cache_valid_until || Timestamp::GetCurrentTimestamp() < *cache_valid_until;
}

struct HTTPFileInfoParser {
public:
	static optional_idx TryParseContentRange(const HTTPHeaders &headers) {
		if (!headers.HasHeader("Content-Range")) {
			return {};
		}
		const std::string_view content_range = headers.GetHeaderValue("Content-Range");
		auto range_find = content_range.find('/');
		if (range_find == std::string::npos || content_range.size() < range_find + 1) {
			return {};
		}
		const auto range_length = content_range.substr(range_find + 1);
		if (range_length == "*") {
			return {};
		}
		return TryParseLength(range_length);
	}

	static optional_idx TryParseContentLength(const HTTPHeaders &headers) {
		if (!headers.HasHeader("Content-Length")) {
			return {};
		}
		return TryParseLength(headers.GetHeaderValue("Content-Length"));
	}

private:
	static optional_idx TryParseLength(std::string_view input) {
		idx_t length = 0;
		if (fast_float::from_chars_advanced(input.data(), input.data() + input.size(), length,
		                                    fast_float::parse_options {fast_float::chars_format::allow_leading_plus |
		                                                               fast_float::chars_format::skip_white_space})
		        .ec != std::errc {} ||
		    length == DConstants::INVALID_INDEX) {
			return {};
		}
		return length;
	}
};

bool HTTPFileHandle::TryLoadFileInfoWithoutRequest() {
	D_ASSERT(file_state);
	if (auto cached_file = file_state->TryGetCachedFileHandle()) {
		if (!initialized) {
			InitializeFromCacheEntry(cached_file->GetMetadata());
		}
		return true;
	}
	if (initialized || force_full_download) {
		return true;
	}
	if (write_overwrite_mode) {
		length = 0;
		initialized = true;
		return true;
	}
	return false;
}

std::unique_ptr<HTTPResponse> HTTPFileHandle::RequestFileInfo(HTTPFileSystem &hfs, timestamp_t &request_time,
                                                         timestamp_t &response_time) {
	request_time = Timestamp::GetCurrentTimestamp();
	auto response = hfs.HeadRequest(*this, path, {});
	response_time = Timestamp::GetCurrentTimestamp();
	if (response->status == HTTPStatusCode::OK_200) {
		return response;
	}
	if (flags.ReturnNullIfNotExists() && response->status == HTTPStatusCode::NotFound_404) {
		file_not_found = true;
		return nullptr;
	}
	if (flags.OpenForWriting() && response->status == HTTPStatusCode::NotFound_404) {
		if (!flags.CreateFileIfNotExists() && !flags.OverwriteExistingFile()) {
			throw IOException("Unable to open URL \"%s\" for writing: file does not exist and CREATE flag is not set",
			                  path);
		}
		length = 0;
		return nullptr;
	}
	if (flags.OpenForReading() && response->status != HTTPStatusCode::NotFound_404 &&
	    response->status != HTTPStatusCode::MovedPermanently_301) {
		return RetryFileInfoWithRange(hfs, request_time, response_time);
	}
	throw hfs.GetHTTPError(*this, *response, RequestType::HEAD_REQUEST, path);
}

std::unique_ptr<HTTPResponse> HTTPFileHandle::RetryFileInfoWithRange(HTTPFileSystem &hfs, timestamp_t &request_time,
                                                                timestamp_t &response_time) {
	auto config = BuildReadConfig();
	request_time = Timestamp::GetCurrentTimestamp();
	const FileReadTarget probe {nullptr, 2};
	auto response = hfs.GetRangeRequest(*this, path, {}, config, 0, std::span(&probe, 1));
	response_time = Timestamp::GetCurrentTimestamp();
	if (response->status == HTTPStatusCode::PartialContent_206 || response->status == HTTPStatusCode::Accepted_202 ||
	    response->status == HTTPStatusCode::OK_200) {
		return response;
	}
	if (RespondedWithRangeRequestNotSupported(*response) && config.auto_fallback_to_full_download) {
		force_full_download = true;
		return response;
	}
	if (response->HasRequestError()) {
		// The range handler turns error statuses into exceptions, which the request reports as a request error with
		// no status - recover the original error (and its status) instead of reporting HTTP 0
		ErrorData error(response->GetRequestError());
		auto status_entry = error.ExtraInfo().find("status_code");
		if (flags.ReturnNullIfNotExists() && status_entry != error.ExtraInfo().end() && status_entry->second == "404") {
			file_not_found = true;
			return nullptr;
		}
		error.Throw();
	}
	if (flags.ReturnNullIfNotExists() && response->status == HTTPStatusCode::NotFound_404) {
		file_not_found = true;
		return nullptr;
	}
	throw hfs.GetHTTPError(*this, *response, RequestType::GET_REQUEST, path);
}

HTTPMetadataCacheEntry HTTPFileHandle::ReadFileInfo(const HTTPResponse &response, timestamp_t request_time,
                                                    timestamp_t response_time) {
	auto result = GetCacheEntry();
	result.length = 0;
	result.last_modified = timestamp_t(0);
	result.etag.clear();
	auto content_size = HTTPFileInfoParser::TryParseContentRange(response.headers);
	if (!content_size.IsValid()) {
		content_size = HTTPFileInfoParser::TryParseContentLength(response.headers);
	}
	if (content_size.IsValid()) {
		result.length = content_size.GetIndex();
	}
	if (response.headers.HasHeader("Last-Modified")) {
		HTTPFileSystem::TryParseLastModifiedTime(response.headers.GetHeaderValue("Last-Modified"),
		                                         result.last_modified);
	}
	if (response.headers.HasHeader("ETag")) {
		result.etag = response.headers.GetHeaderValue("ETag");
	}
	ApplyCachePolicy(response, request_time, response_time);
	result.cache_valid_until = GetCacheValidUntil();
	result.object_version = ReadObjectVersion(response.headers);
	if (response.headers.HasHeader("Accept-Ranges")) {
		const auto accept_ranges = absl::StripAsciiWhitespace(response.headers.GetHeaderValue("Accept-Ranges"));
		if (absl::EqualsIgnoreCase(accept_ranges, "bytes")) {
			file_state->MarkRangeRequestsSupported();
		}
	}
	return result;
}

void HTTPFileHandle::LoadFileInfo() {
	if (TryLoadFileInfoWithoutRequest()) {
		return;
	}
	auto &hfs = file_system.Cast<HTTPFileSystem>();
	timestamp_t request_time;
	timestamp_t response_time;
	auto response = RequestFileInfo(hfs, request_time, response_time);
	if (response) {
		InitializeFromCacheEntry(ReadFileInfo(*response, request_time, response_time));
	}
}

void HTTPFileHandle::InitializeLogger(FileOpener &opener) {
	auto context = opener.TryGetClientContext();
	if (context) {
		logger = context->logger;
		return;
	}
	auto database = opener.TryGetDatabase();
	if (database) {
		logger = database->GetLogManager().GlobalLoggerReference();
	}
}

void HTTPFileHandle::InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) {
	last_modified = cache_entry.last_modified;
	length = cache_entry.length;
	etag = cache_entry.etag;
	{
		absl::MutexLock guard(cache_policy_lock);
		cache_valid_until = request_session->Capture().snapshot->Params().override_response_cache_policy
		                        ? std::optional<timestamp_t>()
		                        : cache_entry.cache_valid_until;
	}
	object_version = cache_entry.object_version;
	initialized = true;

	// TODO: handle properties
}

HTTPMetadataCacheEntry HTTPFileHandle::GetCacheEntry() const {
	HTTPMetadataCacheEntry result;
	result.length = length;
	result.last_modified = last_modified;
	result.etag = etag;
	result.cache_valid_until = GetCacheValidUntil();
	result.object_version = GetObjectVersion();
	// TODO: handle properties
	return result;
}

void HTTPFileHandle::InitializeRequestState(const OpenFileInfo &file, optional_ptr<FileOpener> opener) {
	auto client_context = FileOpener::TryGetClientContext(opener);
	auto database = FileOpener::TryGetDatabase(opener);
	if (client_context) {
		buffer_allocator = BufferAllocator::Get(*client_context);
	} else {
		buffer_allocator = database ? BufferAllocator::Get(*database) : Allocator::DefaultAllocator();
	}
	auto captured = request_session->Capture();
	auto snapshot_params = captured.snapshot->Params();
	if (database) {
		const auto validation = ExternalFileCacheUtil::GetCacheValidationMode(file, client_context, *database);
		snapshot_params.override_response_cache_policy =
		    snapshot_params.override_response_cache_policy || validation == CacheValidationMode::NO_VALIDATION;
	}
	snapshot_params.state = HTTPState::TryGetState(opener);
	if (!snapshot_params.state) {
		snapshot_params.state = std::make_shared<HTTPState>();
	}
	request_session->TryPublish(captured.snapshot, CreateRequestSnapshot(snapshot_params));
	auto request_snapshot = request_session->Capture().snapshot;
	file_state = request_snapshot->Params().state->GetFileState(path);

	if (opener) {
		InitializeLogger(*opener);
	}
}

bool HTTPFileHandle::TryInitializeRead(HTTPFileSystem &hfs, optional_ptr<HTTPMetadataCache> cache,
                                       bool &should_write_cache) {
	if (!flags.OpenForReading()) {
		return false;
	}
	auto request_snapshot = request_session->Capture().snapshot;
	if (request_snapshot->Params().force_download && !metadata_only) {
		FinalizeReadConfig();
		auto cached_file = hfs.FullDownload(*this, GetReadConfig(), should_write_cache);
		if (cached_file) {
			length = cached_file->GetSize();
		}
		return true;
	}

	if (cache) {
		HTTPMetadataCacheEntry value;
		if (cache->Find(path, value)) {
			InitializeFromCacheEntry(value);
			FinalizeReadConfig();
			return true;
		}
		should_write_cache = true;
	}
	return false;
}

void HTTPFileHandle::InitializeFileInfo(HTTPFileSystem &hfs, optional_ptr<HTTPMetadataCache> cache,
                                        bool should_write_cache) {
	LoadFileInfo();
	if (file_not_found) {
		return;
	}
	FinalizeReadConfig();

	if (flags.OpenForReading() && !metadata_only) {
		auto request_snapshot = request_session->Capture().snapshot;
		const auto has_cache_state = (request_snapshot->Params().state != nullptr) && (length == 0);
		const auto always_download = force_full_download;
		const auto meets_threshold = (length < request_snapshot->Params().force_download_threshold) && (length != 0);
		const auto should_full_download = has_cache_state || meets_threshold || always_download;

		if (should_full_download) {
			// Nothing was read under the ETag of the HEAD, the download is the version this handle reads: servers may
			// answer HEAD and GET with different ETags (content negotiation, compression suffixes, CDNs)
			read_config.etag.clear();
			if (read_config.condition.type == HTTPReadConditionType::ETAG) {
				read_config.condition = HTTPReadCondition();
			}
			length = hfs.FullDownload(*this, GetReadConfig(), should_write_cache)->GetSize();
		}
	}
	const auto length_known = !metadata_only || length != 0;
	if (flags.OpenForReading() && should_write_cache && length_known &&
	    (cache->OverridesResponseCachePolicy() || CanReuseCachedData())) {
		cache->Insert(path, GetCacheEntry());
	}
}

void HTTPFileHandle::Initialize(const OpenFileInfo &file, optional_ptr<FileOpener> opener) {
	auto &hfs = file_system.Cast<HTTPFileSystem>();
	InitializeRequestState(file, opener);
	auto current_cache = TryGetMetadataCache(opener, hfs);
	bool should_write_cache = false;
	if (TryInitializeRead(hfs, current_cache, should_write_cache)) {
		return;
	}
	InitializeFileInfo(hfs, current_cache, should_write_cache);

	// If we're writing to a file, we might as well remove it from the cache
	if (current_cache && flags.OpenForWriting()) {
		current_cache->Erase(path);
	}
}

std::shared_ptr<const HTTPRequestSnapshot> HTTPFileHandle::CreateRequestSnapshot(const HTTPFSParams &params) const {
	return std::make_shared<HTTPRequestSnapshot>(params);
}

HTTPFileHandle::~HTTPFileHandle() {
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
}

void HTTPFileHandle::Close() {
}

std::string HTTPFSUtil::GetName() const {
	return "HTTPFS";
}

} // namespace duckdb
