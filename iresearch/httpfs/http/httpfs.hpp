#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/file_system.hpp"
#include <optional>
#include "iresearch/httpfs/http/http_state.hpp"
#include <utility>
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/httpfs/http/http_metadata_cache.hpp"
#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/httpfs/http/http_request_session.hpp"

#include <functional>

namespace duckdb {

enum class HTTPReadConditionType : uint8_t { NONE, ETAG, GCS_GENERATION_MATCH };

struct HTTPReadCondition {
	HTTPReadConditionType type = HTTPReadConditionType::NONE;
	std::string value;
};

struct HTTPReadConfig {
	//! Selected object version, independent of live-object preconditions
	HTTPObjectVersion object_version;
	HTTPReadCondition condition;
	std::string etag;
	bool validate_etag = false;
	bool auto_fallback_to_full_download = false;
	//! Told of the targets a range response fills, as its bytes arrive
	optional_ptr<FileReadProgress> progress;
};

class RangeRequestNotSupportedException {
public:
	//! Use Throw because DuckDB cannot catch this type when it is thrown directly
	explicit RangeRequestNotSupportedException() = delete;

public:
	static void Throw();

public:
	static constexpr ExceptionType TYPE = ExceptionType::HTTP;
	static constexpr const char *MESSAGE =
	    "Content-Length from server mismatches requested range, server may not support range requests. You can try to "
	    "resolve this by enabling `SET force_download=true`";
};

class HTTPFileSystem;
class S3FileSystem;

class HTTPFileHandle : public FileHandle {
	friend class HTTPFileSystem;
	friend class S3FileSystem;

public:
	HTTPFileHandle(FileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
	               std::shared_ptr<HTTPRequestSession> request_session, HTTPObjectVersion object_version = {});
	~HTTPFileHandle() override;

public:
	//! Two-phase construction allows subclasses to customize setup
	virtual void Initialize(const OpenFileInfo &file, optional_ptr<FileOpener> opener);
	const HTTPReadConfig &GetReadConfig() const;
	const HTTPObjectVersion &GetObjectVersion() const;

	//! Record a completed range request in the network throughput estimate
	void RecordNetworkSample(double total_seconds, idx_t bytes, bool sample_has_ttfb, double ttfb_seconds)
	    ABSL_LOCKS_EXCLUDED(network_estimator_lock);
	//! Expose the network estimate to the prefetch cost model
	bool GetNetworkThroughputEstimate(NetworkThroughputEstimate &result) ABSL_LOCKS_EXCLUDED(network_estimator_lock);
	void ApplyCachePolicy(const HTTPResponse &response, timestamp_t request_time, timestamp_t response_time)
	    ABSL_LOCKS_EXCLUDED(cache_policy_lock);
	std::optional<timestamp_t> GetCacheValidUntil() const ABSL_LOCKS_EXCLUDED(cache_policy_lock);
	bool CanReuseCachedData() const ABSL_LOCKS_EXCLUDED(cache_policy_lock);
	void Close() override;

protected:
	virtual std::shared_ptr<const HTTPRequestSnapshot> CreateRequestSnapshot(const HTTPFSParams &params) const;
	virtual HTTPReadConfig BuildReadConfig() const;
	virtual HTTPObjectVersion ReadObjectVersion(const HTTPHeaders &headers) const;
	//! Perform a HEAD request to get the file info (if not yet loaded)
	void LoadFileInfo();
	void InitializeLogger(FileOpener &opener);

	virtual void InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) ABSL_LOCKS_EXCLUDED(cache_policy_lock);
	virtual HTTPMetadataCacheEntry GetCacheEntry() const;

private:
	void FinalizeReadConfig();
	bool TryLoadFileInfoWithoutRequest();
	std::unique_ptr<HTTPResponse> RequestFileInfo(HTTPFileSystem &file_system, timestamp_t &request_time,
	                                         timestamp_t &response_time);
	std::unique_ptr<HTTPResponse> RetryFileInfoWithRange(HTTPFileSystem &file_system, timestamp_t &request_time,
	                                                timestamp_t &response_time);
	HTTPMetadataCacheEntry ReadFileInfo(const HTTPResponse &response, timestamp_t request_time,
	                                    timestamp_t response_time);
	void InitializeRequestState(const OpenFileInfo &file, optional_ptr<FileOpener> opener);
	bool TryInitializeRead(HTTPFileSystem &file_system, optional_ptr<HTTPMetadataCache> cache,
	                       bool &should_write_cache);
	void InitializeFileInfo(HTTPFileSystem &file_system, optional_ptr<HTTPMetadataCache> cache,
	                        bool should_write_cache);

	mutable absl::Mutex cache_policy_lock;
	//! Freshness deadline (exclusive) derived from HTTP caching headers (Cache-Control/Expires).
	//! Unset means no freshness information; positive/negative infinity mean always valid/invalid.
	//! Used to bound how long cached file data may be served.
	std::optional<timestamp_t> cache_valid_until ABSL_GUARDED_BY(cache_policy_lock);

public:
	std::shared_ptr<HTTPRequestSession> request_session;

	//! File metadata
	FileOpenFlags flags;
	idx_t length;
	timestamp_t last_modified;
	std::string etag;
	bool force_full_download;
	bool initialized = false;
	bool auto_fallback_to_full_file_download = true;
	bool write_overwrite_mode = false;
	bool metadata_only = false;
	//! Set when opened with FILE_FLAGS_NULL_IF_NOT_EXISTS and the server answered 404
	bool file_not_found = false;

	//! Per-path state shared by all handles in this query
	std::shared_ptr<HTTPFileState> file_state;
	std::optional<irs::TrackedAllocator<>> buffer_allocator;

private:
	//! Sequential read/write position
	mutable absl::Mutex cursor_mutex;
	idx_t file_offset ABSL_GUARDED_BY(cursor_mutex);

	//! Captured metadata and finalized read state
	HTTPObjectVersion object_version;
	HTTPReadConfig read_config;
	bool read_config_initialized = false;

	//! Network throughput estimate
	mutable absl::Mutex network_estimator_lock;
	double tp_latency_seconds ABSL_GUARDED_BY(network_estimator_lock) = 0;
	double tp_bandwidth_bps ABSL_GUARDED_BY(network_estimator_lock) = 0;
	idx_t tp_sample_count ABSL_GUARDED_BY(network_estimator_lock) = 0;
	static constexpr idx_t MIN_BANDWIDTH_SAMPLE_BYTES = 1 << 16;
};

class HTTPFileSystem : public FileSystem {
public:
	static bool TryParseLastModifiedTime(const std::string &timestamp, timestamp_t &result);
	//! Compute the freshness deadline (exclusive) from HTTP caching headers (RFC 9111): Cache-Control max-age,
	//! falling back to Expires relative to Date (or receipt time when Date is absent), adjusted by the response's age.
	//! Unset if no freshness lifetime is provided.
	static std::optional<timestamp_t> ComputeCacheValidUntil(const HTTPHeaders &headers, timestamp_t request_time,
	                                                    timestamp_t response_time);

	//! FileSystem overrides.
	std::vector<OpenFileInfo> Glob(const std::string &path, FileOpener *opener = nullptr) override;

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void ReadScattered(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location) override;
	void ReadStreamed(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
	                  FileReadProgress &progress) override;
	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	void FileSync(FileHandle &handle) override;
	int64_t GetFileSize(FileHandle &handle) override;
	timestamp_t GetLastModifiedTime(FileHandle &handle) override;
	std::string GetVersionTag(FileHandle &handle) override;
	std::optional<timestamp_t> GetCacheValidUntil(FileHandle &handle) override;
	FileMetadata Stats(FileHandle &handle) override;
	FileExistence TryFileExists(const std::string &filename, optional_ptr<FileOpener> opener,
	                            optional_ptr<ErrorData> error) override;
	void Seek(FileHandle &handle, idx_t location) override;
	idx_t SeekPosition(FileHandle &handle) override;
	bool CanHandleFile(const std::string &fpath) override;
	bool CanSeek() override;
	bool OnDiskFile(FileHandle &handle) override;
	bool TryGetNetworkThroughput(FileHandle &handle, NetworkThroughputEstimate &result) override;
	bool IsPipe(const std::string &filename, optional_ptr<FileOpener> opener) override;
	std::string GetName() const override;
	std::string PathSeparator(const std::string &path) override;

	optional_ptr<HTTPMetadataCache> GetGlobalCache();
	virtual HTTPException GetHTTPError(FileHandle &, const HTTPResponse &response, RequestType request_type,
	                                   const std::string &url);

	//! HTTP request overrides
	virtual std::unique_ptr<HTTPResponse> HeadRequest(FileHandle &handle, const std::string &url, HTTPHeaders header_map);
	//! GET exactly the bytes [targets] take from the URL, into them in order; a target without data skips its bytes
	virtual std::unique_ptr<HTTPResponse> GetRangeRequest(FileHandle &handle, std::string url, HTTPHeaders header_map,
	                                                 const HTTPReadConfig &read_config, idx_t file_offset,
	                                                 std::span<const FileReadTarget> targets);
	//! GET the complete file without a range
	virtual std::unique_ptr<HTTPResponse> GetRequest(FileHandle &handle, std::string url, HTTPHeaders header_map,
	                                            const HTTPReadConfig &read_config, CachedFileDownload &download);
	virtual std::unique_ptr<HTTPResponse> DeleteRequest(FileHandle &handle, const std::string &url, HTTPHeaders header_map);
	//! Fully download a file, or wait for an in-progress download of the same path
	std::unique_ptr<CachedFileHandle> FullDownload(HTTPFileHandle &handle, const HTTPReadConfig &read_config,
	                                          bool &should_write_cache);

protected:
	using HTTPSendCallback = std::function<std::unique_ptr<HTTPResponse>(BaseRequest &)>;
	using HTTPErrorCallback = std::function<HTTPException(const HTTPResponse &)>;

	//! FileSystem extension points used by HTTP handle setup.
	std::unique_ptr<FileHandle> OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override;
	bool SupportsOpenFileExtended() const override;
	virtual std::unique_ptr<HTTPFileHandle> CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
	                                                optional_ptr<FileOpener> opener);

	//! Internal read helpers.
	bool TryRangeRequest(FileHandle &handle, const std::string &url, const HTTPHeaders &header_map,
	                     const HTTPReadConfig &read_config, idx_t file_offset, std::span<const FileReadTarget> targets);
	bool ReadAt(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
	            const HTTPReadConfig &read_config);
	void ReadAtWithFallback(FileHandle &handle, std::span<const FileReadTarget> targets, idx_t location,
	                        const HTTPReadConfig &read_config);

	//! Shared request runners used by subclasses with custom request setup
	static std::unique_ptr<HTTPResponse> RunHeadRequest(const std::string &url, const HTTPHeaders &header_map,
	                                               HTTPFSParams &http_params, const HTTPSendCallback &send_request);
	static std::unique_ptr<HTTPResponse> RunDeleteRequest(const std::string &url, const HTTPHeaders &header_map,
	                                                 HTTPFSParams &http_params, const HTTPSendCallback &send_request);
	static std::unique_ptr<HTTPResponse> RunPostRequest(const std::string &url, const HTTPHeaders &header_map,
	                                               HTTPFSParams &http_params, std::string &result,
	                                               const_data_ptr_t buffer_in, idx_t buffer_in_len,
	                                               const HTTPSendCallback &send_request);
	static std::unique_ptr<HTTPResponse> RunPutRequest(const std::string &url, const HTTPHeaders &header_map,
	                                              HTTPFSParams &http_params, std::span<const HTTPBodyPiece> body,
	                                              const std::string &content_type, const HTTPSendCallback &send_request);
	std::unique_ptr<HTTPResponse> RunGetRequest(HTTPFileHandle &handle, const std::string &url, const HTTPHeaders &header_map,
	                                       HTTPFSParams &http_params, const HTTPReadConfig &read_config,
	                                       CachedFileDownload &download, const HTTPErrorCallback &get_error,
	                                       const HTTPSendCallback &send_request);
	std::unique_ptr<HTTPResponse> RunGetRangeRequest(HTTPFileHandle &handle, const std::string &url,
	                                            const HTTPHeaders &header_map, HTTPFSParams &http_params,
	                                            const HTTPReadConfig &read_config, idx_t file_offset,
	                                            std::span<const FileReadTarget> targets,
	                                            const HTTPErrorCallback &get_error,
	                                            const HTTPSendCallback &send_request);

	//! Read consistency validation and stale metadata invalidation
	virtual void ValidateResponseVersion(HTTPFileHandle &handle, const HTTPReadConfig &read_config,
	                                     const HTTPResponse &response);
	void EraseGlobalCacheEntry(const std::string &path) ABSL_LOCKS_EXCLUDED(global_cache_lock);

private:
	void ValidateCachedFile(HTTPFileHandle &handle, const HTTPReadConfig &read_config, const CachedFileHandle &cached);
	void ThrowIfReadConditionFailed(HTTPFileHandle &handle, const HTTPReadConfig &read_config,
	                                const HTTPResponse &response);

private:
	//! Global metadata cache
	mutable absl::Mutex global_cache_lock;
	std::unique_ptr<HTTPMetadataCache> global_metadata_cache ABSL_GUARDED_BY(global_cache_lock);
};

} // namespace duckdb
