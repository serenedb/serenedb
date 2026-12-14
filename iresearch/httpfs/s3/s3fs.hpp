#pragma once

#include <chrono>
#include "iresearch/common/file_opener.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/httpfs/http/httpfs.hpp"
#include "iresearch/httpfs/s3/s3_request.hpp"
#include "iresearch/httpfs/s3/s3_settings.hpp"

#include <exception>

#undef RemoveDirectory

namespace duckdb {

class S3FileSystem;
class S3UploadSession;

class S3FileHandle : public HTTPFileHandle {
	friend class S3FileSystem;

private:
	enum class UploadState : uint8_t { ACTIVE, ABORTING, ABORTED };

	class UploadClaim {
		friend class S3FileHandle;

	private:
		UploadClaim(S3FileHandle &handle, optional_ptr<S3UploadSession> session);

	public:
		UploadClaim(UploadClaim &&other) noexcept;
		UploadClaim(const UploadClaim &) = delete;
		UploadClaim &operator=(const UploadClaim &) = delete;
		~UploadClaim();

	public:
		explicit operator bool() const {
			return session != nullptr;
		}

		S3UploadSession &Get() {
			D_ASSERT(session);
			return *session;
		}

	private:
		std::reference_wrapper<S3FileHandle> handle;
		optional_ptr<S3UploadSession> session;
	};

public:
	S3FileHandle(FileSystem &fs, const OpenFileInfo &file, FileOpenFlags flags,
	             std::shared_ptr<HTTPRequestSession> request_session, const S3AuthParams &auth_params_p,
	             const S3UploadConfig &upload_config, std::optional<S3MultipartUploadPolicy> multipart_upload_policy);
	~S3FileHandle() override;

public:
	void Close() override;
	void Initialize(const OpenFileInfo &file, optional_ptr<FileOpener> opener) override;
	void FinalizeUpload();
	void AbortUpload();

protected:
	std::shared_ptr<const HTTPRequestSnapshot> CreateRequestSnapshot(const HTTPFSParams &params) const override;
	HTTPReadConfig BuildReadConfig() const override;
	HTTPObjectVersion ReadObjectVersion(const HTTPHeaders &headers) const override;
	void InitializeFromCacheEntry(const HTTPMetadataCacheEntry &cache_entry) override;
	HTTPMetadataCacheEntry GetCacheEntry() const override;

private:
	void SetRegion(const std::string &region);
	UploadClaim ClaimUpload(bool write);
	void ReleaseUpload();

private:
	//! Immutable object selection; response metadata cannot replace an explicit version
	const HTTPObjectVersion requested_version;

	//! Upload lifetime and concurrent callers
	absl::Mutex upload_lock;
	std::unique_ptr<S3UploadSession> upload_session;
	UploadState upload_state ABSL_GUARDED_BY(upload_lock) = UploadState::ACTIVE;
	idx_t active_upload_calls ABSL_GUARDED_BY(upload_lock) = 0;
};

class S3FileSystem : public HTTPFileSystem {
public:
	explicit S3FileSystem(BufferManager &buffer_manager);

public:
	//! FileSystem overrides.
	std::string GetName() const override;
	std::string GetVersionTag(FileHandle &handle) override;
	bool CanHandleFile(const std::string &fpath) override;
	bool OnDiskFile(FileHandle &handle) override;
	void RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	void RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener = nullptr) override;
	void CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener = nullptr) override;
	void MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener = nullptr) override;
	void CreateDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	bool CreateDirectoryExtended(const std::string &directory, const CreateDirectoryOptions &options,
	                             optional_ptr<FileOpener> opener = nullptr) override;
	void RemoveDirectory(const std::string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	void FileSync(FileHandle &handle) override;
	void AbortFileWrite(FileHandle &handle) override;
	FileWriteMode GetWriteMode(FileHandle &) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void WriteHeld(FileHandle &handle, data_ptr_t buffer, idx_t nr_bytes, idx_t location, uint32_t crc32c,
	               std::unique_ptr<FileWriteHold> hold) override;

	FileExistence TryDirectoryExists(const std::string &directory, optional_ptr<FileOpener> opener = nullptr,
	                                 optional_ptr<ErrorData> error = nullptr) override;

	//! HTTP request overrides.
	std::unique_ptr<HTTPResponse> HeadRequest(FileHandle &handle, const std::string &s3_url, HTTPHeaders header_map) override;
	std::unique_ptr<HTTPResponse> GetRequest(FileHandle &handle, std::string url, HTTPHeaders header_map,
	                                    const HTTPReadConfig &read_config, CachedFileDownload &download) override;
	std::unique_ptr<HTTPResponse> GetRangeRequest(FileHandle &handle, std::string s3_url, HTTPHeaders header_map,
	                                         const HTTPReadConfig &read_config, idx_t file_offset,
	                                         std::span<const FileReadTarget> targets) override;
	S3RequestResult PostRequest(HTTPRequestSession &session, S3RequestOperation operation, const std::string &s3_url,
	                            std::string &buffer_out, const_data_ptr_t buffer_in, idx_t buffer_in_len,
	                            const S3RequestQuery &query = S3RequestQuery(), HTTPHeaders extra_headers = {});
	S3RequestResult PutRequest(HTTPRequestSession &session, S3RequestOperation operation, const std::string &s3_url,
	                           std::span<const HTTPBodyPiece> body, const S3RequestQuery &query = S3RequestQuery(),
	                           HTTPHeaders extra_headers = {});
	S3RequestResult DeleteRequest(HTTPRequestSession &session, S3RequestOperation operation, const std::string &s3_url,
	                              const S3RequestQuery &query);
	std::unique_ptr<HTTPResponse> DeleteRequest(FileHandle &handle, const std::string &s3_url, HTTPHeaders header_map) override;
	HTTPException GetHTTPError(FileHandle &, const HTTPResponse &response, RequestType request_type,
	                           const std::string &url) override;

	//! Database services used by S3 requests and uploads.
	EncryptionUtil &GetEncryptionUtil();
	BufferManager &GetBufferManager();

protected:
	//! FileSystem extension points for S3 reads, open/list/glob.
	void ValidateResponseVersion(HTTPFileHandle &handle, const HTTPReadConfig &read_config,
	                             const HTTPResponse &response) override;
	bool ListFilesExtended(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                       optional_ptr<FileOpener> opener, const ListFilesOptions &options) override;
	bool SupportsListFilesExtended() const override;
	std::unique_ptr<MultiFileList> GlobFilesExtended(const std::string &path, const FileGlobInput &input,
	                                            optional_ptr<FileOpener> opener) override;
	bool SupportsGlobExtended() const override;
	std::unique_ptr<HTTPFileHandle> CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override;

private:
	std::string GetDirectoryPath(const std::string &directory);
	bool ListDirectory(const std::string &directory, const std::function<void(OpenFileInfo &info)> &callback,
	                   optional_ptr<FileOpener> opener, const ListFilesOptions &options, bool markers);
	S3RequestResult RunS3BulkDeleteRequest(HTTPRequestSession &session, const std::string &secret_lookup_url,
	                                       const std::string &body, idx_t key_count, std::string &result);
	void WriteAt(FileHandle &handle, const_data_ptr_t data, idx_t size, idx_t location, uint32_t crc32c,
	             std::unique_ptr<FileWriteHold> hold);

	//! Database-owned buffer manager.
	BufferManager &buffer_manager;
};
} // namespace duckdb
