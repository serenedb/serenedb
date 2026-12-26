//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/external_file_cache/caching_file_system.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/file_open_flags.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/file_system.hpp"
#include <absl/base/call_once.h>
#include <absl/synchronization/mutex.h>
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/query_context.hpp"
#include <memory>
#include "iresearch/common/winapi.hpp"
#include "iresearch/storage/external_file_cache/cache_validation.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"
#include "iresearch/storage/external_file_cache/file_buffer_handle_group.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;
class CachingFileSystem;
class MappedRowSource;

struct ReadThroughputEstimator {
	//! Record a timed read.
	void AddSample(double seconds, idx_t bytes);
	//! Try to produce an estimate. Needs reads of at least two different sizes to separate latency from bandwidth.
	bool TryEstimate(NetworkThroughputEstimate &result) const;

private:
	mutable absl::Mutex lock;
	idx_t sample_count = 0;
	double sum_bytes = 0;
	double sum_seconds = 0;
	//! sum of bytes squared
	double sum_bytes_sq = 0;
	//! sum of bytes times seconds
	double sum_bytes_seconds = 0;
};

struct CachingFileHandle {
public:
	DUCKDB_API CachingFileHandle(QueryContext context, CachingFileSystem &caching_file_system, const OpenFileInfo &path,
	                             FileOpenFlags flags, optional_ptr<FileOpener> opener);
	DUCKDB_API ~CachingFileHandle();

public:
	//! Get shared ownership of the underlying FileHandle
	DUCKDB_API std::shared_ptr<FileHandle> GetFileHandle();
	//! Read [nr_bytes] bytes at the requested [location].
	//! Returns a buffer handle group that keeps the data pinned in memory.
	DUCKDB_API FileBufferHandleGroup Read(idx_t nr_bytes, idx_t location);
	DUCKDB_API int64_t ReadSequential(void *buffer, idx_t nr_bytes);
	DUCKDB_API std::optional<FileBufferHandleGroup> TryReadResident(idx_t nr_bytes, idx_t location);
	DUCKDB_API bool ReadAhead(idx_t nr_bytes, idx_t location);
	DUCKDB_API bool CacheAllowed() const;
	bool IsAnonymousInput() const {
		return anonymous_input;
	}
	DatabaseInstance &GetDatabase() const {
		return db;
	}
	//! Get some properties of the file
	DUCKDB_API std::string GetPath() const;
	DUCKDB_API idx_t GetFileSize();
	DUCKDB_API timestamp_t GetLastModifiedTime();
	DUCKDB_API std::string GetVersionTag();
	DUCKDB_API const CacheValidationInfo &GetValidationInfo() const;
	DUCKDB_API bool Validate() const;
	DUCKDB_API bool CanSeek();
	DUCKDB_API bool IsRemoteFile() const;
	DUCKDB_API bool OnDiskFile();
	DUCKDB_API bool TryGetNetworkThroughput(NetworkThroughputEstimate &result);
	DUCKDB_API idx_t SeekPosition();
	DUCKDB_API void Seek(idx_t location);

private:
	//! Remove the 'force_full_download' option from the file handle if present, and return whether it was present
	bool StripForceFullDownloadIfPresent();
	//! The external file cache's view of the file, registered on first use; null when reads must not use the cache
	std::shared_ptr<InputFile> GetInputFile();
	FileBufferHandleGroup ReadUncached(idx_t nr_bytes, idx_t location);
	FileBufferHandleGroup ReadMapped(idx_t nr_bytes, idx_t location);
	FileBufferHandleGroup PinMapped(idx_t nr_bytes, idx_t location);
	void Map();
	//! Record a timed read of a local file into the throughput estimate
	void RecordReadThroughput(double total_seconds, idx_t bytes);

private:
	QueryContext context;
	//! The client file system (copied, as the caching file system can be destroyed before the handle)
	FileSystem &file_system;
	//! The DatabaseInstance
	DatabaseInstance &db;
	//! For opening the file (possibly with extra info)
	OpenFileInfo path;
	//! Flags used to open the file
	FileOpenFlags flags;
	bool cache_raw_bytes = true;
	bool anonymous_input = false;
	//! File opener, which contains file open context.
	optional_ptr<FileOpener> opener;
	//! Cache validation mode for this file
	CacheValidationMode validate;

	//! The metadata of the file: from the cache when it knew the file at the open, otherwise from opening it
	ExternalFileCacheFileInfo info;
	absl::Mutex file_handle_mutex;
	//! File handle for the internal filesystem.
	std::shared_ptr<FileHandle> file_handle ABSL_GUARDED_BY(file_handle_mutex);
	//! The freshness deadline of the metadata, which the responses to this handle's reads tighten
	std::optional<timestamp_t> cache_valid_until ABSL_GUARDED_BY(file_handle_mutex);
	std::shared_ptr<InputFile> cached_file ABSL_GUARDED_BY(file_handle_mutex);

	//! Current position (if non-seeking reads)
	idx_t position;
	absl::once_flag mapped;
	std::shared_ptr<MappedRowSource> rows;

	//! Throughput fitted from this handle's own uncached reads, used for local files (remote files measure their
	//! own).
	ReadThroughputEstimator throughput_estimator;
};

class CachingFileSystem {
private:
	friend struct CachingFileHandle;

public:
	// Notice, the provided [file_system] should be a raw, non-caching filesystem.
	DUCKDB_API CachingFileSystem(FileSystem &file_system, DatabaseInstance &db);
	DUCKDB_API ~CachingFileSystem();

public:
	DUCKDB_API static CachingFileSystem Get(ClientContext &context);

	DUCKDB_API std::unique_ptr<CachingFileHandle> OpenFile(const OpenFileInfo &path, const FileOpenFlags &flags,
	                                                  optional_ptr<FileOpener> opener = nullptr);
	DUCKDB_API std::unique_ptr<CachingFileHandle> OpenFile(QueryContext context, const OpenFileInfo &path,
	                                                  const FileOpenFlags &flags,
	                                                  optional_ptr<FileOpener> opener = nullptr);
	//! Whether reads of [path] go through the external file cache: remote files, and local ones when
	//! cache_local_files is set
	static bool ShouldCacheFile(DatabaseInstance &db, const std::string &path);

private:
	//! The Client FileSystem (needs to be client-specific so we can do, e.g., HTTPFS profiling)
	FileSystem &file_system;
	//! The DatabaseInstance.
	DatabaseInstance &db;
};

} // namespace duckdb
