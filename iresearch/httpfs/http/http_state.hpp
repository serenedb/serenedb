#pragma once

#include "iresearch/httpfs/http/http_metadata_cache.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/file_opener.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/main/client_context_state.hpp"

#include <functional>

namespace duckdb {

class CachedFileHandle;
class CachedFileDownload;
enum class RequestType : uint8_t;

enum class RangeRequestSupport : uint8_t { UNKNOWN, SUPPORTED, NOT_SUPPORTED };

class RangeRequestState {
public:
	class Guard {
	public:
		explicit Guard(RangeRequestState &state_p, bool enabled_p)
		    : state(state_p), support(RangeRequestSupport::SUPPORTED), enabled(enabled_p), owns_probe(false) {
			if (!enabled) {
				return;
			}
			support = state.support.load();
			if (support == RangeRequestSupport::UNKNOWN) {
				absl::MutexLock lock(state.state_mutex);
				auto probed = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
					return !state.probing || state.support.load() != RangeRequestSupport::UNKNOWN;
				};
				state.state_mutex.Await(absl::Condition(&probed));
				support = state.support.load();
				if (support == RangeRequestSupport::UNKNOWN) {
					state.probing = true;
					owns_probe = true;
				}
			}
		}
		Guard(const Guard &) = delete;
		Guard &operator=(const Guard &) = delete;
		Guard(Guard &&other) noexcept
		    : state(other.state), support(other.support), enabled(other.enabled), owns_probe(other.owns_probe) {
			other.owns_probe = false;
		}
		~Guard() {
			if (owns_probe) {
				state.AbortProbe();
			}
		}

	public:
		RangeRequestSupport Support() const {
			return support;
		}
		void MarkSupported() {
			if (enabled && support == RangeRequestSupport::UNKNOWN) {
				state.ResolveProbe(RangeRequestSupport::SUPPORTED);
				support = RangeRequestSupport::SUPPORTED;
				owns_probe = false;
			}
		}
		void MarkNotSupported() {
			if (!enabled) {
				return;
			}
			state.ResolveProbe(RangeRequestSupport::NOT_SUPPORTED);
			support = RangeRequestSupport::NOT_SUPPORTED;
			owns_probe = false;
		}

	private:
		RangeRequestState &state;
		RangeRequestSupport support;
		bool enabled;
		bool owns_probe;
	};

public:
	Guard BeginRequest(bool enabled = true) {
		return Guard(*this, enabled);
	}

private:
	void ResolveProbe(RangeRequestSupport new_support) {
		absl::MutexLock lock(state_mutex);
		support = new_support;
		probing = false;
	}
	void AbortProbe() {
		absl::MutexLock lock(state_mutex);
		if (support.load() == RangeRequestSupport::UNKNOWN) {
			probing = false;
		}
	}

private:
	absl::Mutex state_mutex;
	bool probing ABSL_GUARDED_BY(state_mutex) = false;
	std::atomic<RangeRequestSupport> support = {RangeRequestSupport::UNKNOWN};
};

//! Represents a file that is intended to be fully downloaded, then used in parallel by multiple threads
class CachedFile : public std::enable_shared_from_this<CachedFile> {
	friend class CachedFileHandle;
	friend class CachedFileDownload;

public:
	std::unique_ptr<CachedFileHandle> TryGetHandle();
	std::unique_ptr<CachedFileDownload> StartDownload(irs::TrackedAllocator<> allocator);
	void Invalidate();

private:
	//! Download state and cached data
	mutable absl::Mutex lock;
	std::shared_ptr<class CachedFileData> cached_data ABSL_GUARDED_BY(lock);
	bool downloading ABSL_GUARDED_BY(lock) = false;
};

//! Immutable bytes and metadata published after a full download completes
class CachedFileData {
	friend class CachedFileHandle;

public:
	CachedFileData(AllocatedData data_p, HTTPMetadataCacheEntry metadata_p)
	    : data(std::move(data_p)), metadata(std::move(metadata_p)) {
	}

private:
	AllocatedData data;
	HTTPMetadataCacheEntry metadata;
};

//! Handle to a CachedFile
class CachedFileHandle {
public:
	explicit CachedFileHandle(std::shared_ptr<CachedFileData> file_p);

public:
	const char *GetData() const;
	//! Return the size of the initialized file
	idx_t GetSize() const;
	const HTTPMetadataCacheEntry &GetMetadata() const;

private:
	std::shared_ptr<CachedFileData> file;
};

//! Exclusive handle for populating an uninitialized CachedFile
class CachedFileDownload {
	friend class CachedFile;

private:
	CachedFileDownload(std::shared_ptr<CachedFile> file_p, irs::TrackedAllocator<> allocator_p);

public:
	~CachedFileDownload();

public:
	//! Reserve capacity without changing the number of downloaded bytes
	void Reserve(idx_t capacity);
	//! Append downloaded bytes, growing the allocation as needed
	void Append(const_data_ptr_t data, idx_t length);
	//! Reset bytes written by a prior request attempt
	void Reset();
	//! Indicate the file is fully downloaded and safe for parallel reading
	std::unique_ptr<CachedFileHandle> Finalize(HTTPMetadataCacheEntry metadata);

private:
	void ReserveInternal(idx_t capacity);
	void Abort();

private:
	std::shared_ptr<CachedFile> file;
	irs::TrackedAllocator<> allocator;
	AllocatedData data;
	idx_t capacity = 0;
	idx_t size = 0;
	bool active = true;
};

//! Per-path state shared by all HTTP file handles in a query
class HTTPFileState {
public:
	HTTPFileState() : cached_file(std::make_shared<CachedFile>()) {
	}

public:
	std::unique_ptr<CachedFileHandle> TryGetCachedFileHandle() {
		return cached_file->TryGetHandle();
	}
	std::unique_ptr<CachedFileDownload> StartCachedFileDownload(irs::TrackedAllocator<> allocator) {
		return cached_file->StartDownload(allocator);
	}
	void InvalidateCachedFile() {
		cached_file->Invalidate();
	}
	RangeRequestState::Guard BeginRangeRequest(bool coordinate_requests = true) {
		return range_request_state.BeginRequest(coordinate_requests);
	}
	void MarkRangeRequestsSupported() {
		auto guard = range_request_state.BeginRequest();
		guard.MarkSupported();
	}

private:
	std::shared_ptr<CachedFile> cached_file;
	RangeRequestState range_request_state;
};

struct HTTPStateCounters {
	//! Request counts
	idx_t head_count = 0;
	idx_t get_count = 0;
	idx_t put_count = 0;
	idx_t post_count = 0;
	idx_t delete_count = 0;
	idx_t options_count = 0;
	idx_t patch_count = 0;

	//! Transferred bytes
	idx_t total_bytes_received = 0;
	idx_t total_bytes_sent = 0;
};

class HTTPState : public ClientContextState {
public:
	//! Reset all counters and per-path state
	void Reset();
	//! Record request and transfer statistics
	void RecordRequest(RequestType request_type);
	void RecordBytesReceived(idx_t byte_count);
	void RecordBytesSent(idx_t byte_count);
	HTTPStateCounters GetCounters() const;

	//! Per-path state shared by HTTP file handles
	std::shared_ptr<HTTPFileState> GetFileState(const std::string &path);
	void EraseFileState(const std::string &path);

	//! Helper functions to get the HTTP state
	static std::shared_ptr<HTTPState> TryGetState(ClientContext &context);
	static std::shared_ptr<HTTPState> TryGetState(optional_ptr<FileOpener> opener);

	//! Called by the ClientContext when the current query ends
	void QueryEnd(ClientContext &context) override {
		Reset();
	}
	void WriteProfilingInformation(std::string *out) override;
	bool RunCredentialRefresh(const std::function<bool()> &callback) ABSL_LOCKS_EXCLUDED(credential_refresh_mutex);

private:
	//! Request and transfer statistics
	std::atomic<idx_t> head_count {0};
	std::atomic<idx_t> get_count {0};
	std::atomic<idx_t> put_count {0};
	std::atomic<idx_t> post_count {0};
	std::atomic<idx_t> delete_count {0};
	std::atomic<idx_t> options_count {0};
	std::atomic<idx_t> patch_count {0};
	std::atomic<idx_t> total_bytes_received {0};
	std::atomic<idx_t> total_bytes_sent {0};

private:
	//! Serializes credential provider refreshes after auth failures.
	absl::Mutex credential_refresh_mutex;

	//! Protects the per-path state map
	absl::Mutex file_states_mutex;
	//! Per-path state shared by all file handles in this query
	irs::containers::NodeHashMap<std::string, std::shared_ptr<HTTPFileState>> file_states ABSL_GUARDED_BY(file_states_mutex);
};

} // namespace duckdb
