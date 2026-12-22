//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/standard_buffer_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/atomic.hpp"
#include <map>
#include <absl/synchronization/mutex.h>
#include "iresearch/storage/buffer/block_handle.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include <array>

#include <absl/base/optimization.h>

namespace duckdb {

class BlockCopyStore;
class BlockManager;
class BufferPool;
class TemporaryMemoryManager;
class DatabaseInstance;
class TemporaryDirectoryHandle;
struct EvictionQueue;

//! The BufferManager is in charge of handling memory management for a single database. It cooperatively shares a
//! BufferPool with other BufferManagers, belonging to different databases. It hands out memory buffers that can
//! be used by the database internally, and offers configuration options specific to a database, which need not be
//! shared by the BufferPool, including whether to support swapping temp buffers to disk, and where to swap them to.
class StandardBufferManager : public BufferManager {
	friend class BufferHandle;
	friend class BlockHandle;
	friend class BlockManager;

public:
	StandardBufferManager(DatabaseInstance &db, std::string temp_directory);
	~StandardBufferManager() override;

public:
	static std::unique_ptr<StandardBufferManager> CreateBufferManager(DatabaseInstance &db, std::string temp_directory);

	//! Registers a transient memory buffer.
	std::shared_ptr<BlockHandle> RegisterTransientMemory(const idx_t size, BlockManager &block_manager) final;
	//! Registers an in-memory buffer that cannot be unloaded until it is destroyed.
	//! This buffer can be small (smaller than the block size of the temporary block manager).
	//! Unpin and Pin are NOPs on this block of memory.
	std::shared_ptr<BlockHandle> RegisterSmallMemory(MemoryTag tag, const idx_t size) final;

	idx_t GetUsedMemory() const final;
	idx_t GetMaxMemory() const final;
	idx_t GetUsedSwap() const final;
	optional_idx GetMaxSwap() const final;
	//! Returns the block allocation size for buffer-managed blocks.
	idx_t GetBlockAllocSize() const final;
	//! Returns the block size for buffer-managed blocks.
	idx_t GetBlockSize() const final;
	idx_t GetOperatorMemoryLimit() const final;

	//! Allocate an in-memory buffer with a single pin.
	//! The allocated memory is released when the buffer handle is destroyed.
	DUCKDB_API std::shared_ptr<BlockHandle> AllocateTemporaryMemory(MemoryTag tag, idx_t block_size,
	                                                           bool can_destroy = true) final;
	DUCKDB_API std::shared_ptr<BlockHandle> AllocateMemory(MemoryTag tag, BlockManager *block_manager,
	                                                  bool can_destroy = true) final;
	DUCKDB_API BufferHandle Allocate(MemoryTag tag, idx_t block_size, bool can_destroy = true) final;
	DUCKDB_API BufferHandle Allocate(MemoryTag tag, BlockManager *block_manager, bool can_destroy = true) final;
	DUCKDB_API BufferHandle Allocate(QueryContext context, MemoryTag tag, idx_t block_size,
	                                 bool can_destroy = true) final;
	DUCKDB_API BufferHandle Allocate(QueryContext context, MemoryTag tag, BlockManager *block_manager,
	                                 bool can_destroy = true) final;

	BufferHandle Pin(std::shared_ptr<BlockHandle> &handle) final;
	BufferHandle Pin(const QueryContext &context, std::shared_ptr<BlockHandle> &handle) final;

	void Prefetch(QueryContext context, std::vector<std::shared_ptr<BlockHandle>> &handles) final;
	std::vector<std::unique_ptr<AsyncTask>> CreatePrefetchTasks(QueryContext context,
	                                                  std::vector<std::shared_ptr<BlockHandle>> &handles) final;
	void Unpin(BlockMemory &memory) final;
	std::shared_ptr<BlockHandle> RegisterUnloadedMemory(idx_t block_size, DestroyBufferUpon destroy_buffer_upon,
	                                               const BlockCopyName &copy_name = BlockCopyName()) final;
	BufferHandle LoadClaimed(const QueryContext &context, std::shared_ptr<BlockHandle> &handle) final;
	BlockLoad PrepareLoad(BlockMemory &memory, idx_t block_size) final;
	BufferHandle CompleteLoad(BlockMemory &memory, BlockLoad load) final;
	void Discard(BlockMemory &memory) final;

	//! Set a new memory limit to the buffer manager, throws an exception if the new limit is too low and not enough
	//! blocks can be evicted
	void SetMemoryLimit(idx_t limit = (idx_t)-1) final;
	void SetSwapLimit(optional_idx limit = optional_idx()) final;

	//! Returns information about memory usage
	std::vector<MemoryInformation> GetMemoryUsageInfo() const override;

	BlockManager &GetTemporaryBlockManager() final;

	//! Returns a list of all temporary files
	std::vector<TemporaryFileInformation> GetTemporaryFiles() final;
	std::unique_ptr<TemporaryRunFile> CreateTemporaryRunFile(MemoryTag tag) final;

	const std::string &GetTemporaryDirectory() const final {
		return temporary_directory.path;
	}

	void SetTemporaryDirectory(const std::string &new_dir) final;

	DUCKDB_API Allocator &GetBufferAllocator() final;

	const DatabaseInstance &GetDatabase() const override {
		return db;
	}
	DatabaseInstance &GetDatabase() override {
		return db;
	}

	//! Construct a managed buffer.
	std::unique_ptr<FileBuffer> ConstructManagedBuffer(idx_t size, idx_t block_header_size, std::unique_ptr<FileBuffer> &&source,
	                                              FileBufferType type = FileBufferType::MANAGED_BUFFER) override;

	DUCKDB_API void ReserveMemory(idx_t size) final;
	DUCKDB_API void FreeReservedMemory(idx_t size) final;
	bool HasTemporaryDirectory() const final;

protected:
	//! Helper
	TempBufferPoolReservation EvictBlocksOrThrow(QueryContext context, MemoryTag tag, idx_t memory_delta,
	                                             std::unique_ptr<FileBuffer> *buffer, const char *error_message);

	//! Register an in-memory buffer of arbitrary size, as long as it is >= BLOCK_SIZE. can_destroy signifies whether or
	//! not the buffer can be destroyed instead of evicted,
	//! if true, it will be destroyed,
	//! if false, it will be written to a temporary file so it can be reloaded
	//! If we want to change this, e.g., to immediately destroy the buffer upon unpinning,
	//! we can call BlockHandle::SetDestroyBufferUpon
	//! The resulting buffer will already be allocated, but needs to be pinned in order to be used.
	std::shared_ptr<BlockHandle> RegisterMemory(MemoryTag tag, idx_t block_size, idx_t block_header_size, bool can_destroy,
	                                       QueryContext context = QueryContext());

	//! Pins [block], a block RegisterMemory created, before the buffer pool may evict it
	BufferHandle PinNew(std::shared_ptr<BlockHandle> &block);

	//! Get allocated size for a block
	idx_t GetBlockAllocSize(idx_t block_size) const;

	BufferPool &GetBufferPool() const final;
	TemporaryMemoryManager &GetTemporaryMemoryManager() final;

	//! Write a temporary buffer to disk
	void WriteTemporaryBuffer(QueryContext context, MemoryTag tag, block_id_t block_id, FileBuffer &buffer,
	                          optional_idx used_size) final;
	bool TryWriteTemporaryCopy(QueryContext context, MemoryTag tag, block_id_t block_id, const BlockCopyName &copy_name,
	                           FileBuffer &buffer) final;
	//! The bytes the copies blocks keep may take in temporary files
	idx_t CopyLimit();
	//! Whether the temporary directory is set and the configuration does not disable its file system
	bool TemporaryDirectoryReachable();
	//! Whether blocks may keep copies in the temporary directory: it is reachable, which a copy is never worth failing
	//! a read or an eviction over, and external_file_cache_spill is on
	bool CopiesAllowed();
	//! The copies that have a name, when the temporary directory has any: it is prepared for them on first use
	optional_ptr<BlockCopyStore> FindCopies();
	//! Read a temporary buffer from disk
	std::unique_ptr<FileBuffer> ReadTemporaryBuffer(QueryContext context, MemoryTag tag, BlockHandle &block,
	                                           std::unique_ptr<FileBuffer> buffer = nullptr) final;
	//! Get the path of the temporary buffer
	std::string GetTemporaryPath(block_id_t id);

	void DeleteTemporaryFile(BlockMemory &memory) final;
	void SubtractEvictedData(MemoryTag tag, idx_t size) {
		const auto evicted = evicted_data_per_tag[uint8_t(tag)].fetch_sub(size, std::memory_order_relaxed);
		if (evicted < size) [[unlikely]] {
			ThrowEvictedDataUnderflow(size, evicted);
		}
	}
	[[noreturn, gnu::noinline]] static void ThrowEvictedDataUnderflow(idx_t size, idx_t evicted);

	void RequireTemporaryDirectory();

	const char *InMemoryWarning();

	static data_ptr_t BufferAllocatorAllocate(PrivateAllocatorData *private_data, idx_t size);
	static void BufferAllocatorFree(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t size);
	static data_ptr_t BufferAllocatorRealloc(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t old_size,
	                                         idx_t size);
	//! When the BlockHandle reaches 0 readers, this creates a new FileBuffer for this BlockHandle and
	//! overwrites the data within with garbage. Any readers that do not hold the pin will notice
	void VerifyZeroReaders(BlockLock &l, BlockMemory &memory);

	//! A run of handles with adjacent block ids starting at first_block
	struct PrefetchRun {
		block_id_t first_block;
		std::vector<std::shared_ptr<BlockHandle>> handles;
	};
	//! Computes the contiguous runs of blocks that still need to be loaded, without performing any I/O
	static std::vector<PrefetchRun> RegisterPrefetch(std::vector<std::shared_ptr<BlockHandle>> &handles);
	//! Synchronously executes every run in the plan through BatchRead
	void ExecutePrefetch(QueryContext context, std::vector<PrefetchRun> &plan);
	void BatchRead(QueryContext context, PrefetchRun &run);

protected:
	// These are stored here because temp_directory creation is lazy
	// so we need to store information related to the temporary directory before it's created
	struct TemporaryFileData {
		//! The directory name where temporary files are stored
		std::string path;
		//! Lock for creating the temp handle (marked mutable so 'GetMaxSwap' can be const)
		mutable absl::Mutex lock;
		//! Size of temp file on disk
		std::atomic<idx_t> size_on_disk = {0};
		//! Handle for the temporary directory
		std::unique_ptr<TemporaryDirectoryHandle> handle;
		//! The maximum swap space that can be used
		optional_idx maximum_swap_space = optional_idx();
	};

protected:
	//! The database instance
	DatabaseInstance &db;
	//! The buffer pool
	BufferPool &buffer_pool;
	//! The variables related to temporary file management
	TemporaryFileData temporary_directory;
	//! The temporary id used for managed buffers
	ABSL_CACHELINE_ALIGNED std::atomic<block_id_t> temporary_id;
	//! Allocator associated with the buffer manager, that passes all allocations through this buffer manager
	ABSL_CACHELINE_ALIGNED Allocator buffer_allocator;
	//! Block manager for temp data
	std::unique_ptr<BlockManager> temp_block_manager;
	//! Temporary evicted memory data per tag
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> evicted_data_per_tag {};
	//! Buffers written to and read back from temporary files per tag, since start
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_writes_per_tag {};
	std::array<std::atomic<idx_t>, MEMORY_TAG_COUNT> temporary_reads_per_tag {};
	//! The bytes of the copies without a name that blocks keep in temporary files
	std::atomic<idx_t> copy_bytes {0};
	const uint64_t run_copy_names;
	//! Set once the temporary directory was found without copies that have a name, before it was used
	std::atomic<bool> no_copies {false};
};

} // namespace duckdb
