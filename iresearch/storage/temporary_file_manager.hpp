//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/temporary_file_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/allocator.hpp"
#include <array>
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/enum_class_hash.hpp"
#include "iresearch/common/file_system.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/common/checked_integer.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

class BlockCopyStore;
class TemporaryFileManager;

//===--------------------------------------------------------------------===//
// TemporaryBufferSize
//===--------------------------------------------------------------------===//
static constexpr uint64_t TEMPORARY_BUFFER_SIZE_GRANULARITY = 32ULL * 1024ULL;

enum class TemporaryBufferSize : uint64_t {
	INVALID = 0,
	S32K = 32768,
	S64K = 65536,
	S96K = 98304,
	S128K = 131072,
	S160K = 163840,
	S192K = 196608,
	S224K = 229376,
	DEFAULT = DEFAULT_BLOCK_ALLOC_SIZE,
};

//! The instance a temporary file belongs to: the process that created it, and which
//! DatabaseInstance within that process.
struct TemporaryFileOwner {
	int64_t pid = 0;
	idx_t instance = 0;

	bool operator==(const TemporaryFileOwner &other) const {
		return pid == other.pid && instance == other.instance;
	}
};

DUCKDB_API std::string TemporaryFilePrefix(std::string_view file_prefix, const TemporaryFileOwner &owner);
//! An empty file that exists for as long as an instance uses the directory. Creating it exclusively
//! is what claims an id; no file of an instance's own is proof, since every one of them can be
//! deleted again while the instance is still live and about to write more.
DUCKDB_API std::string TemporaryOwnerMarkerName(std::string_view file_prefix, const TemporaryFileOwner &owner);
//! Extracts the owner, if the name carries one. Names from a version that did not name files after
//! their owner do not, and are left alone: a running instance of that version may still own them.
DUCKDB_API bool TryParseTemporaryFileOwner(const std::string &file_prefix, const std::string &file_name,
                                           TemporaryFileOwner &owner);

//===--------------------------------------------------------------------===//
// TemporaryFileIdentifier/TemporaryFileIndex
//===--------------------------------------------------------------------===//
struct TemporaryFileIdentifier {
public:
	TemporaryFileIdentifier();
	TemporaryFileIdentifier(TemporaryBufferSize size, idx_t file_index);

public:
	//! Whether this temporary file identifier is valid (fields have been set)
	bool IsValid() const;

public:
	//! The size of the buffers within the temp file
	TemporaryBufferSize size;
	//! The index of the temp file
	optional_idx file_index;
};

struct TemporaryFileIndex {
public:
	TemporaryFileIndex();
	TemporaryFileIndex(TemporaryFileIdentifier identifier, idx_t block_index, idx_t block_header_size,
	                   FileBufferType buffer_type, idx_t alloc_size);

public:
	//! Whether this temporary file index is valid (fields have been set)
	bool IsValid() const;

public:
	//! The identifier for the temporary file
	TemporaryFileIdentifier identifier;
	//! The block index within the temporary file
	optional_idx block_index;
	//! The block header size
	optional_idx block_header_size;
	//! The buffer type
	FileBufferType buffer_type = FileBufferType::MANAGED_BUFFER;
	//! The allocation size of the buffer
	idx_t alloc_size = DEFAULT_BLOCK_ALLOC_SIZE;
	idx_t stored_size = DEFAULT_BLOCK_ALLOC_SIZE;
	idx_t written_size = DEFAULT_BLOCK_ALLOC_SIZE;
};

//===--------------------------------------------------------------------===//
// BlockIndexManager
//===--------------------------------------------------------------------===//
struct BlockIndexManager {
public:
	BlockIndexManager();
	explicit BlockIndexManager(TemporaryFileManager &manager);

public:
	//! Obtains a new block index from the index manager
	idx_t GetNewBlockIndex(TemporaryBufferSize size);
	//! Removes an index from the block manager (returns true if the max_index has been altered)
	bool RemoveIndex(idx_t index, TemporaryBufferSize size);
	//! Get the maximum block index
	idx_t GetMaxIndex() const;
	//! Whether there are free blocks available within the file
	bool HasFreeBlocks() const;

private:
	//! Get/set max block index
	idx_t GetNewBlockIndexInternal(TemporaryBufferSize size);
	void SetMaxIndex(idx_t new_index, TemporaryBufferSize size);

private:
	//! The maximum block index
	idx_t max_index;
	//! Free indexes within the file
	std::set<idx_t> free_indexes;
	//! Used indexes within the file
	std::set<idx_t> indexes_in_use;
	//! The TemporaryFileManager that "owns" this BlockIndexManager
	optional_ptr<TemporaryFileManager> manager;
};

//===--------------------------------------------------------------------===//
// TemporaryFileHandle
//===--------------------------------------------------------------------===//
class TemporaryFileHandle {
	constexpr static idx_t MAX_ALLOWED_INDEX_BASE = 4000;

public:
	TemporaryFileHandle(TemporaryFileManager &manager, TemporaryFileIdentifier identifier, idx_t temp_file_count);
	~TemporaryFileHandle();

public:
	struct TemporaryFileLock {
	public:
		explicit TemporaryFileLock(absl::Mutex &mutex);

	public:
		absl::MutexLock lock;
	};

public:
	//! Try to get an index of where to write in this file. Returns an invalid index if full
	TemporaryFileIndex TryGetBlockIndex(idx_t block_header_size, FileBufferType buffer_type, idx_t alloc_size);
	//! Remove block index from this TemporaryFileHandle
	void EraseBlockIndex(block_id_t block_index);

	//! Read/Write temporary buffers at given positions in this file (potentially compressed)
	std::unique_ptr<FileBuffer> ReadTemporaryBuffer(QueryContext context, const TemporaryFileIndex &index_in_file,
	                                           std::unique_ptr<FileBuffer> buffer) const;
	void WriteTemporaryBuffer(QueryContext context, FileBuffer &buffer, const TemporaryFileIndex &index,
	                          AllocatedData &compressed_buffer) const;

	//! Deletes the file if there are no more blocks
	bool DeleteIfEmpty();
	//! Get information about this temporary file
	TemporaryFileInformation GetTemporaryFile();

private:
	//! Create temporary file if it did not exist yet
	void CreateFileIfNotExists(TemporaryFileLock &);
	//! Remove block index from this file
	void RemoveTempBlockIndex(TemporaryFileLock &, idx_t index);
	//! Get the position of a block in the file
	idx_t GetPositionInFile(idx_t index) const;

private:
	//! Reference to the DB instance
	DatabaseInstance &db;
	//! The identifier (size/file index) of this TemporaryFileHandle
	const TemporaryFileIdentifier identifier;
	//! The maximum allowed index
	const idx_t max_allowed_index;
	//! File path/handle
	const std::string path;
	std::unique_ptr<FileHandle> handle;
	//! Lock for concurrent access and block index manager
	absl::Mutex file_lock;
	BlockIndexManager index_manager;
};

//===--------------------------------------------------------------------===//
// TemporaryFileMap
//===--------------------------------------------------------------------===//
class TemporaryFileMap {
private:
	template <class T>
	using temporary_buffer_size_map_t = irs::containers::NodeHashMap<TemporaryBufferSize, T, EnumClassHash>;
	using temporary_file_map_t = irs::containers::NodeHashMap<idx_t, std::unique_ptr<TemporaryFileHandle>>;

public:
	explicit TemporaryFileMap(TemporaryFileManager &manager);
	void Clear();

public:
	//! Gets the map for the given size
	temporary_file_map_t &GetMapForSize(TemporaryBufferSize size);

	//! Get/create/erase a TemporaryFileHandle for a size/index
	optional_ptr<TemporaryFileHandle> GetFile(const TemporaryFileIdentifier &identifier);
	TemporaryFileHandle &CreateFile(const TemporaryFileIdentifier &identifier);
	void EraseFile(const TemporaryFileIdentifier &identifier);

private:
	TemporaryFileManager &manager;
	temporary_buffer_size_map_t<temporary_file_map_t> files;
};

//===--------------------------------------------------------------------===//
// TemporaryFileCompressionLevel/TemporaryFileCompressionAdaptivity
//===--------------------------------------------------------------------===//
enum class TemporaryCompressionLevel : int {
	ZSTD_MINUS_FIVE = -5,
	ZSTD_MINUS_THREE = -3,
	ZSTD_MINUS_ONE = -1,
	UNCOMPRESSED = 0,
	ZSTD_ONE = 1,
	ZSTD_THREE = 3,
	ZSTD_FIVE = 5,
};

class TemporaryFileCompressionAdaptivity {
public:
	TemporaryFileCompressionAdaptivity();

public:
	//! Get the compression level to use based on current write times
	TemporaryCompressionLevel GetCompressionLevel();
	//! Update write time for given compression level
	void Update(TemporaryCompressionLevel level, const TimePoint &time_before);

private:
	//! Convert from level to index into write time array and back
	static TemporaryCompressionLevel IndexToLevel(idx_t index);
	static idx_t LevelToIndex(TemporaryCompressionLevel level);
	//! Min/max compression levels
	static TemporaryCompressionLevel MinimumCompressionLevel();
	static TemporaryCompressionLevel MaximumCompressionLevel();

private:
	//! The value to initialize the atomic write counters to
	static constexpr int64_t INITIAL_NS = 50000;
	//! How many compression levels we adapt between
	static constexpr idx_t LEVELS = 6;
	//! Bias towards compressed writes: we only choose uncompressed if it is more than 2x faster than compressed
	static constexpr double DURATION_RATIO_THRESHOLD = 2.0;
	//! Probability to deviate from the current best write behavior (1 in 20)
	static constexpr double COMPRESSION_DEVIATION = 0.5;
	//! Weight to use for moving weighted average
	static constexpr int64_t WEIGHT = 16;

	//! Random engine to (sometimes) randomize compression
	RandomEngine random_engine;
	//! Duration of the last uncompressed write
	int64_t last_uncompressed_write_ns;
	//! Duration of the last compressed writes
	int64_t last_compressed_writes_ns[LEVELS];
};

//===--------------------------------------------------------------------===//
// TemporaryFileManager
//===--------------------------------------------------------------------===//
class TemporaryFileManager {
	friend struct BlockIndexManager;
	friend class TemporaryFileHandle;

public:
	TemporaryFileManager(DatabaseInstance &db, const std::string &temp_directory_p, std::atomic<idx_t> &size_on_disk,
	                     std::string file_prefix);
	~TemporaryFileManager();

private:
	struct CompressionResult {
		TemporaryBufferSize size;
		TemporaryCompressionLevel level;
		idx_t compressed_size;
	};

public:
	struct TemporaryFileManagerLock {
	public:
		explicit TemporaryFileManagerLock(absl::Mutex &mutex);

	public:
		absl::MutexLock lock;
	};

	//! Whether [buffer] is written to the grouped files: its size is one of their size classes
	static bool FitsGroupedFiles(const FileBuffer &buffer);
	//! Create/Read/Update/Delete operations for temporary buffers
	idx_t WriteTemporaryBuffer(QueryContext context, block_id_t block_id, FileBuffer &buffer, optional_idx used_size);
	bool HasTemporaryBuffer(block_id_t block_id);
	//! Reads the buffer [id], which stays in the file when [keep]
	std::unique_ptr<FileBuffer> ReadTemporaryBuffer(QueryContext context, block_id_t id,
	                                           std::unique_ptr<FileBuffer> reusable_buffer, idx_t *eviction_size, bool keep);
	idx_t DeleteTemporaryBuffer(block_id_t id);

	std::unique_ptr<TemporaryRunFile>
	CreateRunFile(std::atomic<CheckedInteger<idx_t, InternalException>> &evicted_data);
	void AddRunFile(const TemporaryRunFile &file);
	void RemoveRunFile(const TemporaryRunFile &file);
	TemporaryFileCompressionAdaptivity &GetCompressionAdaptivity();

	//! Get the list of temporary files and their sizes
	std::vector<TemporaryFileInformation> GetTemporaryFiles();

	//! Get/set maximum swap space
	optional_idx GetMaxSwapSpace() const;
	void SetMaxSwapSpace(optional_idx limit);

	//! Get temporary file size
	idx_t GetTotalUsedSpaceInBytes() const;
	//! Register temporary file size growth
	void IncreaseSizeOnDisk(idx_t amount);
	void ReserveSizeOnDisk(idx_t amount);
	//! Register temporary file size decrease
	void DecreaseSizeOnDisk(idx_t amount);
	void SetCopies(optional_ptr<BlockCopyStore> copies);

private:
	//! Compress buffer, write it in compressed_buffer and return the size/level
	CompressionResult CompressBuffer(TemporaryFileCompressionAdaptivity &compression_adaptivity, FileBuffer &buffer,
	                                 idx_t size, AllocatedData &compressed_buffer);

	//! Create file name for given size/index
	std::string CreateTemporaryFileName(const TemporaryFileIdentifier &identifier) const;

	//! Get/erase a temporary block
	TemporaryFileIndex GetTempBlockIndex(TemporaryFileManagerLock &, block_id_t id);
	void EraseUsedBlock(TemporaryFileManagerLock &lock, block_id_t id, TemporaryFileHandle &handle,
	                    TemporaryFileIndex index);

	//! Get/erase a temporary file handle
	optional_ptr<TemporaryFileHandle> GetFileHandle(TemporaryFileManagerLock &,
	                                                const TemporaryFileIdentifier &identifier);
	void EraseFileHandle(TemporaryFileManagerLock &, const TemporaryFileIdentifier &identifier);

private:
	//! Reference to the DB instance
	//! Prefix shared by every file this manager creates
	std::string file_prefix;
	DatabaseInstance &db;
	//! The temporary directory
	std::string temp_directory;
	//! Lock for parallel access
	absl::Mutex manager_lock;
	//! The set of active temporary file handles
	TemporaryFileMap files;
	irs::containers::FlatHashSet<const TemporaryRunFile *> run_files;
	std::atomic<idx_t> next_run_file {0};
	//! Map of block_id -> temporary file position
	irs::containers::NodeHashMap<block_id_t, TemporaryFileIndex> used_blocks;
	//! Map of TemporaryBufferSize -> manager of in-use temporary file indexes
	irs::containers::NodeHashMap<TemporaryBufferSize, BlockIndexManager, EnumClassHash> index_managers;
	//! The size in bytes of the temporary files that are currently alive
	std::atomic<idx_t> &size_on_disk;
	//! The max amount of disk space that can be used
	idx_t max_swap_space;
	optional_ptr<BlockCopyStore> copies;
	//! How many compression adaptivities we have so that threads don't all share the same one
	static constexpr idx_t COMPRESSION_ADAPTIVITIES = 64;
	//! Class that oversees when/how much to compress
	std::array<TemporaryFileCompressionAdaptivity, COMPRESSION_ADAPTIVITIES> compression_adaptivities;
};

class TemporaryRunFile {
public:
	struct Range {
		idx_t offset;
		idx_t stored_size;
		idx_t size;

		bool IsCompressed() const {
			return stored_size != size;
		}
	};

	TemporaryRunFile(DatabaseInstance &db, TemporaryFileManager &manager, std::unique_ptr<FileHandle> handle,
	                 std::atomic<CheckedInteger<idx_t, InternalException>> &evicted_data);
	~TemporaryRunFile();

	Range Append(QueryContext context, data_ptr_t bytes, idx_t size);
	void Read(QueryContext context, const Range &range, data_ptr_t to, AllocatedData &compressed) const;
	void HintRead(const Range &range) const;

	TemporaryFileInformation GetTemporaryFile() const;

private:
	static constexpr idx_t LEAST_SAVED = 8;

	DatabaseInstance &db;
	TemporaryFileManager &manager;
	const std::unique_ptr<FileHandle> handle;
	std::atomic<CheckedInteger<idx_t, InternalException>> &evicted_data;
	std::atomic<idx_t> size {0};
	AllocatedData compressed;
};

//===--------------------------------------------------------------------===//
// TemporaryDirectoryHandle
//===--------------------------------------------------------------------===//
class TemporaryDirectoryHandle {
public:
	TemporaryDirectoryHandle(DatabaseInstance &db, std::string path_p, std::atomic<idx_t> &size_on_disk,
	                         optional_idx max_swap_space);
	~TemporaryDirectoryHandle();

public:
	TemporaryFileManager &GetTempFile() const;
	//! The copies of evicted blocks that have a name, which outlive this handle
	BlockCopyStore &GetCopies() const;
	//! Removes what databases left in the temporary directory [directory]: their temporary files and, unless
	//! [keep_copies], the copies that have a name. For a caller that knows no database uses the directory
	DUCKDB_API static void RemoveLeftovers(DatabaseInstance &db, const std::string &directory, bool keep_copies);

private:
	//! Removes this instance's temporary files and, if it created it, the directory. May throw; the
	//! destructor is what guarantees nothing escapes.
	void CleanupTemporaryDirectory();
	//! Removes files of instances whose process is gone. Never throws.
	void SweepAbandonedInstances();
	//! Files in the directory that belong to this instance.
	std::vector<std::string> ListOwnFiles();
	//! Names this instance after its process, taking an id by creating its marker exclusively.
	//! Sets owner and file_prefix.
	void ClaimOwner();

public:
	//! Prefix every temporary file of this instance carries.
	const std::string &GetFilePrefix() const {
		return file_prefix;
	}

private:
	DatabaseInstance &db;
	std::string temp_directory;
	bool created_directory = false;
	//! Who this instance is in the directory, and the prefix built from it
	TemporaryFileOwner owner;
	std::string file_prefix;
	std::unique_ptr<TemporaryFileManager> temp_file;
	std::unique_ptr<BlockCopyStore> copies;
};

} // namespace duckdb
