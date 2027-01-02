////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <array>
#include <map>
#include <set>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/temporary_compression.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {

class BlockCopyStore;
class TemporaryFileManager;

template<typename Key, typename Value>
using TemporaryIndex =
  std::map<Key, Value, std::less<>,
           irs::TrackedAllocator<std::pair<const Key, Value>>>;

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

struct TemporaryFileOwner {
  int64_t pid = 0;
  idx_t instance = 0;

  bool operator==(const TemporaryFileOwner& other) const = default;
};

std::string TemporaryFilePrefix(std::string_view file_prefix,
                                const TemporaryFileOwner& owner);
//! An empty file that exists for as long as an instance uses the directory.
//! Creating it exclusively is what claims an id; no file of an instance's own
//! is proof, since every one of them can be deleted again while the instance is
//! still live and about to write more.
std::string TemporaryOwnerMarkerName(std::string_view file_prefix,
                                     const TemporaryFileOwner& owner);
//! Extracts the owner, if the name carries one. Names from a version that did
//! not name files after their owner do not, and are left alone: a running
//! instance of that version may still own them.
bool TryParseTemporaryFileOwner(const std::string& file_prefix,
                                const std::string& file_name,
                                TemporaryFileOwner& owner);

//===--------------------------------------------------------------------===//
// TemporaryFileIdentifier/TemporaryFileIndex
//===--------------------------------------------------------------------===//
struct TemporaryFileIdentifier {
 public:
  TemporaryFileIdentifier() : size(TemporaryBufferSize::INVALID) {}
  TemporaryFileIdentifier(TemporaryBufferSize size_p, idx_t file_index_p)
    : size(size_p), file_index(file_index_p) {}

 public:
  //! Whether this temporary file identifier is valid (fields have been set)
  bool IsValid() const {
    return size != TemporaryBufferSize::INVALID && file_index.IsValid();
  }

 public:
  //! The size of the buffers within the temp file
  TemporaryBufferSize size;
  //! The index of the temp file
  optional_idx file_index;
};

struct TemporaryFileIndex {
 public:
  TemporaryFileIndex() {}
  TemporaryFileIndex(TemporaryFileIdentifier identifier, idx_t block_index,
                     idx_t block_header_size, FileBufferType buffer_type,
                     idx_t alloc_size);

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
  TemporaryCompression::Codec codec = TemporaryCompression::Codec::NONE;
};

//===--------------------------------------------------------------------===//
// BlockIndexManager
//===--------------------------------------------------------------------===//
struct BlockIndexManager {
 public:
  BlockIndexManager() : max_index(0), manager(nullptr) {}
  explicit BlockIndexManager(TemporaryFileManager& manager)
    : max_index(0), manager(&manager) {}

 public:
  //! Obtains a new block index from the index manager
  idx_t GetNewBlockIndex(TemporaryBufferSize size);
  //! Removes an index from the block manager (returns true if the max_index has
  //! been altered)
  bool RemoveIndex(idx_t index, TemporaryBufferSize size);
  //! Get the maximum block index
  idx_t GetMaxIndex() const { return max_index; }
  //! Whether there are free blocks available within the file
  bool HasFreeBlocks() const { return !free_indexes.empty(); }

 private:
  void SetMaxIndex(idx_t new_index, TemporaryBufferSize size);

 private:
  //! The maximum block index
  idx_t max_index;
  //! Free indexes within the file
  using Indexes =
    std::set<idx_t, std::less<idx_t>, irs::TrackedAllocator<idx_t>>;
  Indexes free_indexes{BufferPool::Get().GetSpillAllocator()};
  //! Used indexes within the file
  Indexes indexes_in_use{BufferPool::Get().GetSpillAllocator()};
  //! The TemporaryFileManager that "owns" this BlockIndexManager
  optional_ptr<TemporaryFileManager> manager;
};

//===--------------------------------------------------------------------===//
// TemporaryFileHandle
//===--------------------------------------------------------------------===//
class TemporaryFileHandle {
  static constexpr idx_t MAX_ALLOWED_INDEX_BASE = 4000;

 public:
  TemporaryFileHandle(TemporaryFileManager& manager,
                      TemporaryFileIdentifier identifier,
                      idx_t temp_file_count);

 public:
  struct TemporaryFileLock {
   public:
    explicit TemporaryFileLock(absl::Mutex& mutex) : lock(mutex) {}

   public:
    absl::MutexLock lock;
  };

 public:
  //! Try to get an index of where to write in this file. Returns an invalid
  //! index if full
  TemporaryFileIndex TryGetBlockIndex(idx_t block_header_size,
                                      FileBufferType buffer_type,
                                      idx_t alloc_size);
  //! Remove block index from this TemporaryFileHandle
  void EraseBlockIndex(block_id_t block_index);

  //! Read/Write temporary buffers at given positions in this file (potentially
  //! compressed)
  std::unique_ptr<FileBuffer> ReadTemporaryBuffer(
    QueryContext context, const TemporaryFileIndex& index_in_file,
    std::unique_ptr<FileBuffer> buffer) const;
  void WriteTemporaryBuffer(QueryContext context, FileBuffer& buffer,
                            const TemporaryFileIndex& index,
                            AllocatedData& compressed_buffer) const;

  //! Deletes the file if there are no more blocks
  bool DeleteIfEmpty();
  //! Get information about this temporary file
  TemporaryFileInformation GetTemporaryFile();

 private:
  //! Create temporary file if it did not exist yet
  void CreateFileIfNotExists(TemporaryFileLock&);
  //! Remove block index from this file
  void RemoveTempBlockIndex(TemporaryFileLock&, idx_t index);
  //! Get the position of a block in the file
  idx_t GetPositionInFile(const idx_t index) const {
    return index * static_cast<idx_t>(identifier.size);
  }

 private:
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
  template<typename T>
  using temporary_buffer_size_map_t =
    irs::containers::FlatHashMap<TemporaryBufferSize, T>;
  using temporary_file_map_t = TemporaryIndex<idx_t, TemporaryFileHandle>;

 public:
  explicit TemporaryFileMap(TemporaryFileManager& manager_p)
    : manager(manager_p) {}
  void Clear() { files.clear(); }

 public:
  //! Gets the map for the given size
  temporary_file_map_t& GetMapForSize(TemporaryBufferSize size);

  //! Get/create/erase a TemporaryFileHandle for a size/index
  optional_ptr<TemporaryFileHandle> GetFile(
    const TemporaryFileIdentifier& identifier);
  TemporaryFileHandle& CreateFile(const TemporaryFileIdentifier& identifier);
  void EraseFile(const TemporaryFileIdentifier& identifier);

 private:
  TemporaryFileManager& manager;
  temporary_buffer_size_map_t<temporary_file_map_t> files;
};

//===--------------------------------------------------------------------===//
// TemporaryFileManager
//===--------------------------------------------------------------------===//
class TemporaryFileManager {
  friend struct BlockIndexManager;
  friend class TemporaryFileHandle;
  friend class TemporaryRunFile;

 public:
  TemporaryFileManager(const std::string& temp_directory_p,
                       std::atomic<idx_t>& size_on_disk_p,
                       std::string file_prefix_p)
    : file_prefix(std::move(file_prefix_p)),
      temp_directory(temp_directory_p),
      files(*this),
      size_on_disk(size_on_disk_p),
      max_swap_space(0) {}
  ~TemporaryFileManager();

 private:
  struct CompressionResult {
    TemporaryBufferSize size;
    idx_t written_size;
    TemporaryCompression::Codec codec;
  };

 public:
  struct TemporaryFileManagerLock {
   public:
    explicit TemporaryFileManagerLock(absl::Mutex& mutex) : lock(mutex) {}

   public:
    absl::MutexLock lock;
  };

  //! Whether [buffer] is written to the grouped files: its size is one of their
  //! size classes
  static bool FitsGroupedFiles(const FileBuffer& buffer);
  //! Create/Read/Update/Delete operations for temporary buffers
  idx_t WriteTemporaryBuffer(QueryContext context, MemoryTag tag,
                             block_id_t block_id, FileBuffer& buffer,
                             idx_t stored_size);
  bool HasTemporaryBuffer(block_id_t block_id);
  //! Reads the buffer [id], which stays in the file when [keep]
  std::unique_ptr<FileBuffer> ReadTemporaryBuffer(
    QueryContext context, block_id_t id,
    std::unique_ptr<FileBuffer> reusable_buffer, idx_t* eviction_size,
    bool keep);
  idx_t DeleteTemporaryBuffer(block_id_t id);

  std::unique_ptr<TemporaryRunFile> CreateRunFile(
    std::atomic<idx_t>& evicted_data);

  //! Get the list of temporary files and their sizes
  std::vector<TemporaryFileInformation> GetTemporaryFiles();

  //! Get/set maximum swap space
  optional_idx GetMaxSwapSpace() const {
    return max_swap_space.load(std::memory_order_relaxed);
  }
  void SetMaxSwapSpace(optional_idx limit);

  //! Get temporary file size
  idx_t GetTotalUsedSpaceInBytes() const {
    return size_on_disk.load(std::memory_order_relaxed);
  }
  //! Register temporary file size growth
  void IncreaseSizeOnDisk(idx_t amount);
  bool TryIncreaseSizeOnDisk(idx_t amount);
  idx_t Room() const;
  //! Register temporary file size decrease
  void DecreaseSizeOnDisk(idx_t bytes) { size_on_disk -= bytes; }
  void SetCopies(optional_ptr<BlockCopyStore> copies_p) { copies = copies_p; }

 private:
  static CompressionResult CompressBuffer(TemporaryCompression::Codec codec,
                                          FileBuffer& buffer, idx_t size,
                                          AllocatedData& compressed_buffer);

  //! Create file name for given size/index
  std::string CreateTemporaryFileName(
    const TemporaryFileIdentifier& identifier) const;

  //! Get/erase a temporary block
  TemporaryFileIndex GetTempBlockIndex(TemporaryFileManagerLock&,
                                       block_id_t id);
  void EraseUsedBlock(TemporaryFileManagerLock& lock, block_id_t id,
                      TemporaryFileHandle& handle, TemporaryFileIndex index);

  //! Get/erase a temporary file handle
  optional_ptr<TemporaryFileHandle> GetFileHandle(
    TemporaryFileManagerLock&, const TemporaryFileIdentifier& identifier);
  void EraseFileHandle(TemporaryFileManagerLock&,
                       const TemporaryFileIdentifier& identifier);

 private:
  //! Prefix shared by every file this manager creates
  std::string file_prefix;
  //! The temporary directory
  std::string temp_directory;
  //! Lock for parallel access
  absl::Mutex manager_lock;
  //! The set of active temporary file handles
  TemporaryFileMap files;
  std::set<const TemporaryRunFile*, std::less<>,
           irs::TrackedAllocator<const TemporaryRunFile*>>
    run_files{BufferPool::Get().GetSpillAllocator()};
  std::atomic<idx_t> next_run_file{0};
  //! Map of block_id -> temporary file position
  TemporaryIndex<block_id_t, TemporaryFileIndex> used_blocks{
    BufferPool::Get().GetSpillAllocator()};
  //! Map of TemporaryBufferSize -> manager of in-use temporary file indexes
  irs::containers::FlatHashMap<TemporaryBufferSize, BlockIndexManager>
    index_managers;
  //! The size in bytes of the temporary files that are currently alive
  std::atomic<idx_t>& size_on_disk;
  //! The max amount of disk space that can be used
  std::atomic<idx_t> max_swap_space;
  optional_ptr<BlockCopyStore> copies;
  TemporaryCompression block_compression{TemporaryCompression::Codec::NONE};
  TemporaryCompression run_compression{TemporaryCompression::Codec::LZ4};
};

class TemporaryRunFile {
 public:
  struct Range {
    idx_t offset;
    idx_t stored_size;
    idx_t size;
    TemporaryCompression::Codec codec;

    bool IsCompressed() const {
      return codec != TemporaryCompression::Codec::NONE;
    }
  };

  TemporaryRunFile(TemporaryFileManager& manager,
                   std::unique_ptr<FileHandle> handle,
                   std::atomic<idx_t>& evicted_data);
  ~TemporaryRunFile();

  Range Append(QueryContext context, data_ptr_t bytes, idx_t size,
               AllocatedData& compressed);
  void Read(QueryContext context, const Range& range, data_ptr_t to,
            AllocatedData& compressed) const;
  void HintRead(const Range& range) const {
    handle->HintRead(range.offset, range.stored_size);
  }

  TemporaryFileInformation GetTemporaryFile() const;

 private:
  static constexpr idx_t LEAST_SAVED = 8;

  TemporaryFileManager& manager;
  std::unique_ptr<FileHandle> handle;
  std::atomic<idx_t>& evicted_data;
  std::atomic<idx_t> stored{0};
};

//===--------------------------------------------------------------------===//
// TemporaryDirectoryHandle
//===--------------------------------------------------------------------===//
class TemporaryDirectoryHandle {
 public:
  TemporaryDirectoryHandle(std::string path_p, std::atomic<idx_t>& size_on_disk,
                           optional_idx max_swap_space);
  ~TemporaryDirectoryHandle();

 public:
  TemporaryFileManager& GetTempFile() const { return *temp_file; }
  //! The copies of evicted blocks that have a name, which outlive this handle
  BlockCopyStore& GetCopies() const { return *copies; }
  //! Removes what databases left in the temporary directory [directory]: their
  //! temporary files and, unless [keep_copies], the copies that have a name.
  //! For a caller that knows no database uses the directory
  static void RemoveLeftovers(const std::string& directory, bool keep_copies);

 private:
  //! Removes this instance's temporary files and, if it created it, the
  //! directory. May throw; the destructor is what guarantees nothing escapes.
  void CleanupTemporaryDirectory();
  //! Removes files of instances whose process is gone. Never throws.
  void SweepAbandonedInstances();
  //! Files in the directory that belong to this instance.
  std::vector<std::string> ListOwnFiles();
  //! Names this instance after its process, taking an id by creating its marker
  //! exclusively. Sets owner and file_prefix.
  void ClaimOwner();

 public:
  //! Prefix every temporary file of this instance carries.
  const std::string& GetFilePrefix() const { return file_prefix; }

 private:
  std::string temp_directory;
  bool created_directory = false;
  //! Who this instance is in the directory, and the prefix built from it
  TemporaryFileOwner owner;
  std::string file_prefix;
  std::unique_ptr<TemporaryFileManager> temp_file;
  std::unique_ptr<BlockCopyStore> copies;
};

}  // namespace duckdb
