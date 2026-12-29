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

#include "iresearch/io/buffer/temporary_file_manager.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/io/buffer/block_copy_store.hpp"
#include "iresearch/io/buffer/temporary_file_information.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/process_util.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// TemporaryBufferSize
//===--------------------------------------------------------------------===//
bool TemporaryBufferSizeIsValid(const TemporaryBufferSize size) {
  switch (size) {
    case TemporaryBufferSize::S32K:
    case TemporaryBufferSize::S64K:
    case TemporaryBufferSize::S96K:
    case TemporaryBufferSize::S128K:
    case TemporaryBufferSize::S160K:
    case TemporaryBufferSize::S192K:
    case TemporaryBufferSize::S224K:
    case TemporaryBufferSize::DEFAULT:
      return true;
    default:
      return false;
  }
}

static TemporaryBufferSize SizeToTemporaryBufferSize(const idx_t size) {
  D_ASSERT(size != 0 && size % TEMPORARY_BUFFER_SIZE_GRANULARITY == 0);
  const auto res = static_cast<TemporaryBufferSize>(size);
  D_ASSERT(TemporaryBufferSizeIsValid(res));
  return res;
}

static idx_t TemporaryBufferSizeToSize(const TemporaryBufferSize size) {
  D_ASSERT(TemporaryBufferSizeIsValid(size));
  return static_cast<idx_t>(size);
}

static TemporaryBufferSize RoundUpSizeToTemporaryBufferSize(const idx_t size) {
  return SizeToTemporaryBufferSize(
    AlignValue<idx_t, TEMPORARY_BUFFER_SIZE_GRANULARITY>(size));
}

static const std::vector<TemporaryBufferSize> TemporaryBufferSizes() {
  return {TemporaryBufferSize::S32K,  TemporaryBufferSize::S64K,
          TemporaryBufferSize::S96K,  TemporaryBufferSize::S128K,
          TemporaryBufferSize::S160K, TemporaryBufferSize::S192K,
          TemporaryBufferSize::S224K, TemporaryBufferSize::DEFAULT};
}

[[noreturn]] static void ThrowDamagedFile(const std::string& path) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("Could not read temporary file \"", path,
                          "\": it was changed or damaged"));
}

static TemporaryBufferSize MinimumCompressedTemporaryBufferSize() {
  return TemporaryBufferSize::S32K;
}

//===--------------------------------------------------------------------===//
// TemporaryFileIdentifier/TemporaryFileIndex
//===--------------------------------------------------------------------===//
TemporaryFileIdentifier::TemporaryFileIdentifier()
  : size(TemporaryBufferSize::INVALID) {}

TemporaryFileIdentifier::TemporaryFileIdentifier(TemporaryBufferSize size_p,
                                                 idx_t file_index_p)
  : size(size_p), file_index(file_index_p) {}

bool TemporaryFileIdentifier::IsValid() const {
  return size != TemporaryBufferSize::INVALID && file_index.IsValid();
}

TemporaryFileIndex::TemporaryFileIndex() {}

TemporaryFileIndex::TemporaryFileIndex(TemporaryFileIdentifier identifier_p,
                                       idx_t block_index_p,
                                       idx_t block_header_size_p,
                                       FileBufferType buffer_type_p,
                                       idx_t alloc_size_p)
  : identifier(identifier_p),
    block_index(block_index_p),
    block_header_size(block_header_size_p),
    buffer_type(buffer_type_p),
    alloc_size(alloc_size_p),
    stored_size(alloc_size_p),
    written_size(TemporaryBufferSizeToSize(identifier_p.size)) {}

bool TemporaryFileIndex::IsValid() const {
  return identifier.IsValid() && block_index.IsValid() &&
         block_header_size.IsValid();
}

//===--------------------------------------------------------------------===//
// BlockIndexManager
//===--------------------------------------------------------------------===//
BlockIndexManager::BlockIndexManager() : max_index(0), manager(nullptr) {}

BlockIndexManager::BlockIndexManager(TemporaryFileManager& manager)
  : max_index(0), manager(&manager) {}

//! Physical stride of one block on disk.
static idx_t PhysicalBlockSize(const TemporaryBufferSize size) {
  return size == TemporaryBufferSize::DEFAULT ? DEFAULT_BLOCK_ALLOC_SIZE
                                              : TemporaryBufferSizeToSize(size);
}

idx_t BlockIndexManager::GetNewBlockIndex(const TemporaryBufferSize size) {
  auto index = GetNewBlockIndexInternal(size);
  indexes_in_use.insert(index);
  return index;
}

bool BlockIndexManager::RemoveIndex(idx_t index,
                                    const TemporaryBufferSize size) {
  // remove this block from the set of blocks
  auto entry = indexes_in_use.find(index);
  if (entry == indexes_in_use.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("RemoveIndex - index ", index, " not found in indexes_in_use"));
  }
  indexes_in_use.erase(entry);
  free_indexes.insert(index);
  // check if we can truncate the file

  // get the max_index in use right now
  auto max_index_in_use =
    indexes_in_use.empty() ? 0 : *indexes_in_use.rbegin() + 1;
  if (max_index_in_use < max_index) {
    // max index in use is lower than the max_index
    // reduce the max_index
    SetMaxIndex(max_index_in_use, size);
    // we can remove any free_indexes that are larger than the current max_index
    while (HasFreeBlocks()) {
      auto max_entry = *free_indexes.rbegin();
      if (max_entry < max_index) {
        break;
      }
      free_indexes.erase(max_entry);
    }
    return true;
  }
  return false;
}

idx_t BlockIndexManager::GetMaxIndex() const { return max_index; }

bool BlockIndexManager::HasFreeBlocks() const { return !free_indexes.empty(); }

idx_t BlockIndexManager::GetNewBlockIndexInternal(
  const TemporaryBufferSize size) {
  if (!HasFreeBlocks()) {
    auto new_index = max_index;
    SetMaxIndex(max_index + 1, size);
    return new_index;
  }
  auto entry = free_indexes.begin();
  auto index = *entry;
  free_indexes.erase(entry);
  return index;
}

void BlockIndexManager::SetMaxIndex(const idx_t new_index,
                                    const TemporaryBufferSize size) {
  const auto temp_file_block_size = PhysicalBlockSize(size);
  if (!manager) {
    max_index = new_index;
  } else {
    auto old = max_index;
    if (new_index < old) {
      max_index = new_index;
      const auto difference = old - new_index;
      const auto size_on_disk = difference * temp_file_block_size;
      manager->DecreaseSizeOnDisk(size_on_disk);
    } else if (new_index > old) {
      const auto difference = new_index - old;
      const auto size_on_disk = difference * temp_file_block_size;
      manager->IncreaseSizeOnDisk(size_on_disk);
      // Increase can throw, so this is only updated after it was successfully
      // updated
      max_index = new_index;
    }
  }
}

//===--------------------------------------------------------------------===//
// TemporaryFileHandle
//===--------------------------------------------------------------------===//
TemporaryFileHandle::TemporaryFileHandle(TemporaryFileManager& manager,
                                         TemporaryFileIdentifier identifier_p,
                                         idx_t temp_file_count)
  : identifier(identifier_p),
    max_allowed_index((1 << temp_file_count) * MAX_ALLOWED_INDEX_BASE),
    path(manager.CreateTemporaryFileName(identifier)),
    index_manager(manager) {}

TemporaryFileHandle::~TemporaryFileHandle() = default;

TemporaryFileHandle::TemporaryFileLock::TemporaryFileLock(absl::Mutex& mutex)
  : lock(mutex) {}

TemporaryFileIndex TemporaryFileHandle::TryGetBlockIndex(
  idx_t block_header_size, FileBufferType buffer_type, idx_t alloc_size) {
  TemporaryFileLock lock(file_lock);
  if (index_manager.GetMaxIndex() >= max_allowed_index &&
      !index_manager.HasFreeBlocks()) {
    // file is at capacity
    return TemporaryFileIndex();
  }
  // open the file handle if it does not yet exist
  CreateFileIfNotExists(lock);
  // fetch a new block index to write to
  auto block_index = index_manager.GetNewBlockIndex(identifier.size);
  return TemporaryFileIndex(identifier, block_index, block_header_size,
                            buffer_type, alloc_size);
}

std::unique_ptr<FileBuffer> TemporaryFileHandle::ReadTemporaryBuffer(
  QueryContext context, const TemporaryFileIndex& index_in_file,
  std::unique_ptr<FileBuffer> buffer) const {
  auto block_index = index_in_file.block_index.GetIndex();
  D_ASSERT(buffer->GetHeaderSize() ==
           index_in_file.block_header_size.GetIndex());
  const auto stored_size = index_in_file.stored_size;
  const auto written_size = index_in_file.written_size;
  D_ASSERT(stored_size <= buffer->AllocSize());
  if (index_in_file.codec == TemporaryCompression::Codec::NONE) {
    handle->Read(context, buffer->InternalBuffer(), written_size,
                 GetPositionInFile(block_index));
    return buffer;
  }
  auto compressed = Allocator::DefaultAllocator().Allocate(written_size);
  handle->Read(context, compressed.get(), written_size,
               GetPositionInFile(block_index));
  if (!TemporaryCompression::Decompress(index_in_file.codec, compressed.get(),
                                        written_size, buffer->InternalBuffer(),
                                        stored_size)) {
    ThrowDamagedFile(path);
  }
  return buffer;
}

void TemporaryFileHandle::WriteTemporaryBuffer(
  QueryContext context, FileBuffer& buffer, const TemporaryFileIndex& index,
  AllocatedData& compressed_buffer) const {
  D_ASSERT(TemporaryFileManager::FitsGroupedFiles(buffer));
  const auto is_compressed = index.codec != TemporaryCompression::Codec::NONE;
  const auto write_buffer =
    is_compressed ? compressed_buffer.get() : buffer.InternalBuffer();
  handle->Write(context, write_buffer, index.written_size,
                GetPositionInFile(index.block_index.GetIndex()));
}

void TemporaryFileHandle::EraseBlockIndex(block_id_t block_index) {
  // remove the block (and potentially truncate the temp file)
  TemporaryFileLock lock(file_lock);
  D_ASSERT(handle);
  RemoveTempBlockIndex(lock, NumericCast<idx_t>(block_index));
}

bool TemporaryFileHandle::DeleteIfEmpty() {
  TemporaryFileLock lock(file_lock);
  if (index_manager.GetMaxIndex() > 0) {
    // there are still blocks in this file
    return false;
  }
  // the file is empty: delete it
  handle.reset();
  auto& fs = irs::Runtime::Get().Files();
  fs.RemoveFile(path);
  return true;
}

TemporaryFileInformation TemporaryFileHandle::GetTemporaryFile() {
  TemporaryFileLock lock(file_lock);
  TemporaryFileInformation info;
  info.path = path;
  info.size = GetPositionInFile(index_manager.GetMaxIndex());
  return info;
}

void TemporaryFileHandle::CreateFileIfNotExists(TemporaryFileLock&) {
  if (handle) {
    return;
  }
  auto& fs = irs::Runtime::Get().Files();
  auto open_flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE |
                    FileFlags::FILE_FLAGS_FILE_CREATE |
                    FileFlags::FILE_FLAGS_DISABLE_LOGGING;
  handle = fs.OpenFile(path, open_flags);
}

void TemporaryFileHandle::RemoveTempBlockIndex(TemporaryFileLock&,
                                               idx_t index) {
  // remove the block index from the index manager
  if (index_manager.RemoveIndex(index, identifier.size)) {
    // the max_index that is currently in use has decreased
    // as a result we can truncate the file
#ifndef WIN32  // this ended up causing issues when sorting
    auto max_index = index_manager.GetMaxIndex();
    auto& fs = irs::Runtime::Get().Files();
    fs.Truncate(*handle, NumericCast<int64_t>(GetPositionInFile(max_index)));
#endif
  }
}

idx_t TemporaryFileHandle::GetPositionInFile(const idx_t index) const {
  return index * static_cast<idx_t>(identifier.size);
}

//===--------------------------------------------------------------------===//
// TemporaryFileMap
//===--------------------------------------------------------------------===//
TemporaryFileMap::TemporaryFileMap(TemporaryFileManager& manager_p)
  : manager(manager_p) {}

void TemporaryFileMap::Clear() { files.clear(); }

TemporaryFileMap::temporary_file_map_t& TemporaryFileMap::GetMapForSize(
  const TemporaryBufferSize size) {
  D_ASSERT(TemporaryBufferSizeIsValid(size));
  return files[size];
}

optional_ptr<TemporaryFileHandle> TemporaryFileMap::GetFile(
  const TemporaryFileIdentifier& identifier) {
  D_ASSERT(identifier.IsValid());
  auto& map = GetMapForSize(identifier.size);
  const auto it = map.find(identifier.file_index.GetIndex());
  return it == map.end() ? nullptr : it->second.get();
}

TemporaryFileHandle& TemporaryFileMap::CreateFile(
  const TemporaryFileIdentifier& identifier) {
  D_ASSERT(identifier.IsValid());
  D_ASSERT(!GetFile(identifier));
  auto& map = GetMapForSize(identifier.size);
  const auto res = map.emplace(
    identifier.file_index.GetIndex(),
    std::make_unique<TemporaryFileHandle>(manager, identifier, map.size()));
  D_ASSERT(res.second);
  return *res.first->second;
}

void TemporaryFileMap::EraseFile(const TemporaryFileIdentifier& identifier) {
  D_ASSERT(identifier.IsValid());
  D_ASSERT(GetFile(identifier));
  GetMapForSize(identifier.size).erase(identifier.file_index.GetIndex());
}

//===--------------------------------------------------------------------===//
// TemporaryFileManager
//===--------------------------------------------------------------------===//
TemporaryFileManager::TemporaryFileManager(const std::string& temp_directory_p,
                                           std::atomic<idx_t>& size_on_disk_p,
                                           std::string file_prefix_p)
  : file_prefix(std::move(file_prefix_p)),
    temp_directory(temp_directory_p),
    files(*this),
    size_on_disk(size_on_disk_p),
    max_swap_space(0) {}

TemporaryFileManager::~TemporaryFileManager() { files.Clear(); }

TemporaryFileManager::TemporaryFileManagerLock::TemporaryFileManagerLock(
  absl::Mutex& mutex)
  : lock(mutex) {}

bool TemporaryFileManager::FitsGroupedFiles(const FileBuffer& buffer) {
  const auto size = buffer.AllocSize();
  return size != 0 && size <= DEFAULT_BLOCK_ALLOC_SIZE &&
         size % TEMPORARY_BUFFER_SIZE_GRANULARITY == 0;
}

idx_t TemporaryFileManager::WriteTemporaryBuffer(QueryContext context,
                                                 MemoryTag tag,
                                                 block_id_t block_id,
                                                 FileBuffer& buffer,
                                                 idx_t stored_size) {
  D_ASSERT(FitsGroupedFiles(buffer));

  auto header_size = buffer.GetHeaderSize();
  auto buffer_type = buffer.GetBufferType();
  const auto may_shrink =
    stored_size >
    TemporaryBufferSizeToSize(MinimumCompressedTemporaryBufferSize());
  const auto codec = may_shrink ? block_compression.Choose(tag)
                                : TemporaryCompression::Codec::NONE;

  const auto start = TimePoint::Tick();
  AllocatedData compressed_buffer;
  const auto compression_result =
    CompressBuffer(codec, buffer, stored_size, compressed_buffer);
  const auto compressed_at = TimePoint::Tick();

  TemporaryFileIndex index;
  optional_ptr<TemporaryFileHandle> handle;
  {
    TemporaryFileManagerLock lock(manager_lock);
    // first check if we can write to an open existing file
    for (auto& entry : files.GetMapForSize(compression_result.size)) {
      auto& temp_file = entry.second;
      index = temp_file->TryGetBlockIndex(header_size, buffer_type,
                                          buffer.AllocSize());
      if (index.IsValid()) {
        handle = entry.second.get();
        break;
      }
    }
    if (!handle) {
      // no existing handle to write to; we need to create & open a new file
      auto& size = compression_result.size;
      const TemporaryFileIdentifier identifier(
        size, index_managers[size].GetNewBlockIndex(size));
      auto& new_file = files.CreateFile(identifier);
      index =
        new_file.TryGetBlockIndex(header_size, buffer_type, buffer.AllocSize());
      handle = &new_file;
    }
    index.stored_size = stored_size;
    index.written_size = compression_result.written_size;
    index.codec = compression_result.codec;
    D_ASSERT(used_blocks.find(block_id) == used_blocks.end());
    used_blocks[block_id] = index;
  }
  D_ASSERT(handle);
  D_ASSERT(index.IsValid());

  try {
    handle->WriteTemporaryBuffer(context, buffer, index, compressed_buffer);
  } catch (...) {
    // the block was registered under the lock above - unregister it again on
    // write failure
    TemporaryFileManagerLock lock(manager_lock);
    EraseUsedBlock(lock, block_id, *handle, index);
    throw;
  }

  if (may_shrink) {
    block_compression.Note(
      tag, codec, compression_result.codec != TemporaryCompression::Codec::NONE,
      stored_size, TimePoint::ElapsedNanos(start, compressed_at),
      compressed_at.ElapsedNanos());
  }
  return PhysicalBlockSize(compression_result.size);
}

TemporaryFileManager::CompressionResult TemporaryFileManager::CompressBuffer(
  const TemporaryCompression::Codec codec, FileBuffer& buffer, const idx_t size,
  AllocatedData& compressed_buffer) {
  const auto uncompressed = RoundUpSizeToTemporaryBufferSize(size);
  if (codec != TemporaryCompression::Codec::NONE) {
    const auto room = TemporaryBufferSizeToSize(uncompressed) -
                      TEMPORARY_BUFFER_SIZE_GRANULARITY;
    compressed_buffer = Allocator::DefaultAllocator().Allocate(room);
    if (const auto compressed_size =
          TemporaryCompression::Compress(codec, buffer.InternalBuffer(), size,
                                         compressed_buffer.get(), room)) {
      return {RoundUpSizeToTemporaryBufferSize(compressed_size),
              compressed_size, codec};
    }
  }
  return {uncompressed, size, TemporaryCompression::Codec::NONE};
}

bool TemporaryFileManager::HasTemporaryBuffer(block_id_t block_id) {
  absl::MutexLock lock(manager_lock);
  return used_blocks.find(block_id) != used_blocks.end();
}

idx_t TemporaryFileManager::GetTotalUsedSpaceInBytes() const {
  return size_on_disk.load(std::memory_order_relaxed);
}

optional_idx TemporaryFileManager::GetMaxSwapSpace() const {
  return max_swap_space.load(std::memory_order_relaxed);
}

static idx_t GetDefaultMax(const std::string& path) {
  D_ASSERT(!path.empty());
  auto disk_space = FileSystem::GetAvailableDiskSpace(path);
  // Use the available disk space
  // We have made sure that the file exists before we call this, it shouldn't
  // fail
  if (!disk_space.IsValid()) {
    // But if it does (i.e because the system call is not implemented)
    // we don't cap the available swap space
    return DConstants::INVALID_INDEX - 1;
  }
  // Only use 90% of the available disk space
  return static_cast<idx_t>(static_cast<double>(disk_space.GetIndex()) * 0.9);
}

void TemporaryFileManager::SetMaxSwapSpace(optional_idx limit) {
  idx_t new_limit;
  if (limit.IsValid()) {
    new_limit = limit.GetIndex();
  } else {
    new_limit = GetDefaultMax(temp_directory);
  }

  auto current_size_on_disk = GetTotalUsedSpaceInBytes();
  if (copies) {
    current_size_on_disk -= std::min(current_size_on_disk, copies->Bytes());
  }
  if (current_size_on_disk > new_limit) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
      ERR_MSG("failed to adjust the 'max_temp_directory_size', currently used "
              "space (",
              StringUtil::BytesToHumanReadableString(current_size_on_disk),
              ") exceeds the new limit (",
              StringUtil::BytesToHumanReadableString(new_limit),
              ")\nPlease increase the limit or destroy the buffers stored in "
              "the temp directory by e.g removing temporary tables.\nTo get "
              "usage information of the temp_directory, use 'CALL "
              "sdb_temporary_files();'"));
  }
  max_swap_space.store(new_limit, std::memory_order_relaxed);
  if (copies) {
    copies->TryMakeRoom(0);
  }
}

idx_t TemporaryFileManager::Room() const {
  const auto droppable = copies ? copies->Bytes() : 0;
  const auto used = GetTotalUsedSpaceInBytes();
  const auto limit = max_swap_space.load(std::memory_order_relaxed);
  return limit - std::min(limit, used - std::min(used, droppable));
}

void TemporaryFileManager::IncreaseSizeOnDisk(idx_t bytes) {
  if (TryIncreaseSizeOnDisk(bytes) || (copies && copies->TryMakeRoom(bytes))) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
    ERR_MSG(
      "failed to offload data block of size ",
      StringUtil::BytesToHumanReadableString(bytes), " (",
      StringUtil::BytesToHumanReadableString(GetTotalUsedSpaceInBytes()), "/",
      StringUtil::BytesToHumanReadableString(
        max_swap_space.load(std::memory_order_relaxed)),
      " used).\nThis limit was set by the 'max_temp_directory_size' "
      "setting.\nBy default, this setting utilizes the available disk space on "
      "the drive where the 'temp_directory' is located.\nYou can adjust this "
      "setting, by using (for example) SET max_temp_directory_size='10GiB'",
      irs::pg::kOutOfMemoryAdvice));
}

bool TemporaryFileManager::TryIncreaseSizeOnDisk(idx_t bytes) {
  auto used = GetTotalUsedSpaceInBytes();
  do {
    if (used + bytes > max_swap_space.load(std::memory_order_relaxed)) {
      return false;
    }
  } while (!size_on_disk.compare_exchange_weak(used, used + bytes,
                                               std::memory_order_relaxed));
  return true;
}

void TemporaryFileManager::DecreaseSizeOnDisk(idx_t bytes) {
  size_on_disk -= bytes;
}

void TemporaryFileManager::SetCopies(optional_ptr<BlockCopyStore> copies_p) {
  copies = copies_p;
}

std::unique_ptr<FileBuffer> TemporaryFileManager::ReadTemporaryBuffer(
  QueryContext context, block_id_t id,
  std::unique_ptr<FileBuffer> reusable_buffer, idx_t* eviction_size,
  bool keep) {
  TemporaryFileIndex index;
  optional_ptr<TemporaryFileHandle> handle;
  {
    TemporaryFileManagerLock lock(manager_lock);
    index = GetTempBlockIndex(lock, id);
    handle = GetFileHandle(lock, index.identifier);
  }

  // If eviction size requested, set it to the size of the block (compressed
  // size if applicable).
  if (eviction_size) {
    *eviction_size = PhysicalBlockSize(index.identifier.size);
  }

  auto& buffer_manager = irs::Runtime::Get().Buffers();
  auto block_header_size = index.block_header_size.GetIndex();
  auto buffer = buffer_manager.ConstructManagedBuffer(
    index.alloc_size - block_header_size, block_header_size,
    std::move(reusable_buffer), index.buffer_type);
  buffer = handle->ReadTemporaryBuffer(context, index, std::move(buffer));
  if (!keep) {
    // remove the block (and potentially erase the temp file)
    TemporaryFileManagerLock lock(manager_lock);
    EraseUsedBlock(lock, id, *handle, index);
  }
  return buffer;
}

idx_t TemporaryFileManager::DeleteTemporaryBuffer(block_id_t id) {
  TemporaryFileManagerLock lock(manager_lock);
  auto index = GetTempBlockIndex(lock, id);
  auto handle = GetFileHandle(lock, index.identifier);
  EraseUsedBlock(lock, id, *handle, index);
  return PhysicalBlockSize(index.identifier.size);
}

std::vector<TemporaryFileInformation>
TemporaryFileManager::GetTemporaryFiles() {
  absl::MutexLock lock(manager_lock);
  std::vector<TemporaryFileInformation> result;
  for (auto& size : TemporaryBufferSizes()) {
    for (const auto& file : files.GetMapForSize(size)) {
      result.push_back(file.second->GetTemporaryFile());
    }
  }
  for (const auto* file : run_files) {
    result.push_back(file->GetTemporaryFile());
  }
  return result;
}

std::unique_ptr<TemporaryRunFile> TemporaryFileManager::CreateRunFile(
  std::atomic<idx_t>& evicted_data) {
  auto& fs = irs::Runtime::Get().Files();
  const auto number = next_run_file.fetch_add(1, std::memory_order_relaxed);
  const auto path = fs.JoinPath(
    temp_directory, absl::StrCat(file_prefix, "sort_", number, ".tmp"));
  auto handle =
    fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE |
                        FileFlags::FILE_FLAGS_FILE_CREATE |
                        FileFlags::FILE_FLAGS_DISABLE_LOGGING);
  return std::make_unique<TemporaryRunFile>(*this, std::move(handle),
                                            evicted_data);
}

TemporaryRunFile::TemporaryRunFile(TemporaryFileManager& manager_p,
                                   std::unique_ptr<FileHandle> handle_p,
                                   std::atomic<idx_t>& evicted_data_p)
  : manager(manager_p),
    handle(std::move(handle_p)),
    evicted_data(evicted_data_p) {
  const absl::MutexLock lock(manager.manager_lock);
  manager.run_files.insert(this);
}

TemporaryRunFile::~TemporaryRunFile() {
  {
    const absl::MutexLock lock(manager.manager_lock);
    manager.run_files.erase(this);
  }
  const auto path = handle->GetPath();
  handle.reset();
  try {
    irs::Runtime::Get().Files().TryRemoveFile(path);
  } catch (...) {  // NOLINT
  }
  const auto bytes = stored.load(std::memory_order_relaxed);
  evicted_data.fetch_sub(bytes, std::memory_order_relaxed);
  manager.DecreaseSizeOnDisk(bytes);
}

TemporaryRunFile::Range TemporaryRunFile::Append(QueryContext context,
                                                 data_ptr_t bytes,
                                                 idx_t bytes_size,
                                                 AllocatedData& compressed) {
  Range range{0, bytes_size, bytes_size, TemporaryCompression::Codec::NONE};
  const auto room = bytes_size - bytes_size / LEAST_SAVED;
  if (compressed.GetSize() < room) {
    compressed = Allocator::DefaultAllocator().Allocate(room);
  }
  const auto codec = manager.run_compression.Choose(MemoryTag::ORDER_BY);
  const auto start = TimePoint::Tick();
  if (const auto stored_size = TemporaryCompression::Compress(
        codec, bytes, bytes_size, compressed.get(), room)) {
    range.stored_size = stored_size;
    range.codec = codec;
    bytes = compressed.get();
  }
  const auto compressed_at = TimePoint::Tick();
  manager.IncreaseSizeOnDisk(range.stored_size);
  evicted_data.fetch_add(range.stored_size, std::memory_order_relaxed);
  range.offset = stored.fetch_add(range.stored_size, std::memory_order_relaxed);
  handle->Write(context, bytes, range.stored_size, range.offset);
  manager.run_compression.Note(MemoryTag::ORDER_BY, codec, range.IsCompressed(),
                               bytes_size,
                               TimePoint::ElapsedNanos(start, compressed_at),
                               compressed_at.ElapsedNanos());
  return range;
}

void TemporaryRunFile::Read(QueryContext context, const Range& range,
                            data_ptr_t to,
                            AllocatedData& read_compressed) const {
  if (!range.IsCompressed()) {
    handle->Read(context, to, range.size, range.offset);
    return;
  }
  if (read_compressed.GetSize() < range.stored_size) {
    read_compressed = Allocator::DefaultAllocator().Allocate(range.stored_size);
  }
  handle->Read(context, read_compressed.get(), range.stored_size, range.offset);
  if (!TemporaryCompression::Decompress(range.codec, read_compressed.get(),
                                        range.stored_size, to, range.size)) {
    ThrowDamagedFile(handle->GetPath());
  }
}

void TemporaryRunFile::HintRead(const Range& range) const {
  handle->HintRead(range.offset, range.stored_size);
}

TemporaryFileInformation TemporaryRunFile::GetTemporaryFile() const {
  return {handle->GetPath(), stored.load(std::memory_order_relaxed)};
}

void TemporaryFileManager::EraseUsedBlock(TemporaryFileManagerLock& lock,
                                          block_id_t id,
                                          TemporaryFileHandle& handle,
                                          TemporaryFileIndex index) {
  auto entry = used_blocks.find(id);
  if (entry == used_blocks.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("EraseUsedBlock - Block ", id, " not found in used blocks"));
  }
  used_blocks.erase(entry);
  handle.EraseBlockIndex(NumericCast<block_id_t>(index.block_index.GetIndex()));
  if (handle.DeleteIfEmpty()) {
    EraseFileHandle(lock, index.identifier);
  }
}

static std::string TemporaryFileNamePrefix() { return "sdb_temp_"; }

std::string TemporaryFilePrefix(std::string_view file_prefix,
                                const TemporaryFileOwner& owner) {
  return absl::StrCat(file_prefix, owner.pid, "_", owner.instance, "_");
}

std::string TemporaryOwnerMarkerName(std::string_view file_prefix,
                                     const TemporaryFileOwner& owner) {
  return absl::StrCat(file_prefix, owner.pid, "_", owner.instance, "_owner");
}

//! Only unsigned decimal, so nothing a version naming its files differently
//! wrote can parse
static bool TryParseDecimal(const std::string& text, uint64_t& result) {
  if (text.empty() || text.size() > 19) {
    return false;
  }
  uint64_t value = 0;
  for (const auto c : text) {
    if (c < '0' || c > '9') {
      return false;
    }
    value = value * 10 + static_cast<uint64_t>(c - '0');
  }
  result = value;
  return true;
}

bool TryParseTemporaryFileOwner(const std::string& file_prefix,
                                const std::string& file_name,
                                TemporaryFileOwner& owner) {
  if (!absl::StartsWith(file_name, file_prefix)) {
    return false;
  }
  auto pid_end = file_name.find('_', file_prefix.size());
  if (pid_end == std::string::npos) {
    return false;
  }
  auto instance_end = file_name.find('_', pid_end + 1);
  if (instance_end == std::string::npos) {
    return false;
  }
  uint64_t pid, instance;
  if (!TryParseDecimal(
        file_name.substr(file_prefix.size(), pid_end - file_prefix.size()),
        pid) ||
      !TryParseDecimal(
        file_name.substr(pid_end + 1, instance_end - pid_end - 1), instance)) {
    // written by a version that did not name its files after their owner - a
    // UUID carries '-', which is not a decimal digit, so those land here too
    return false;
  }
  owner.pid = NumericCast<int64_t>(pid);
  owner.instance = NumericCast<idx_t>(instance);
  return true;
}

//! Handed out in order, so instances in this process never take the same id
//! twice
static idx_t NextInstanceId() {
  static std::atomic<idx_t> next_id(0);
  return next_id++;
}

static bool ClaimDirectorySweep(const std::string& temp_directory) {
  struct SweptDirectories {
    absl::Mutex lock;
    irs::containers::FlatHashSet<std::string> directories;
  };
  static auto& swept = *new SweptDirectories();
  absl::MutexLock guard(swept.lock);
  return swept.directories.insert(temp_directory).second;
}

std::string TemporaryFileManager::CreateTemporaryFileName(
  const TemporaryFileIdentifier& identifier) const {
  return irs::Runtime::Get().Files().JoinPath(
    temp_directory,
    absl::StrCat(file_prefix, "storage_",
                 TemporaryBufferSizeToSize(identifier.size), "-",
                 identifier.file_index.GetIndex(), ".tmp"));
}

optional_ptr<TemporaryFileHandle> TemporaryFileManager::GetFileHandle(
  TemporaryFileManagerLock&, const TemporaryFileIdentifier& identifier) {
  D_ASSERT(identifier.IsValid());
  return files.GetFile(identifier);
}

TemporaryFileIndex TemporaryFileManager::GetTempBlockIndex(
  TemporaryFileManagerLock&, block_id_t id) {
  D_ASSERT(used_blocks.find(id) != used_blocks.end());
  return used_blocks[id];
}

void TemporaryFileManager::EraseFileHandle(
  TemporaryFileManagerLock&, const TemporaryFileIdentifier& identifier) {
  D_ASSERT(identifier.IsValid());
  files.EraseFile(identifier);
  index_managers[identifier.size].RemoveIndex(identifier.file_index.GetIndex(),
                                              identifier.size);
}

//===--------------------------------------------------------------------===//
// TemporaryDirectoryHandle
//===--------------------------------------------------------------------===//
TemporaryDirectoryHandle::TemporaryDirectoryHandle(
  std::string path_p, std::atomic<idx_t>& size_on_disk,
  optional_idx max_swap_space)
  : temp_directory(std::move(path_p)) {
  auto& fs = irs::Runtime::Get().Files();
  D_ASSERT(!temp_directory.empty());
  if (!fs.DirectoryExists(temp_directory)) {
    fs.CreateDirectory(temp_directory);
    created_directory = true;
  }
  ClaimOwner();
  // reap whatever earlier instances left behind - a crash never reaches
  // teardown. Once per directory: repeating it per instance only multiplies the
  // chances of misjudging a live process.
  if (ClaimDirectorySweep(temp_directory)) {
    SweepAbandonedInstances();
  }
  temp_file = std::make_unique<TemporaryFileManager>(temp_directory,
                                                     size_on_disk, file_prefix);
  temp_file->SetMaxSwapSpace(max_swap_space);
  copies =
    std::make_unique<BlockCopyStore>(temp_directory, *temp_file, file_prefix);
  temp_file->SetCopies(copies.get());
}

void TemporaryDirectoryHandle::ClaimOwner() {
  auto& fs = irs::Runtime::Get().Files();
  auto name_prefix = TemporaryFileNamePrefix();
  owner.pid = ProcessUtil::CurrentProcessId();
  // Creating the marker is what claims the id, because it is the only step that
  // is atomic against an instance that shares our pid but not our counter - two
  // copies of duckdb in one process each count from zero. It is not locked, and
  // nothing ever opens anybody else's: existing is its job.
  for (;;) {
    owner.instance = NextInstanceId();
    auto marker_path =
      fs.JoinPath(temp_directory, TemporaryOwnerMarkerName(name_prefix, owner));
    try {
      auto marker =
        fs.OpenFile(marker_path, FileFlags::FILE_FLAGS_WRITE |
                                   FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                   FileFlags::FILE_FLAGS_DISABLE_LOGGING);
      marker->Close();
      break;
    } catch (const irs::SqlError&) {
      // taken, by a live instance or by one that died holding it - either way
      // not ours
      if (!fs.FileExists(marker_path)) {
        throw;
      }
    }
  }
  file_prefix = TemporaryFilePrefix(name_prefix, owner);
}

std::vector<std::string> TemporaryDirectoryHandle::ListOwnFiles() {
  auto& fs = irs::Runtime::Get().Files();
  auto name_prefix = TemporaryFileNamePrefix();
  auto marker_name = TemporaryOwnerMarkerName(name_prefix, owner);
  std::vector<std::string> result;
  fs.ListFiles(temp_directory, [&](const std::string& name, bool is_dir) {
    TemporaryFileOwner found;
    if (is_dir || !TryParseTemporaryFileOwner(name_prefix, name, found) ||
        !(found == owner)) {
      return;
    }
    if (name == marker_name) {
      // the claim itself, removed on its own once everything it reserves is
      // gone
      return;
    }
    result.push_back(fs.JoinPath(temp_directory, name));
  });
  return result;
}

void TemporaryDirectoryHandle::SweepAbandonedInstances() {
  auto& fs = irs::Runtime::Get().Files();
  try {
    auto name_prefix = TemporaryFileNamePrefix();
    // the instance an id belongs to never affects the verdict, only the process
    // it ran in does
    irs::containers::FlatHashMap<int64_t, std::vector<std::string>> by_pid;
    fs.ListFiles(temp_directory, [&](const std::string& name, bool is_dir) {
      TemporaryFileOwner found;
      if (!is_dir && TryParseTemporaryFileOwner(name_prefix, name, found)) {
        by_pid[found.pid].push_back(fs.JoinPath(temp_directory, name));
      }
    });
    for (auto& entry : by_pid) {
      // our own pid included: a live process is the one thing that can still be
      // using these
      if (ProcessUtil::ProcessIsRunning(entry.first)) {
        continue;
      }
      fs.RemoveFiles(entry.second);
    }
  } catch (...) {  // NOLINT
                   // reclaiming disk is not worth failing an open over - a
                   // later process tries again
  }
}

TemporaryDirectoryHandle::~TemporaryDirectoryHandle() {
  // the copies that have a name stay for a later database; their count of the
  // disk space goes first
  temp_file->SetCopies(nullptr);
  copies.reset();
  // first release any temporary files
  temp_file.reset();
  // Nothing here may throw - this is a destructor - but it reaches RemoveFile,
  // which does: Windows refuses to remove a file another instance holds open. A
  // later instance reaps whatever is left, so there is nothing to do but log.
  try {
    CleanupTemporaryDirectory();
  } catch (...) {  // NOLINT
  }
}

void TemporaryDirectoryHandle::CleanupTemporaryDirectory() {
  if (temp_directory.empty()) {
    return;
  }
  auto& fs = irs::Runtime::Get().Files();
  // only our own: we are their owner, so no process has to be judged to know
  // they are free. What others left behind is the first-spill sweep's business
  fs.RemoveFiles(ListOwnFiles());
  // the claim goes last - while it stands nobody can take our id and create a
  // file under our name that we would then delete out from under them
  fs.TryRemoveFile(
    fs.JoinPath(temp_directory,
                TemporaryOwnerMarkerName(TemporaryFileNamePrefix(), owner)));
  if (created_directory) {
    // only if nothing else is in it: another instance may have joined us here,
    // and removing the directory is recursive - it would take their files with
    // it
    fs.RemoveDirectoryExtended(temp_directory, {RemoveDirectoryMode::SINGLE});
  }
}

TemporaryFileManager& TemporaryDirectoryHandle::GetTempFile() const {
  return *temp_file;
}

BlockCopyStore& TemporaryDirectoryHandle::GetCopies() const { return *copies; }

void TemporaryDirectoryHandle::RemoveLeftovers(const std::string& directory,
                                               bool keep_copies) {
  auto& fs = irs::Runtime::Get().Files();
  if (!fs.DirectoryExists(directory)) {
    return;
  }
  const auto name_prefix = TemporaryFileNamePrefix();
  std::vector<std::string> leftovers;
  fs.ListFiles(directory, [&](const std::string& name, bool is_dir) {
    TemporaryFileOwner found;
    if (!is_dir && TryParseTemporaryFileOwner(name_prefix, name, found)) {
      leftovers.push_back(fs.JoinPath(directory, name));
    }
  });
  fs.RemoveFiles(leftovers);
  const auto copy_directory = fs.JoinPath(directory, BlockCopyStore::DIRECTORY);
  if (!keep_copies && fs.DirectoryExists(copy_directory)) {
    fs.RemoveDirectory(copy_directory);
  }
}

}  // namespace duckdb
