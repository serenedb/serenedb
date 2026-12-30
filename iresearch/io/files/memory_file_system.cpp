////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/io/files/memory_file_system.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cerrno>
#include <cstring>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

//! A memory file. Its writer is the only one to change it, until it closes it;
//! after, the file never changes, and Compact replaces it by another one at its
//! path.
struct MemoryFile {
  MemoryFile(std::string path_p, timestamp_t created_p,
             std::shared_ptr<InputFile> blocks_p,
             std::shared_ptr<BlockHandle> span_p)
    : path(std::move(path_p)),
      created(created_p),
      blocks(std::move(blocks_p)),
      span(std::move(span_p)) {}

  const std::string path;
  const timestamp_t created;
  //! A file of a registered instance, in unbacked blocks of the external file
  //! cache; readable while it is written
  const std::shared_ptr<InputFile> blocks;
  //! A compacted file of a registered instance, in one buffer-managed
  //! allocation
  const std::shared_ptr<BlockHandle> span;
  //! A heap file, grown by its writer without zeroing; nothing reads it before
  //! it is closed
  irs::ScratchVector<data_t> heap;
  idx_t heap_capacity = 0;
  //! The bytes of a closed heap file, or the bytes AddFile borrows
  data_ptr_t data = nullptr;
  std::atomic<idx_t> size{0};
  std::atomic<bool> closed{false};
};

namespace {

std::string DirectoryPrefix(std::string_view directory) {
  return directory.ends_with('/') ? std::string(directory)
                                  : absl::StrCat(directory, "/");
}

irs::containers::FlatHashMap<std::string, std::string> ErrnoInfo(int error) {
  return {{"errno", absl::StrCat(error)}};
}

[[noreturn]] void ThrowMissing(const char* verb, const std::string& path) {
  throw IOException(ErrnoInfo(ENOENT),
                    "Cannot %s file \"%s\": No such file or directory", verb,
                    path);
}

void RequireClosed(const MemoryFile& file, const char* verb) {
  if (!file.closed.load(std::memory_order_acquire)) {
    throw IOException("Cannot %s file \"%s\": it is still open for writing",
                      verb, file.path);
  }
}

constexpr idx_t MIN_HEAP_CAPACITY = 4096;

void CopyRange(InputFile& file, idx_t offset, idx_t count, data_ptr_t target) {
  const auto& blocks = file.Blocks();
  for (idx_t done = 0; done < count;) {
    const auto at = offset + done;
    auto pin = file.GetCache().Pin(file, blocks.BlockOf(at));
    const auto in_block = blocks.OffsetInBlock(at);
    const auto chunk = std::min(count - done, blocks.BlockSize() - in_block);
    memcpy(target + done, pin.Ptr() + in_block, chunk);
    done += chunk;
  }
}

}  // namespace

//! Fills a memory file: in its cache blocks for the instance a database
//! registers, on the heap otherwise
class MemoryFileWriter final : public FileWriter {
 public:
  MemoryFileWriter(MemoryFileSystem& fs_p, std::shared_ptr<MemoryFile> file_p)
    : fs(fs_p), file(std::move(file_p)) {
    if (file->blocks) {
      appender.emplace(file->blocks);
    }
  }
  ~MemoryFileWriter() override { MemoryFileWriter::Abort(); }

  FileWriteWindow Window() override {
    if (appender) {
      return appender->Window();
    }
    const auto size = file->size.load(std::memory_order_relaxed);
    GrowHeap(size + 1);
    return {file->heap.data() + size, file->heap_capacity - size};
  }

  void Commit(idx_t nr_bytes, uint32_t crc32c) override {
    if (appender) {
      appender->Commit(nr_bytes);
      file->size.store(appender->Size(), std::memory_order_release);
      return;
    }
    const auto size = file->size.load(std::memory_order_relaxed);
    D_ASSERT(size + nr_bytes <= file->heap_capacity);
    file->size.store(size + nr_bytes, std::memory_order_release);
  }

  bool Append(const_data_ptr_t, idx_t) override { return false; }

  std::string Close() override {
    if (!open) {
      return {};
    }
    open = false;
    if (appender) {
      appender->Finish();
      appender.reset();
    } else {
      file->data = file->heap.data();
    }
    file->closed.store(true, std::memory_order_release);
    return {};
  }

  void Abort() noexcept override {
    if (!open) {
      return;
    }
    open = false;
    appender.reset();
    fs.Unlink(*file);
  }

 private:
  void GrowHeap(idx_t needed) {
    if (needed <= file->heap_capacity) {
      return;
    }
    const auto capacity =
      std::max(needed, std::max(2 * file->heap_capacity, MIN_HEAP_CAPACITY));
    irs::ScratchVector<data_t> grown(capacity);
    const auto size = file->size.load(std::memory_order_relaxed);
    if (size != 0) {
      memcpy(grown.data(), file->heap.data(), size);
    }
    file->heap = std::move(grown);
    file->heap_capacity = capacity;
  }

  MemoryFileSystem& fs;
  std::shared_ptr<MemoryFile> file;
  //! Writes a file in cache blocks
  std::optional<ExternalFileCacheAppender> appender;
  bool open = true;
};

namespace {

class MemoryFileHandle : public FileHandle {
 public:
  MemoryFileHandle(MemoryFileSystem& fs, std::shared_ptr<MemoryFile> file_p,
                   FileOpenFlags flags)
    : FileHandle(fs, file_p->path, flags), file(std::move(file_p)) {}

  void Close() override {}

  std::shared_ptr<MemoryFile> file;
  idx_t position = 0;
};

class MemoryFileMapping : public MemoryMappedFile {
 public:
  MemoryFileMapping(std::string path, FileOpenFlags flags, data_ptr_t data,
                    idx_t size)
    : MemoryMappedFile(std::move(path), std::move(flags), data, size) {}

  void Sync() override {}
  bool Trim(idx_t offset, idx_t length) override { return false; }
  bool OnDiskFile() const override { return false; }
  void Close() override {
    pin.Destroy();
    file.reset();
    data = nullptr;
    size = 0;
  }

  std::shared_ptr<MemoryFile> file;
  //! Keeps a compacted file in memory while it is mapped
  BufferHandle pin;
};

}  // namespace

MemoryFileSystem::MemoryFileSystem(MemoryFileBacking backing_p)
  : backing(backing_p) {}

MemoryFileSystem::~MemoryFileSystem() = default;

std::string_view MemoryFileSystem::Normalize(std::string_view path) {
  const auto prefix = strlen(PREFIX);
  while (path.size() > prefix && path.back() == '/') {
    path.remove_suffix(1);
  }
  return path;
}

bool MemoryFileSystem::CanHandleFile(const std::string& fpath) {
  return absl::StartsWith(fpath, PREFIX);
}

std::string MemoryFileSystem::GetName() const { return "MemoryFileSystem"; }

std::string MemoryFileSystem::PathSeparator(const std::string& path) {
  return "/";
}

std::shared_ptr<MemoryFile> MemoryFileSystem::Find(std::string_view path) {
  absl::MutexLock guard(lock);
  auto entry = files.find(Normalize(path));
  return entry == files.end() ? nullptr : entry->second;
}

std::shared_ptr<MemoryFile> MemoryFileSystem::FindExisting(
  const std::string& path, const char* verb, bool null_if_missing) {
  auto file = Find(path);
  if (!file && !null_if_missing) {
    ThrowMissing(verb, path);
  }
  return file;
}

void MemoryFileSystem::Install(std::shared_ptr<MemoryFile> file) {
  std::shared_ptr<MemoryFile> replaced;
  absl::MutexLock guard(lock);
  auto& slot = files[file->path];
  replaced = std::exchange(slot, std::move(file));
}

void MemoryFileSystem::Unlink(const MemoryFile& file) {
  std::shared_ptr<MemoryFile> removed;
  absl::MutexLock guard(lock);
  auto entry = files.find(file.path);
  if (entry != files.end() && entry->second.get() == &file) {
    removed = std::move(entry->second);
    files.erase(entry);
  }
}

void MemoryFileSystem::AddFile(const std::string& path, data_ptr_t data,
                               idx_t size) {
  auto file = std::make_shared<MemoryFile>(std::string(Normalize(path)),
                                           Timestamp::GetCurrentTimestamp(),
                                           nullptr, nullptr);
  file->data = data;
  file->size.store(size, std::memory_order_relaxed);
  file->closed.store(true, std::memory_order_release);
  Install(std::move(file));
}

std::unique_ptr<FileHandle> MemoryFileSystem::OpenFile(
  const std::string& path, FileOpenFlags flags,
  optional_ptr<FileOpener> opener) {
  if (flags.OpenForWriting()) {
    throw NotImplementedException(
      "Files under %s are written through OpenFileWriter: \"%s\"", PREFIX,
      path);
  }
  auto file = FindExisting(path, "open", flags.ReturnNullIfNotExists());
  if (!file) {
    return nullptr;
  }
  return std::make_unique<MemoryFileHandle>(*this, std::move(file), flags);
}

std::unique_ptr<MemoryMappedFile> MemoryFileSystem::MemoryMapFile(
  const OpenFileInfo& path, FileOpenFlags flags, const MMapOptions& options,
  optional_ptr<FileOpener> opener) {
  if (flags.OpenForWriting()) {
    throw NotImplementedException("Files under %s are mapped read-only",
                                  PREFIX);
  }
  auto file = FindExisting(path.path, "open", flags.ReturnNullIfNotExists());
  if (!file) {
    return nullptr;
  }
  if (file->blocks) {
    throw NotImplementedException(
      "\"%s\" is held in external file cache blocks, which are read with "
      "OpenBlockFile",
      path.path);
  }
  RequireClosed(*file, "map");
  const auto size = file->size.load(std::memory_order_relaxed);
  if (!file->span) {
    auto result =
      std::make_unique<MemoryFileMapping>(file->path, flags, file->data, size);
    result->file = std::move(file);
    return std::move(result);
  }
  auto span = file->span;
  auto pin = irs::Runtime::Get().Buffers().Pin(span);
  auto result = std::make_unique<MemoryFileMapping>(file->path, flags,
                                                    pin.GetDataMutable(), size);
  result->file = std::move(file);
  result->pin = std::move(pin);
  return std::move(result);
}

std::shared_ptr<InputFile> MemoryFileSystem::OpenBlockFile(
  const std::string& path, optional_ptr<const WrittenFile>) {
  return FindExisting(path, "open", false)->blocks;
}

std::unique_ptr<FileWriter> MemoryFileSystem::OpenFileWriter(
  const std::string& path, optional_ptr<FileOpener> opener) {
  const auto name = std::string(Normalize(path));
  auto file = std::make_shared<MemoryFile>(
    name, Timestamp::GetCurrentTimestamp(),
    backing == MemoryFileBacking::BLOCKS
      ? irs::Runtime::Get().FileCache().CreateUnbackedFile(name)
      : nullptr,
    nullptr);
  Install(file);
  return std::make_unique<MemoryFileWriter>(*this, std::move(file));
}

void MemoryFileSystem::Compact(std::span<const std::string> paths) {
  irs::TrackedVector<std::shared_ptr<MemoryFile>> sources;
  for (auto& path : paths) {
    auto file = FindExisting(path, "compact", false);
    RequireClosed(*file, "compact");
    if (file->blocks) {
      sources.push_back(std::move(file));
    }
  }
  if (sources.empty()) {
    return;
  }
  auto& buffer_manager = irs::Runtime::Get().Buffers();
  irs::TrackedVector<std::shared_ptr<MemoryFile>> compacted;
  compacted.reserve(sources.size());
  for (auto& file : sources) {
    const auto size = file->size.load(std::memory_order_relaxed);
    auto span = buffer_manager.Allocate(MemoryTag::EXTERNAL_FILE_CACHE,
                                        std::max<idx_t>(size, 1), false);
    CopyRange(*file->blocks, 0, size, span.GetDataMutable());
    span.GetMemory().SetUsedSize(size);
    auto& packed = compacted.emplace_back(std::make_shared<MemoryFile>(
      file->path, file->created, nullptr, span.GetBlockHandle()));
    packed->size.store(size, std::memory_order_relaxed);
    packed->closed.store(true, std::memory_order_release);
  }
  irs::TrackedVector<std::shared_ptr<MemoryFile>> replaced;
  absl::MutexLock guard(lock);
  for (idx_t i = 0; i < compacted.size(); i++) {
    auto entry = files.find(compacted[i]->path);
    if (entry != files.end() && entry->second == sources[i]) {
      replaced.push_back(std::exchange(entry->second, std::move(compacted[i])));
    }
  }
}

void MemoryFileSystem::Clear() {
  decltype(files) removed;
  absl::MutexLock guard(lock);
  removed.swap(files);
}

void MemoryFileSystem::Read(FileHandle& handle_p, void* buffer,
                            int64_t nr_bytes, idx_t location) {
  auto& handle = downCast<MemoryFileHandle>(handle_p);
  auto& file = *handle.file;
  const auto size = file.size.load(std::memory_order_acquire);
  const auto bytes = NumericCast<idx_t>(nr_bytes);
  if (location + bytes > size) {
    throw IOException(
      "Could not read %llu bytes at %llu from \"%s\": it has %llu bytes", bytes,
      location, handle.path, size);
  }
  if (bytes == 0) {
    return;
  }
  auto target = data_ptr_cast(buffer);
  if (file.blocks) {
    CopyRange(*file.blocks, location, bytes, target);
    return;
  }
  RequireClosed(file, "read");
  if (file.span) {
    auto span = file.span;
    auto pin = irs::Runtime::Get().Buffers().Pin(span);
    memcpy(target, pin.Ptr() + location, bytes);
    return;
  }
  memcpy(target, file.data + location, bytes);
}

int64_t MemoryFileSystem::Read(FileHandle& handle_p, void* buffer,
                               int64_t nr_bytes) {
  auto& handle = downCast<MemoryFileHandle>(handle_p);
  const auto size = handle.file->size.load(std::memory_order_acquire);
  const auto bytes =
    handle.position >= size
      ? 0
      : std::min(NumericCast<idx_t>(nr_bytes), size - handle.position);
  if (bytes > 0) {
    Read(handle_p, buffer, NumericCast<int64_t>(bytes), handle.position);
  }
  handle.position += bytes;
  return NumericCast<int64_t>(bytes);
}

int64_t MemoryFileSystem::GetFileSize(FileHandle& handle) {
  return NumericCast<int64_t>(
    downCast<MemoryFileHandle>(handle).file->size.load(
      std::memory_order_acquire));
}

timestamp_t MemoryFileSystem::GetLastModifiedTime(FileHandle& handle) {
  return downCast<MemoryFileHandle>(handle).file->created;
}

FileType MemoryFileSystem::GetFileType(FileHandle& handle) {
  return FileType::FILE_TYPE_REGULAR;
}

FileExistence MemoryFileSystem::TryDirectoryExists(
  const std::string& directory, optional_ptr<FileOpener> opener,
  optional_ptr<ErrorData> error) {
  const auto prefix = DirectoryPrefix(Normalize(directory));
  absl::MutexLock guard(lock);
  for (const auto& entry : files) {
    if (entry.first.starts_with(prefix)) {
      return FileExistence::EXISTS;
    }
  }
  return FileExistence::MISSING;
}

void MemoryFileSystem::CreateDirectory(const std::string& directory,
                                       optional_ptr<FileOpener> opener) {}

void MemoryFileSystem::RemoveDirectory(const std::string& directory,
                                       optional_ptr<FileOpener> opener) {
  const auto prefix = DirectoryPrefix(Normalize(directory));
  irs::TrackedVector<std::shared_ptr<MemoryFile>> removed;
  absl::MutexLock guard(lock);
  absl::erase_if(files, [&](auto& entry) {
    if (!entry.first.starts_with(prefix)) {
      return false;
    }
    removed.push_back(std::move(entry.second));
    return true;
  });
}

bool MemoryFileSystem::ListFiles(
  const std::string& directory,
  const std::function<void(const std::string&, bool)>& callback,
  FileOpener* opener) {
  const auto prefix = DirectoryPrefix(Normalize(directory));
  irs::TrackedVector<std::pair<std::string, bool>> entries;
  {
    absl::MutexLock guard(lock);
    irs::TrackedFlatHashSet<std::string> subdirectories;
    for (const auto& file : files) {
      if (!file.first.starts_with(prefix)) {
        continue;
      }
      const auto rest = std::string_view(file.first).substr(prefix.size());
      const auto separator = rest.find('/');
      if (separator == std::string_view::npos) {
        entries.emplace_back(rest, false);
      } else if (const auto subdirectory = rest.substr(0, separator);
                 subdirectories.emplace(subdirectory).second) {
        entries.emplace_back(subdirectory, true);
      }
    }
  }
  for (auto& entry : entries) {
    callback(entry.first, entry.second);
  }
  return !entries.empty();
}

FileExistence MemoryFileSystem::TryFileExists(const std::string& filename,
                                              optional_ptr<FileOpener> opener,
                                              optional_ptr<ErrorData> error) {
  return Find(filename) ? FileExistence::EXISTS : FileExistence::MISSING;
}

void MemoryFileSystem::RemoveFile(const std::string& filename,
                                  optional_ptr<FileOpener> opener) {
  if (!TryRemoveFile(filename, opener)) {
    throw IOException(ErrnoInfo(ENOENT),
                      "Could not remove file \"%s\": No such file or directory",
                      filename);
  }
}

bool MemoryFileSystem::TryRemoveFile(const std::string& filename,
                                     optional_ptr<FileOpener> opener) {
  std::shared_ptr<MemoryFile> removed;
  absl::MutexLock guard(lock);
  auto entry = files.find(Normalize(filename));
  if (entry == files.end()) {
    return false;
  }
  removed = std::move(entry->second);
  files.erase(entry);
  return true;
}

void MemoryFileSystem::Seek(FileHandle& handle, idx_t location) {
  downCast<MemoryFileHandle>(handle).position = location;
}

idx_t MemoryFileSystem::SeekPosition(FileHandle& handle) {
  return downCast<MemoryFileHandle>(handle).position;
}

bool MemoryFileSystem::CanSeek() { return true; }

bool MemoryFileSystem::OnDiskFile(FileHandle& handle) { return false; }

}  // namespace duckdb
