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

#include "iresearch/io/buffer/block_copy_store.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/dynamic_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/temporary_file_manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/log/log.hpp"

namespace duckdb {
namespace {

//! What a copy starts with; the block follows. The checksum covers the copy's
//! name and the block
struct CopyHeader {
  static constexpr uint32_t MAGIC = 0x32504342;
  uint32_t magic;
  absl::crc32c_t checksum;
};

absl::crc32c_t Checksum(const BlockCopyName& name, FileBuffer& buffer) {
  return absl::ExtendCrc32c(
    absl::ComputeCrc32c(
      {reinterpret_cast<const char*>(&name), sizeof(BlockCopyName)}),
    {const_char_ptr_cast(buffer.InternalBuffer()), buffer.AllocSize()});
}

void RemoveCopy(const std::string& path) noexcept {
  try {
    irs::Runtime::Get().Files().TryRemoveFile(path);
  } catch (const std::exception& e) {
    SDB_WARN(GENERAL, "could not remove '", path, "': ", e.what());
  }
}

}  // namespace

BlockCopyStore::BlockCopyStore(const std::string& temp_directory_p,
                               TemporaryFileManager& files_p,
                               std::string staging_prefix_p)
  : files(files_p),
    temp_directory(temp_directory_p),
    directory(
      irs::Runtime::Get().Files().JoinPath(temp_directory_p, DIRECTORY)),
    staging_prefix(std::move(staging_prefix_p)),
    entries(BufferPool::Get().GetSpillAllocator()) {}

std::string BlockCopyStore::PathOf(const BlockCopyName& name) const {
  return irs::Runtime::Get().Files().JoinPath(directory, name.ToString());
}

BlockCopyStore::~BlockCopyStore() {
  BufferPool::Get()
    .evicted_data_per_tag[uint8_t(MemoryTag::EXTERNAL_FILE_CACHE)] -= bytes;
}

void BlockCopyStore::Load(idx_t limit) {
  auto& fs = irs::Runtime::Get().Files();
  if (!fs.DirectoryExists(directory)) {
    return;
  }
  struct Found {
    BlockCopyName name;
    idx_t size;
    timestamp_t modified;
  };
  auto& allocator = BufferPool::Get().GetSpillAllocator();
  irs::TrackedVector<Found> found{allocator};
  irs::TrackedVector<std::string> strays{allocator};
  fs.ListFiles(directory, [&](OpenFileInfo& info) {
    if (FileSystem::IsDirectory(info)) {
      return;
    }
    auto path = fs.JoinPath(directory, info.path);
    const auto& listed = info.extended_info;
    Found copy;
    if (!BlockCopyName::TryParse(info.path, copy.name) || copy.name.OfRun()) {
      copy.size = 0;
    } else if (listed && listed->file_size.IsValid() && listed->last_modified) {
      copy.size = listed->file_size.GetIndex();
      copy.modified = *listed->last_modified;
    } else {
      const auto stats = fs.GetStatsIfExists(path);
      copy.size = stats && stats->file_size > 0 ? idx_t(stats->file_size) : 0;
      copy.modified = stats ? stats->last_modification_time : timestamp_t();
    }
    if (copy.size < sizeof(CopyHeader)) {
      strays.push_back(std::move(path));
      return;
    }
    found.push_back(copy);
  });
  absl::c_sort(found, [](const Found& a, const Found& b) {
    return a.modified < b.modified;
  });
  idx_t total = 0;
  for (auto& copy : found) {
    total += copy.size;
  }
  const auto room = files.GetMaxSwapSpace().GetIndex() -
                    std::min(files.GetMaxSwapSpace().GetIndex(),
                             files.GetTotalUsedSpaceInBytes());
  idx_t kept = 0;
  for (; kept < found.size() && total > std::min(limit, room); kept++) {
    total -= found[kept].size;
    strays.push_back(PathOf(found[kept].name));
  }
  for (const auto& path : strays) {
    RemoveCopy(path);
  }
  files.IncreaseSizeOnDisk(total);
  absl::MutexLock guard(lock);
  has_directory = true;
  absl::Cleanup rollback = [&] {
    entries.clear();
    oldest = newest = nullptr;
    files.DecreaseSizeOnDisk(total);
  };
  for (; kept < found.size(); kept++) {
    auto& copy = found[kept];
    const auto [it, inserted] =
      entries.try_emplace(copy.name, Entry{copy.size, 0, 0});
    if (inserted) {
      AppendUnheld(*it);
    }
  }
  std::move(rollback).Cancel();
  BufferPool::Get()
    .evicted_data_per_tag[uint8_t(MemoryTag::EXTERNAL_FILE_CACHE)] += total;
  bytes = total;
}

void BlockCopyStore::AppendUnheld(Entry::Node& node) {
  node.second.older = newest;
  if (newest) {
    newest->second.newer = &node;
  } else {
    oldest = &node;
  }
  newest = &node;
}

void BlockCopyStore::UnlinkUnheld(Entry& entry) {
  if (entry.older) {
    entry.older->second.newer = entry.newer;
  } else {
    oldest = entry.newer;
  }
  if (entry.newer) {
    entry.newer->second.older = entry.older;
  } else {
    newest = entry.older;
  }
  entry.older = nullptr;
  entry.newer = nullptr;
}

void BlockCopyStore::HoldLocked(Entries::iterator entry) {
  if (entry->second.holds++ == 0) {
    UnlinkUnheld(entry->second);
  }
}

void BlockCopyStore::EraseLocked(Entries::iterator entry) {
  if (entry->second.holds == 0) {
    UnlinkUnheld(entry->second);
  }
  bytes -= entry->second.size;
  BufferPool::Get()
    .evicted_data_per_tag[uint8_t(MemoryTag::EXTERNAL_FILE_CACHE)] -=
    entry->second.size;
  files.DecreaseSizeOnDisk(entry->second.size);
  entries.erase(entry);
}

template<typename RESERVES>
bool BlockCopyStore::MakeRoomLocked(const RESERVES& reserves) {
  while (!reserves()) {
    if (!oldest) {
      return false;
    }
    const auto name = oldest->first;
    EraseLocked(entries.find(name));
    RemoveCopy(PathOf(name));
  }
  return true;
}

bool BlockCopyStore::TryMakeRoom(idx_t needed) {
  absl::MutexLock guard(lock);
  if (files.GetTotalUsedSpaceInBytes() + needed >
      files.GetMaxSwapSpace().GetIndex() + bytes) {
    return false;
  }
  const auto reserves = [&] { return files.TryIncreaseSizeOnDisk(needed); };
  if (MakeRoomLocked(reserves)) {
    return true;
  }
  for (auto entry = entries.begin(); entry != entries.end();) {
    const auto current = entry++;
    if (current->second.write != 0) {
      continue;
    }
    const auto path = PathOf(current->first);
    EraseLocked(current);
    RemoveCopy(path);
    if (reserves()) {
      return true;
    }
  }
  return false;
}

bool BlockCopyStore::Contains(const BlockCopyName& name) const {
  absl::MutexLock guard(lock);
  return entries.contains(name);
}

bool BlockCopyStore::Hold(const BlockCopyName& name) {
  absl::MutexLock guard(lock);
  const auto entry = entries.find(name);
  if (entry == entries.end() || entry->second.write != 0) {
    return false;
  }
  HoldLocked(entry);
  return true;
}

void BlockCopyStore::Release(const BlockCopyName& name) {
  absl::MutexLock guard(lock);
  const auto entry = entries.find(name);
  if (entry == entries.end() || entry->second.holds == 0) {
    return;
  }
  if (entry->second.holds > 1) {
    --entry->second.holds;
    return;
  }
  if (name.OfRun()) {
    EraseLocked(entry);
    RemoveCopy(PathOf(name));
    return;
  }
  entry->second.holds = 0;
  AppendUnheld(*entry);
}

bool BlockCopyStore::TryWrite(QueryContext context, const BlockCopyName& name,
                              FileBuffer& buffer, idx_t limit) {
  auto& fs = irs::Runtime::Get().Files();
  const auto size = sizeof(CopyHeader) + buffer.AllocSize();
  idx_t write;
  {
    absl::MutexLock guard(lock);
    write = writes + 1;
    const auto [entry, is_new] =
      entries.try_emplace(name, Entry{size, 1, write});
    if (!is_new) {
      // another block of the same bytes wrote them, or is writing them
      HoldLocked(entry);
      return true;
    }
    absl::Cleanup forget = [&] { entries.erase(entry); };
    if (size > limit) {
      return false;
    }
    if (!has_directory) {
      fs.CreateDirectory(directory);
      has_directory = true;
    }
    if (!MakeRoomLocked([&] {
          return bytes + size <= limit && files.TryIncreaseSizeOnDisk(size);
        })) {
      return false;
    }
    std::move(forget).Cancel();
    writes = write;
    bytes += size;
    BufferPool::Get()
      .evicted_data_per_tag[uint8_t(MemoryTag::EXTERNAL_FILE_CACHE)] += size;
  }
  const auto path = PathOf(name);
  const auto staging =
    fs.JoinPath(temp_directory, absl::StrCat(staging_prefix, "copy-", write));
  bool written = false;
  absl::Cleanup finish = [&] {
    absl::MutexLock guard(lock);
    if (!written) {
      has_directory = false;
      RemoveCopy(staging);
    }
    const auto entry = entries.find(name);
    const bool gone = entry == entries.end();
    const bool mine = !gone && entry->second.write == write;
    if (written && mine) {
      entry->second.write = 0;
      return;
    }
    if (mine) {
      EraseLocked(entry);
    }
    if (gone || mine) {
      // nothing names the file: the copy went while it was written, or the
      // write failed
      RemoveCopy(path);
    }
  };
  ABSL_ANNOTATE_MEMORY_IS_INITIALIZED(buffer.InternalBuffer(),
                                      buffer.AllocSize());
  CopyHeader header{
    .magic = CopyHeader::MAGIC,
    .checksum = Checksum(name, buffer),
  };
  auto handle = fs.OpenFile(staging, FileFlags::FILE_FLAGS_WRITE |
                                       FileFlags::FILE_FLAGS_FILE_CREATE |
                                       FileFlags::FILE_FLAGS_DISABLE_LOGGING);
  handle->Write(context, &header, sizeof(header), 0);
  buffer.Write(context, *handle, sizeof(header));
  handle->Close();
  fs.MoveFile(staging, path);
  written = true;
  return true;
}

std::unique_ptr<FileBuffer> BlockCopyStore::Read(
  QueryContext context, const BlockCopyName& name, FileBufferType type,
  idx_t alloc_size, std::unique_ptr<FileBuffer> reusable_buffer) {
  auto& fs = irs::Runtime::Get().Files();
  std::unique_ptr<FileBuffer> result;
  try {
    auto handle =
      fs.OpenFile(PathOf(name), FileFlags::FILE_FLAGS_READ |
                                  FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS |
                                  FileFlags::FILE_FLAGS_DISABLE_LOGGING);
    CopyHeader header;
    if (handle && handle->GetFileSize() == sizeof(header) + alloc_size) {
      handle->Read(context, &header, sizeof(header), 0);
      if (header.magic == CopyHeader::MAGIC) {
        auto buffer = irs::Runtime::Get().Buffers().ConstructManagedBuffer(
          alloc_size, 0, std::move(reusable_buffer), type);
        buffer->Read(context, *handle, sizeof(header));
        if (Checksum(name, *buffer) == header.checksum) {
          result = std::move(buffer);
        }
      }
    }
  } catch (const irs::SqlError&) {
    // a copy that cannot be read is fetched again
  } catch (const irs::InsufficientResources&) {
  }
  if (!result) {
    Remove(name);
  }
  return result;
}

void BlockCopyStore::Remove(const BlockCopyName& name) {
  absl::MutexLock guard(lock);
  const auto entry = entries.find(name);
  if (entry != entries.end()) {
    EraseLocked(entry);
  }
  RemoveCopy(PathOf(name));
}

idx_t BlockCopyStore::Bytes() const {
  absl::MutexLock guard(lock);
  return bytes;
}

}  // namespace duckdb
