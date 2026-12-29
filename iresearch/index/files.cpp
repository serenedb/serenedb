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

#include "iresearch/index/files.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <bit>
#include <exception>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"

namespace irs {

std::vector<std::string> SegmentFileNames(
  std::span<const ReleasedSegment> segments) {
  size_t count = 0;
  for (const auto& segment : segments) {
    count += std::popcount(segment.kinds);
  }
  std::vector<std::string> names;
  names.reserve(count);
  for (const auto& segment : segments) {
    const auto name = FileName(segment.id);
    ForEachSetBit(segment.kinds, [&](uint32_t bit) {
      names.push_back(FileName(name, static_cast<uint8_t>(1U << bit)));
    });
  }
  return names;
}

void ReleasedSegments::Release(uint64_t id, uint8_t kinds) {
  std::shared_ptr<const Released> released;
  if (kinds != 0) {
    absl::MutexLock lock{&_mutex};
    if (!_closed) {
      _segments.emplace_back(id, kinds);
      released = _released;
    }
  }
  if (_held.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    Dropped dropped;
    std::vector<ReleasedSegment> segments;
    {
      absl::MutexLock lock{&_mutex};
      dropped = std::exchange(_dropped, nullptr);
      if (dropped) {
        segments = std::exchange(_segments, {});
      }
    }
    if (dropped) {
      dropped(std::move(segments));
      return;
    }
  }
  if (released) {
    (*released)();
  }
}

std::vector<ReleasedSegment> ReleasedSegments::Take() {
  absl::MutexLock lock{&_mutex};
  return std::exchange(_segments, {});
}

void ReleasedSegments::Return(std::vector<ReleasedSegment> segments) {
  absl::MutexLock lock{&_mutex};
  _segments.append_range(segments);
}

bool ReleasedSegments::Empty() const {
  absl::MutexLock lock{&_mutex};
  return _segments.empty();
}

void ReleasedSegments::Close() {
  absl::MutexLock lock{&_mutex};
  _closed = true;
}

void ReleasedSegments::Drop(Dropped dropped) {
  std::vector<ReleasedSegment> segments;
  {
    absl::MutexLock lock{&_mutex};
    if (_held.load(std::memory_order_acquire) != 0) {
      _dropped = std::move(dropped);
      return;
    }
    segments = std::exchange(_segments, {});
  }
  dropped(std::move(segments));
}

void ReleasedSegments::OnRelease(Released released) {
  auto shared = std::make_shared<const Released>(std::move(released));
  absl::MutexLock lock{&_mutex};
  _released = std::move(shared);
}

FileTracker::FileTracker(duckdb::FileSystem& fs, std::string_view root,
                         std::string_view name)
  : _fs{fs}, _root{root}, _name{name} {}

FileTracker::FileTracker(duckdb::FileSystem& fs, std::string_view root,
                         uint64_t id, uint8_t kinds,
                         std::shared_ptr<ReleasedSegments> released)
  : _fs{fs},
    _root{root},
    _name{FileName(id)},
    _id{id},
    _released{std::move(released)},
    _kinds{kinds} {
  if (_released) {
    _released->Acquire();
  }
}

FileTracker::~FileTracker() {
  if (_released) {
    _released->Release(_id, Kinds());
  }
}

SegmentFiles FileTracker::Written(uint64_t id) const {
  SegmentFiles files{.id = id};
  ForEachSetBit(Kinds(), [&](uint32_t bit) {
    files.Add(static_cast<uint8_t>(1U << bit), id, _files[bit], _tags[bit]);
  });
  return files;
}

void FileTracker::Remove() noexcept {
  RemoveIndexFiles(
    _fs, _root,
    SegmentFileNames(_name, _kinds.exchange(0, std::memory_order_relaxed)));
}

std::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                              const std::string& path,
                                              bool missing_ok) {
  duckdb::OpenFileInfo file{path};
  if (duckdb::RuntimeFileSystem::IsRemote(path)) {
    file.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
    file.extended_info->options.emplace("force_full_download",
                                        duckdb::Value::BOOLEAN(true));
  }
  return fs.OpenFile(
    file, missing_ok ? duckdb::FileFlags::FILE_FLAGS_READ |
                         duckdb::FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS
                     : duckdb::FileFlags::FILE_FLAGS_READ);
}

void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                std::string_view content, bool durable) {
  WriteWhole(
    fs, path,
    [&](duckdb::FileHandle& handle) {
      handle.Write(duckdb::QueryContext{}, const_cast<char*>(content.data()),
                   content.size(), 0);
    },
    durable);
}

void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                absl::FunctionRef<void(duckdb::FileHandle&)> write,
                bool durable) {
  const bool remote = duckdb::Path::IsRemote(path);
  durable = durable && !remote;
  const auto target = durable ? absl::StrCat(path, kReplacingSuffix) : path;
  if (!remote) {
    fs.TryRemoveFile(target);
  }
  {
    const auto handle =
      fs.OpenFile(target, duckdb::FileFlags::FILE_FLAGS_WRITE |
                            duckdb::FileFlags::FILE_FLAGS_FILE_CREATE |
                            duckdb::FileFlags::FILE_FLAGS_PRIVATE);
    write(*handle);
    if (durable) {
      handle->Sync();
    }
    handle->Close();
  }
  if (!durable) {
    return;
  }
  absl::Cleanup drop_temp = [&]() noexcept {
    try {
      fs.TryRemoveFile(target);
    } catch (const std::exception& e) {
      SDB_WARN(GENERAL, "could not remove '", target,
               "': ", duckdb::ErrorData{e}.RawMessage());
    }
  };
  fs.MoveFile(target, path);
  std::move(drop_temp).Cancel();
  fs.SyncDirectory(fs.JoinPath(path, ".."));
}

void CreateWhole(duckdb::FileSystem& fs, const std::string& path,
                 absl::FunctionRef<void(duckdb::FileHandle&)> write) {
  const auto handle =
    fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE |
                        duckdb::FileFlags::FILE_FLAGS_FILE_CREATE |
                        duckdb::FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
  write(*handle);
  handle->Close();
}

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names) {
  if (names.empty()) {
    return true;
  }
  const duckdb::TaskScheduler::InterruptScope held;
  try {
    std::vector<std::string> paths;
    paths.reserve(names.size());
    for (const auto& name : names) {
      paths.push_back(fs.JoinPath(root, name));
    }
    fs.RemoveFiles(paths);
    return true;
  } catch (const std::exception& e) {
    SDB_WARN(IRESEARCH, "Failed to remove index files of '", root,
             "': ", duckdb::ErrorData{e}.RawMessage());
    return false;
  }
}

void RemoveReleased(duckdb::FileSystem& fs, std::string_view root,
                    ReleasedSegments& released) {
  auto segments = released.Take();
  if (!RemoveIndexFiles(fs, root, SegmentFileNames(segments))) {
    released.Return(std::move(segments));
  }
}

}  // namespace irs
