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

#include "iresearch/store/storage.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <exception>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/database_file_opener.hpp>
#include <utility>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/log.hpp"

namespace irs {

void ReleasedSegmentList::Push(containers::OwnedString name, uint8_t kinds) {
  _kinds.push_back(kinds);
  absl::Cleanup undo = [&] noexcept { _kinds.pop_back(); };
  _names.push_back(std::move(name));
  std::move(undo).Cancel();
}

void ReleasedSegmentList::Append(ReleasedSegmentList&& other) {
  _kinds.append_range(other._kinds);
  absl::Cleanup undo = [&] noexcept { _kinds.resize(_names.size()); };
  _names.Append(std::move(other._names));
  std::move(undo).Cancel();
  other._kinds.clear();
}

void ReleasedSegmentList::EraseIf(
  absl::FunctionRef<bool(std::string_view name, uint8_t kinds)> erase) {
  size_t i = 0;
  size_t kept = 0;
  _names.EraseIf([&](const duckdb::string_t& name) {
    const auto kinds = _kinds[i++];
    if (erase(name.AsView(), kinds)) {
      return true;
    }
    _kinds[kept++] = kinds;
    return false;
  });
  _kinds.resize(kept);
}

void ReleasedSegments::Release(containers::OwnedString name, uint8_t kinds) {
  std::shared_ptr<const Released> released;
  if (kinds != 0) {
    absl::MutexLock lock{&_mutex};
    if (!_closed) {
      _segments.Push(std::move(name), kinds);
      released = _released;
    }
  }
  if (_held.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    Dropped dropped;
    ReleasedSegmentList segments;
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

ReleasedSegmentList ReleasedSegments::Take() {
  absl::MutexLock lock{&_mutex};
  return std::exchange(_segments, {});
}

void ReleasedSegments::Return(ReleasedSegmentList segments) {
  absl::MutexLock lock{&_mutex};
  _segments.Append(std::move(segments));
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
  ReleasedSegmentList segments;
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
  auto shared =
    MakeTrackedShared<const Released>(GlobalAccount(), std::move(released));
  absl::MutexLock lock{&_mutex};
  _released = std::move(shared);
}

FileTracker::FileTracker(duckdb::FileSystem& fs, std::string_view root,
                         std::string_view name, uint8_t kinds,
                         std::shared_ptr<ReleasedSegments> released)
  : _fs{fs},
    _root{root},
    _name{GlobalAccount(), name},
    _released{std::move(released)},
    _kinds{kinds} {
  if (_released) {
    _released->Acquire();
  }
}

FileTracker::~FileTracker() {
  if (_released) {
    _released->Release(std::move(_name), _kinds);
  }
}

SegmentFiles FileTracker::Written(uint64_t id) const noexcept {
  SegmentFiles files{.id = id};
  ForEachSetBit(_kinds, [&](uint32_t bit) {
    files.Add(static_cast<uint8_t>(1U << bit), id, _files[bit]);
  });
  return files;
}

void FileTracker::Remove() noexcept {
  RemoveIndexFiles(
    _fs, _root,
    SegmentFileNames(_name.View(), std::exchange(_kinds, 0), GlobalAccount()));
}

duckdb::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                                 const std::string& path) {
  duckdb::OpenFileInfo file{path};
  if (duckdb::DatabaseFileSystem::IsRemote(path)) {
    file.extended_info =
      duckdb::make_shared_ptr<duckdb::ExtendedOpenFileInfo>();
    file.extended_info->options.emplace("force_full_download",
                                        duckdb::Value::BOOLEAN(true));
  }
  return fs.OpenFile(file, duckdb::FileFlags::FILE_FLAGS_READ);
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

namespace {

bool RemoveNames(duckdb::FileSystem& fs, std::string_view root, size_t count,
                 absl::FunctionRef<std::string_view(size_t)> name) {
  if (count == 0) {
    return true;
  }
  try {
    duckdb::vector<std::string> paths;
    paths.reserve(count);
    for (size_t i = 0; i != count; ++i) {
      paths.push_back(fs.JoinPath(root, name(i)));
    }
    fs.RemoveFiles(paths);
    return true;
  } catch (const std::exception& e) {
    SDB_WARN(IRESEARCH, "Failed to remove index files of '", root,
             "': ", duckdb::ErrorData{e}.RawMessage());
    return false;
  }
}

}  // namespace

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names) {
  return RemoveNames(fs, root, names.size(),
                     [&](size_t i) -> std::string_view { return names[i]; });
}

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      const containers::TrackedStrings& names) {
  return RemoveNames(fs, root, names.size(),
                     [&](size_t i) { return names[i].AsView(); });
}

void RemoveReleased(duckdb::FileSystem& fs, std::string_view root,
                    ReleasedSegments& released) {
  auto segments = released.Take();
  containers::TrackedStrings names{GlobalAccount()};
  for (size_t i = 0; i != segments.size(); ++i) {
    AppendSegmentFileNames(names, segments.Name(i), segments.Kinds(i));
  }
  if (!RemoveIndexFiles(fs, root, names)) {
    released.Return(std::move(segments));
  }
}

}  // namespace irs
