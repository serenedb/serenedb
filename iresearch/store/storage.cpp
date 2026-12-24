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
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/database_file_opener.hpp>
#include <iterator>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/log.hpp"

namespace irs {

void ReleasedSegments::Release(std::string name, uint8_t kinds) {
  std::shared_ptr<const Released> released;
  if (kinds != 0) {
    absl::MutexLock lock{&_mutex};
    if (!_closed) {
      _segments.emplace_back(std::move(name), kinds);
      released = _released;
    }
  }
  if (_held.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    Dropped dropped;
    {
      absl::MutexLock lock{&_mutex};
      dropped = std::exchange(_dropped, nullptr);
    }
    if (dropped) {
      dropped();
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
  _segments.insert(_segments.end(), std::make_move_iterator(segments.begin()),
                   std::make_move_iterator(segments.end()));
}

bool ReleasedSegments::Empty() const {
  absl::MutexLock lock{&_mutex};
  return _segments.empty();
}

bool ReleasedSegments::Closed() const {
  absl::MutexLock lock{&_mutex};
  return _closed;
}

void ReleasedSegments::Close() {
  absl::MutexLock lock{&_mutex};
  _closed = true;
}

void ReleasedSegments::Drop(Dropped dropped) {
  {
    absl::MutexLock lock{&_mutex};
    if (_held.load(std::memory_order_acquire) != 0) {
      _dropped = std::move(dropped);
      return;
    }
  }
  dropped();
}

void ReleasedSegments::OnRelease(Released released) {
  auto shared = std::make_shared<const Released>(std::move(released));
  absl::MutexLock lock{&_mutex};
  _released = std::move(shared);
}

SharedSegment::~SharedSegment() {
  _registry->Release(*this, _keep.load(std::memory_order_relaxed) ? 0 : _kinds);
}

std::shared_ptr<SharedSegment> SegmentRegistry::Acquire(uint64_t number,
                                                        uint8_t kinds) {
  absl::MutexLock lock{&_mutex};
  auto& live = _live[PartKey(number, kinds)];
  if (auto segment = live.weak.lock()) {
    return segment;
  }
  const auto name = FileName(number);
  std::erase_if(_segments, [&](const ReleasedSegment& released) {
    return released.name == name && released.kinds == kinds;
  });
  auto segment =
    std::make_shared<SharedSegment>(shared_from_this(), number, kinds);
  live = {.segment = segment.get(), .weak = segment};
  return segment;
}

void SegmentRegistry::Release(const SharedSegment& segment,
                              uint8_t kinds) noexcept {
  std::shared_ptr<const Released> released;
  {
    absl::MutexLock lock{&_mutex};
    const auto it = _live.find(PartKey(segment.Number(), segment.Kinds()));
    if (it == _live.end() || it->second.segment != &segment) {
      return;
    }
    _live.erase(it);
    if (kinds == 0) {
      return;
    }
    _segments.emplace_back(FileName(segment.Number()), kinds);
    released = _released;
  }
  if (released) {
    (*released)();
  }
}

std::vector<ReleasedSegment> SegmentRegistry::Take() {
  absl::MutexLock lock{&_mutex};
  return std::exchange(_segments, {});
}

void SegmentRegistry::Return(std::vector<ReleasedSegment> segments) {
  absl::MutexLock lock{&_mutex};
  _segments.insert(_segments.end(), std::make_move_iterator(segments.begin()),
                   std::make_move_iterator(segments.end()));
}

bool SegmentRegistry::Empty() const {
  absl::MutexLock lock{&_mutex};
  return _segments.empty();
}

void SegmentRegistry::OnRelease(Released released) {
  auto shared = std::make_shared<const Released>(std::move(released));
  absl::MutexLock lock{&_mutex};
  _released = std::move(shared);
}

FileTracker::FileTracker(duckdb::FileSystem& fs, std::string_view root,
                         std::string_view name, uint8_t kinds,
                         std::shared_ptr<ReleasedSegments> released,
                         std::shared_ptr<SegmentRegistry> registry)
  : _fs{fs},
    _root{root},
    _name{name},
    _released{std::move(released)},
    _registry{std::move(registry)},
    _kinds{kinds} {
  if (_released) {
    _released->Acquire();
  }
}

FileTracker::~FileTracker() {
  if (_registry && Kinds() != 0) {
    _registry->Return({{.name = _name, .kinds = Kinds()}});
    Disown();
  }
  if (_released) {
    _released->Release(std::move(_name), Kinds());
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
  if (RemoveIndexFiles(_fs, _root, SegmentFileNames(_name, Kinds()))) {
    Disown();
  }
}

std::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                              const std::string& path,
                                              bool missing_ok) {
  duckdb::OpenFileInfo file{path};
  if (duckdb::DatabaseFileSystem::IsRemote(path)) {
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

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names) {
  if (names.empty()) {
    return true;
  }
  SDB_IF_FAILURE("storage_removal_fails") { return false; }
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
  std::vector<std::string> names;
  for (const auto& segment : segments) {
    auto files = SegmentFileNames(segment.name, segment.kinds);
    irs::containers::ReserveMore(names, files.size());
    for (auto& name : files) {
      names.push_back(std::move(name));
    }
  }
  if (!RemoveIndexFiles(fs, root, names)) {
    released.Return(std::move(segments));
  }
}

}  // namespace irs
