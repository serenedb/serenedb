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
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/open_file_info.hpp>
#include <duckdb/common/path.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/main/database_file_opener.hpp>
#include <exception>
#include <iterator>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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
  _segments.insert(_segments.end(), std::make_move_iterator(segments.begin()),
                   std::make_move_iterator(segments.end()));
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

namespace {

constexpr uint8_t kDirectKinds = kColFile | kDocFile;

class DirectWriter final : public duckdb::FileWriter {
 public:
  DirectWriter(duckdb::FileWriter& file, uint64_t& written) noexcept
    : _file{file}, _written{written} {}

  duckdb::FileWriteWindow Window() final { return _file.Window(); }
  void Commit(duckdb::idx_t nr_bytes, uint32_t crc32c) final {
    _file.Commit(nr_bytes, crc32c);
    _written += nr_bytes;
  }
  bool Append(duckdb::const_data_ptr_t data, duckdb::idx_t nr_bytes) final {
    if (!_file.Append(data, nr_bytes)) {
      return false;
    }
    _written += nr_bytes;
    return true;
  }
  void Close() final {}
  void Abort() noexcept final {}

 private:
  duckdb::FileWriter& _file;
  uint64_t& _written;
};

class StagedWriter final : public duckdb::FileWriter {
 public:
  explicit StagedWriter(duckdb::shared_ptr<duckdb::InputFile> file)
    : _appender{std::move(file)} {}

  duckdb::FileWriteWindow Window() final { return _appender.Window(); }
  void Commit(duckdb::idx_t nr_bytes, uint32_t) final {
    _appender.Commit(nr_bytes);
  }
  bool Append(duckdb::const_data_ptr_t, duckdb::idx_t) final { return false; }
  void Close() final { _appender.Finish(); }
  void Abort() noexcept final {}

 private:
  duckdb::ExternalFileCacheAppender _appender;
};

}  // namespace

SegmentFileWriter::SegmentFileWriter(duckdb::DatabaseInstance& db,
                                     duckdb::FileSystem& fs, std::string path)
  : _db{db}, _fs{fs}, _path{std::move(path)}, _file{fs.OpenFileWriter(_path)} {}

SegmentFileWriter::~SegmentFileWriter() {
  if (_file) {
    _file->Abort();
  }
}

duckdb::BufferedFileWriter SegmentFileWriter::Tail() {
  return {_fs, _path, std::make_unique<DirectWriter>(*_file, _written)};
}

void SegmentFileWriter::Pad(duckdb::BufferedFileWriter& tail, uint64_t base) {
  for (auto pad = -(base + tail.Position()) & (kStreamAlignment - 1); pad != 0;
       --pad) {
    tail.Write<uint8_t>(0);
  }
}

void SegmentFileWriter::Checksummed(duckdb::BufferedFileWriter& out,
                                    uint64_t bytes) {
  _crc = static_cast<uint32_t>(absl::ConcatCrc32c(
    absl::crc32c_t{_crc}, absl::crc32c_t{out.Checksum()}, bytes));
}

std::unique_ptr<duckdb::BufferedFileWriter> SegmentFileWriter::Open(
  uint8_t kind) {
  SDB_ENSURE(_file && (_used & kind) == 0 && (kind & kPartFiles) == 0,
             "segment file '", _path, "': stream ", KindIndex(kind),
             " opened twice");
  _used |= kind;
  const bool direct = (kind & kDirectKinds) != 0 && _direct == 0;
  if (kind == kColFile) {
    SDB_ENSURE(direct && _written == 0, "segment file '", _path,
               "': columns opened after other data");
  }
  if (!direct) {
    auto& staged = _staging[KindIndex(kind)];
    staged = duckdb::ExternalFileCache::Get(_db).CreateUnbackedFile(
      absl::StrCat(_path, ".", KindIndex(kind)));
    return std::make_unique<duckdb::BufferedFileWriter>(
      _fs, _path, std::make_unique<StagedWriter>(staged));
  }
  if (_written % kStreamAlignment != 0) {
    const auto base = _written;
    auto tail = Tail();
    Pad(tail, base);
    Checksummed(tail, tail.Position());
    tail.Close();
  }
  _direct = kind;
  _streams[KindIndex(kind)].offset = _written;
  return std::make_unique<duckdb::BufferedFileWriter>(
    _fs, _path, std::make_unique<DirectWriter>(*_file, _written));
}

duckdb::shared_ptr<duckdb::InputFile> SegmentFileWriter::Close(
  duckdb::BufferedFileWriter& out, uint8_t kind) {
  SDB_ASSERT((_used & kind) != 0);
  const auto size = out.Position();
  if (_direct != kind) {
    out.Close();
    auto file = std::move(_staging[KindIndex(kind)]);
    SDB_ASSERT(file && file->GetSize() == size);
    _placing.push_back({.kind = kind, .file = file});
    Place();
    return file;
  }
  Checksummed(out, size);
  out.Close();
  _direct = 0;
  _streams[KindIndex(kind)].size = size;
  Place();
  return _fs.OpenInputFile(_path, duckdb::MappedFileAccess::RANDOM);
}

void SegmentFileWriter::Place() {
  if (_direct != 0 || _placing.empty()) {
    return;
  }
  const auto base = _written;
  auto tail = Tail();
  for (const auto& [kind, file] : _placing) {
    Pad(tail, base);
    auto& stream = _streams[KindIndex(kind)];
    stream.offset = base + tail.Position();
    stream.size = file->GetSize();
    const auto block = file->BlockSize();
    for (uint64_t at = 0; at < stream.size; at += block) {
      const auto pin = file->Pin(at, std::min(block, stream.size - at));
      tail.WriteData(pin.Ptr(), pin.Size());
    }
  }
  Checksummed(tail, tail.Position());
  tail.Close();
  _placing.clear();
}

void SegmentFileWriter::SetMeta(uint8_t part, std::string meta) {
  SDB_ASSERT(part == kColPart || part == kIdxPart);
  _metas[part == kColPart ? 0 : 1] = std::move(meta);
}

FileSizes SegmentFileWriter::Finish(FooterWriter footer) {
  SDB_ENSURE(_file && _direct == 0, "segment file '", _path,
             "' finished while a stream is written into it");
  Place();
  auto tail = Tail();
  const auto length = footer(tail, _crc);
  tail.Close();
  _file->Close();
  _file.reset();
  return {.file = _written, .footer = length};
}

FileTracker::FileTracker(duckdb::FileSystem& fs, std::string_view root,
                         std::string_view name, uint8_t kinds,
                         std::shared_ptr<ReleasedSegments> released)
  : _fs{fs},
    _root{root},
    _name{name},
    _released{std::move(released)},
    _kinds{kinds} {
  if (_released) {
    _released->Acquire();
  }
}

FileTracker::~FileTracker() {
  if (_released) {
    _released->Release(std::move(_name),
                       _kinds | (_file_created ? kColPart : 0));
  }
}

SegmentFileWriter& FileTracker::File() {
  SDB_ASSERT(_db);
  if (!_file) {
    _file = std::make_unique<SegmentFileWriter>(
      *_db, _fs, _fs.JoinPath(_root, FileName(_name, kPartExt)));
    _file_created = true;
  }
  return *_file;
}

void FileTracker::Finish(SegmentFileWriter::FooterWriter footer) {
  SDB_ASSERT(_file && !_file->Finished());
  const auto metas = _file->Metas();
  const uint8_t parts =
    (metas[0].empty() ? 0 : kColPart) | (metas[1].empty() ? 0 : kIdxPart);
  if (parts == 0) {
    Remove();
    return;
  }
  const auto sizes = _file->Finish(footer);
  _kinds |= parts;
  for (const auto part : {kColPart, kIdxPart}) {
    if ((parts & part) != 0) {
      _files[KindIndex(part)] = sizes;
    }
  }
  _bytes += sizes.file;
}

void FileTracker::Remove() noexcept {
  _file.reset();
  const uint8_t file = std::exchange(_file_created, false) ? kColPart : 0;
  RemoveIndexFiles(_fs, _root,
                   SegmentFileNames(_name, std::exchange(_kinds, 0) | file));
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

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names) {
  if (names.empty()) {
    return true;
  }
  try {
    duckdb::vector<std::string> paths;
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
    for (auto& name : SegmentFileNames(segment.name, segment.kinds)) {
      names.push_back(std::move(name));
    }
  }
  if (!RemoveIndexFiles(fs, root, names)) {
    released.Return(std::move(segments));
  }
}

}  // namespace irs
