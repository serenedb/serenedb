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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/open_file_info.hpp>
#include <duckdb/common/path.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/main/database_file_opener.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <exception>
#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <utility>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

void ReleasedSegments::Release(std::vector<std::string> files) {
  std::shared_ptr<const Released> released;
  if (!files.empty()) {
    absl::MutexLock lock{&_mutex};
    if (!_closed) {
      _files.insert(_files.end(), std::make_move_iterator(files.begin()),
                    std::make_move_iterator(files.end()));
      released = _released;
    }
  }
  if (_held.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    Dropped dropped;
    std::vector<std::string> dropped_files;
    {
      absl::MutexLock lock{&_mutex};
      dropped = std::exchange(_dropped, nullptr);
      if (dropped) {
        dropped_files = std::exchange(_files, {});
      }
    }
    if (dropped) {
      dropped(std::move(dropped_files));
      return;
    }
  }
  if (released) {
    (*released)();
  }
}

std::vector<std::string> ReleasedSegments::Take() {
  absl::MutexLock lock{&_mutex};
  return std::exchange(_files, {});
}

void ReleasedSegments::Return(std::vector<std::string> files) {
  absl::MutexLock lock{&_mutex};
  _files.insert(_files.end(), std::make_move_iterator(files.begin()),
                std::make_move_iterator(files.end()));
}

bool ReleasedSegments::Empty() const {
  absl::MutexLock lock{&_mutex};
  return _files.empty();
}

void ReleasedSegments::Close() {
  absl::MutexLock lock{&_mutex};
  _closed = true;
}

void ReleasedSegments::Drop(Dropped dropped) {
  std::vector<std::string> files;
  {
    absl::MutexLock lock{&_mutex};
    if (_held.load(std::memory_order_acquire) != 0) {
      _dropped = std::move(dropped);
      return;
    }
    files = std::exchange(_files, {});
  }
  dropped(std::move(files));
}

void ReleasedSegments::OnRelease(Released released) {
  auto shared = std::make_shared<const Released>(std::move(released));
  absl::MutexLock lock{&_mutex};
  _released = std::move(shared);
}

class ChunkWriter final : public duckdb::FileWriter {
 public:
  ChunkWriter(SegmentFileWriter& file, size_t stream)
    : _file{file}, _stream{stream} {}

  duckdb::FileWriteWindow Window() final {
    if (!_chunk.get()) {
      _chunk = _file.AllocateChunk();
    }
    return {_chunk.get() + _filled, kChunkBytes - _filled};
  }

  void Commit(duckdb::idx_t nr_bytes, uint32_t crc32c) final {
    SDB_ASSERT(_filled + nr_bytes <= kChunkBytes);
    _crc = static_cast<uint32_t>(absl::ConcatCrc32c(
      absl::crc32c_t{_crc}, absl::crc32c_t{crc32c}, nr_bytes));
    _filled += nr_bytes;
    if (_filled == kChunkBytes) {
      Flush();
    }
  }

  bool Append(duckdb::const_data_ptr_t, duckdb::idx_t) final { return false; }

  void Close() final {
    if (_filled != 0) {
      Flush();
    }
    _chunk.Reset();
  }

  void Abort() noexcept final { _chunk.Reset(); }

 private:
  void Flush() {
    _file.AppendChunk(_stream, _chunk.get(), _filled, _crc);
    _filled = 0;
    _crc = 0;
  }

  SegmentFileWriter& _file;
  size_t _stream;
  duckdb::AllocatedData _chunk;
  uint64_t _filled = 0;
  uint32_t _crc = 0;
};

SegmentFileWriter::SegmentFileWriter(duckdb::DatabaseInstance& db,
                                     duckdb::FileSystem& fs, std::string path)
  : _db{db}, _fs{fs}, _path{std::move(path)}, _file{fs.OpenFileWriter(_path)} {}

SegmentFileWriter::~SegmentFileWriter() {
  if (_file) {
    _file->Abort();
  }
}

duckdb::AllocatedData SegmentFileWriter::AllocateChunk() {
  return duckdb::BufferManager::GetBufferManager(_db)
    .GetBufferAllocator()
    .Allocate(kChunkBytes);
}

std::unique_ptr<duckdb::BufferedFileWriter> SegmentFileWriter::Open(
  StreamKey key) {
  SDB_ENSURE(_file, "segment file '", _path, "' is finished");
  SDB_ENSURE(
    absl::c_none_of(
      _streams, [&](const StreamChunks& stream) { return stream.key == key; }),
    "segment file '", _path, "': stream ", magic_enum::enum_name(key.kind),
    " of field ", key.field, " opened twice");
  _streams.push_back({.key = key});
  _open.push_back(true);
  return std::make_unique<duckdb::BufferedFileWriter>(
    _fs, _path, std::make_unique<ChunkWriter>(*this, _streams.size() - 1));
}

void SegmentFileWriter::Close(StreamKey key, duckdb::BufferedFileWriter& out) {
  const auto size = out.Position();
  out.Close();
  const auto it = absl::c_find_if(
    _streams, [&](const StreamChunks& stream) { return stream.key == key; });
  SDB_ENSURE(
    it != _streams.end() && _open[it - _streams.begin()] && it->size == size,
    "segment file '", _path, "': closed stream ",
    magic_enum::enum_name(key.kind), " of field ", key.field, " of ", size,
    " bytes it did not open");
  _open[it - _streams.begin()] = false;
}

void SegmentFileWriter::AppendChunk(size_t stream,
                                    duckdb::const_data_ptr_t data,
                                    uint64_t size, uint32_t crc32c) {
  absl::MutexLock lock{&_mutex};
  Pad();
  auto& written = _streams[stream];
  SDB_ASSERT(written.size % kChunkBytes == 0);
  written.chunks.push_back(_written);
  written.size += size;
  Append(data, size, crc32c);
}

void SegmentFileWriter::Append(duckdb::const_data_ptr_t data, uint64_t size,
                               uint32_t crc32c) {
  _crc = static_cast<uint32_t>(
    absl::ConcatCrc32c(absl::crc32c_t{_crc}, absl::crc32c_t{crc32c}, size));
  _written += size;
  if (_file->Append(data, size)) {
    return;
  }
  while (size != 0) {
    const auto window = _file->Window();
    const auto n = std::min<uint64_t>(window.size, size);
    std::memcpy(window.data, data, n);
    _file->Commit(n, static_cast<uint32_t>(absl::ComputeCrc32c(
                       {reinterpret_cast<const char*>(data), n})));
    data += n;
    size -= n;
  }
}

void SegmentFileWriter::Pad() {
  static constexpr duckdb::data_t kZeros[kChunkAlignment] = {};
  if (const auto pad = -_written & (kChunkAlignment - 1); pad != 0) {
    Append(kZeros, pad,
           static_cast<uint32_t>(absl::ComputeCrc32c(
             {reinterpret_cast<const char*>(kZeros), pad})));
  }
}

duckdb::shared_ptr<duckdb::InputFile> SegmentFileWriter::Read(StreamKey key) {
  const auto it = absl::c_find_if(
    _streams, [&](const StreamChunks& stream) { return stream.key == key; });
  if (it == _streams.end() || it->size == 0) {
    return nullptr;
  }
  SDB_ASSERT(!_open[it - _streams.begin()]);
  const duckdb::shared_ptr<duckdb::InputFile> files[] = {
    _fs.OpenInputFile(_path, duckdb::MappedFileAccess::RANDOM)};
  const FileStream streams[] = {{.stream = &*it}};
  return OpenStreams(_db, files, streams, _path).file;
}

FileSizes SegmentFileWriter::Finish() {
  SDB_ENSURE(_file, "segment file '", _path, "' finished twice");
  SDB_ENSURE(absl::c_none_of(_open, [](bool open) { return open; }),
             "segment file '", _path,
             "' finished while a stream is written into it");
  std::erase_if(_streams,
                [](const StreamChunks& stream) { return stream.size == 0; });
  absl::c_sort(_streams, [](const StreamChunks& a, const StreamChunks& b) {
    return a.key < b.key;
  });
  _open.assign(_streams.size(), false);
  absl::MutexLock lock{&_mutex};
  struct DirectWriter final : duckdb::FileWriter {
    explicit DirectWriter(SegmentFileWriter& file) noexcept : file{file} {}

    duckdb::FileWriteWindow Window() final {
      return {buffer.data() + used, buffer.size() - used};
    }
    void Commit(duckdb::idx_t nr_bytes, uint32_t crc32c) final {
      used += nr_bytes;
      crc = static_cast<uint32_t>(absl::ConcatCrc32c(
        absl::crc32c_t{crc}, absl::crc32c_t{crc32c}, nr_bytes));
      if (used == buffer.size()) {
        Flush();
      }
    }
    bool Append(duckdb::const_data_ptr_t, duckdb::idx_t) final { return false; }
    void Close() final { Flush(); }
    void Abort() noexcept final {}

    void Flush() ABSL_NO_THREAD_SAFETY_ANALYSIS {
      if (used != 0) {
        file.Append(buffer.data(), used, crc);
      }
      used = 0;
      crc = 0;
    }

    SegmentFileWriter& file;
    std::array<duckdb::data_t, 4096> buffer;
    uint64_t used = 0;
    uint32_t crc = 0;
  };
  const auto data_crc32c = _crc;
  duckdb::BufferedFileWriter out{_fs, _path,
                                 std::make_unique<DirectWriter>(*this)};
  const auto footer = format_utils::WriteSegmentFile(out, data_crc32c, _streams,
                                                     _columns, _index);
  out.Close();
  _file->Close();
  _file.reset();
  return {.file = _written, .footer = footer};
}

FileTracker::FileTracker(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                         std::string_view root, uint64_t id, uint64_t number,
                         std::shared_ptr<ReleasedSegments> released)
  : _db{db},
    _fs{fs},
    _root{root},
    _id{id},
    _number{number},
    _released{std::move(released)} {
  if (_released) {
    _released->Acquire();
  }
}

FileTracker::~FileTracker() {
  _file.reset();
  if (_released) {
    std::vector<std::string> files;
    if (_created) {
      files.push_back(Name());
    }
    _released->Release(std::move(files));
  }
}

std::string FileTracker::Path() const { return _fs.JoinPath(_root, Name()); }

SegmentFileWriter& FileTracker::File() {
  if (!_file) {
    SDB_ENSURE(!_created, "segment file '", Name(), "' written twice");
    _file = std::make_unique<SegmentFileWriter>(_db, _fs, Path());
    _created = true;
  }
  return *_file;
}

void FileTracker::Finish() {
  if (!_file || _file->Finished()) {
    return;
  }
  if (!_file->HasColumns() && !_file->HasIndex()) {
    Remove();
    return;
  }
  _sizes = _file->Finish();
}

void FileTracker::Remove() noexcept {
  _file.reset();
  _sizes = {};
  if (std::exchange(_created, false)) {
    const std::string names[] = {Name()};
    RemoveIndexFiles(_fs, _root, names);
  }
}

StreamView OpenStreams(
  duckdb::DatabaseInstance& db,
  std::span<const duckdb::shared_ptr<duckdb::InputFile>> files,
  std::span<const FileStream> streams, std::string_view name) {
  StreamView view;
  std::vector<duckdb::FileSlice> slices;
  for (const auto& [file, stream] : streams) {
    view.ranges.push_back({
      .field = stream->key.field,
      .file = file,
      .offset = slices.size() * kChunkBytes,
      .size = stream->size,
    });
    for (size_t i = 0; i != stream->chunks.size(); ++i) {
      slices.push_back({
        .file = file,
        .offset = stream->chunks[i],
        .size = std::min(kChunkBytes, stream->size - i * kChunkBytes),
      });
    }
  }
  if (!slices.empty()) {
    view.file = duckdb::ExternalFileCache::Get(db).OpenSlices(
      files, slices, kChunkBytes,
      absl::StrCat(name, "#",
                   magic_enum::enum_name(streams.front().stream->key.kind)));
  }
  return view;
}

const StreamRange* StreamView::Find(field_id field) const noexcept {
  const auto it = absl::c_lower_bound(
    ranges, field,
    [](const StreamRange& range, field_id id) { return range.field < id; });
  return it == ranges.end() || it->field != field ? nullptr : &*it;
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
  auto files = released.Take();
  if (!RemoveIndexFiles(fs, root, files)) {
    released.Return(std::move(files));
  }
}

}  // namespace irs
