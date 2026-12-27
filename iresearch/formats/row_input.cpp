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

#include "iresearch/formats/row_input.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <bit>

#include "iresearch/common/file_system.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer.hpp"
#include "iresearch/formats/row_stream.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"

namespace duckdb {
namespace {

using MappedRowBuffer = HeldRowBuffer<std::shared_ptr<MemoryMappedFile>>;
using OwnedRowBuffer = HeldRowBuffer<AllocatedData>;

bool ExtendPrefix(std::atomic<idx_t>& prefix, idx_t& begin, idx_t end) {
  idx_t covered = prefix.load(std::memory_order_relaxed);
  while (begin <= covered) {
    if (covered >= end) {
      return false;
    }
    if (prefix.compare_exchange_weak(covered, end, std::memory_order_relaxed)) {
      begin = covered;
      return true;
    }
  }
  return true;
}

}  // namespace

std::unique_ptr<MemoryMappedFile> MapForReading(ClientContext& context,
                                                const std::string& path,
                                                bool on_disk, idx_t size,
                                                idx_t tail) {
  if (!on_disk || size < MAPPED_FILE_MIN_BYTES ||
      Settings::Get<CacheLocalFilesSetting>(context) ||
      FindRowStream(context, path)) {
    return nullptr;
  }
  MMapOptions options;
  options.tail = tail;
  std::unique_ptr<MemoryMappedFile> mapping;
  try {
    mapping = FileSystem::GetFileSystem(context).MemoryMapFile(
      OpenFileInfo(path), FileFlags::FILE_FLAGS_READ, options);
  } catch (IOException&) {
    return nullptr;
  } catch (NotImplementedException&) {
    return nullptr;
  }
  if (mapping->Size() != size || mapping->Tail() < tail) {
    return nullptr;
  }
  mapping->Advise(MappedFileAccess::RANDOM);
  return mapping;
}

MemoryRowSource::MemoryRowSource(std::shared_ptr<RowBuffer> buffer_p,
                                 const char* data_p, idx_t size_p)
  : buffer(std::move(buffer_p)), data(data_p), size(size_p) {}

idx_t MemoryRowSource::Read(char* out, idx_t count, idx_t offset) const {
  const idx_t available = offset < size ? std::min(count, size - offset) : 0;
  if (available > 0) {
    memcpy(out, data + offset, available);
  }
  return available;
}

idx_t ReadUpTo(FileHandle& handle, data_ptr_t target, idx_t size,
               QueryContext context) {
  idx_t done = 0;
  while (done < size) {
    const auto count = handle.Read(context, target + done, size - done);
    if (!count) {
      break;
    }
    done += NumericCast<idx_t>(count);
  }
  return done;
}

idx_t ReadFileToEnd(ClientContext& context, FileHandle& handle,
                    const std::string& path, Allocator& allocator,
                    AllocatedData& data, idx_t file_size, idx_t padding,
                    idx_t max_size) {
  const bool until_end = file_size == 0 ||
                         handle.GetFileCompressionType().IsCompressed() ||
                         handle.IsPipe();
  idx_t capacity =
    until_end ? std::max<idx_t>(std::bit_ceil(file_size), ROW_STREAM_READ_BYTES)
              : file_size;
  GrowAllocatedData(allocator, data, 0, capacity, padding);
  idx_t size = 0;
  while ((size < capacity || until_end) && size <= max_size) {
    if (size == capacity) {
      capacity *= 2;
      GrowAllocatedData(allocator, data, size, capacity, padding);
    }
    const auto read = NumericCast<idx_t>(
      handle.Read(context, data.get() + size, capacity - size));
    if (read == 0) {
      if (!until_end) {
        throw IOException(
          "Failed to read file '%s' at offset %llu, unexpected EOF", path,
          size);
      }
      break;
    }
    size += read;
  }
  memset(data.get() + size, 0, padding);
  return size;
}

std::shared_ptr<RowSource> ReadWholeFile(ClientContext& context,
                                         FileHandle& handle,
                                         const std::string& path) {
  const idx_t file_size = handle.GetFileSize();
  if (!handle.GetFileCompressionType().IsCompressed()) {
    auto mapped = MappedRowSource::Open(context, handle, path, file_size);
    if (mapped) {
      return mapped;
    }
  }
  AllocatedData owned;
  const idx_t size =
    ReadFileToEnd(context, handle, path, Allocator::DefaultAllocator(), owned,
                  file_size, RowWindow::PADDING);
  const auto data = const_char_ptr_cast(owned.get());
  return std::make_shared<MemoryRowSource>(
    std::make_shared<OwnedRowBuffer>(std::move(owned)), data, size);
}

std::shared_ptr<MappedRowSource> MappedRowSource::Open(ClientContext& context,
                                                       FileHandle& handle,
                                                       const std::string& path,
                                                       idx_t size) {
  auto mapping =
    MapForReading(context, path, handle.OnDiskFile(), size, RowWindow::PADDING);
  if (!mapping) {
    return nullptr;
  }
  return std::make_shared<MappedRowSource>(
    std::shared_ptr<MemoryMappedFile>(std::move(mapping)), context, &handle);
}

MappedRowSource::MappedRowSource(std::shared_ptr<MemoryMappedFile> mapping_p,
                                 QueryContext context_p,
                                 optional_ptr<FileHandle> handle_p)
  : mapping(std::move(mapping_p)),
    context(context_p),
    handle(handle_p),
    buffer(std::make_shared<MappedRowBuffer>(mapping)),
    data(const_char_ptr_cast(mapping->GetData(0, mapping->Size()))),
    size(mapping->Size()) {}

void MappedRowSource::Want(idx_t begin, idx_t end) { Fetch(begin, end); }

void MappedRowSource::Done(idx_t begin, idx_t end) {
  mapping->Release(begin, end - begin);
}

void MappedRowSource::ReadInPlace(idx_t begin, idx_t end) {
  Report(begin, end);
}

idx_t MappedRowSource::Read(char* out, idx_t count, idx_t offset) const {
  const idx_t available = offset < size ? std::min(count, size - offset) : 0;
  if (available > 0) {
    Fetch(offset, offset + available);
    memcpy(out, data + offset, available);
    Report(offset, offset + available);
  }
  return available;
}

void MappedRowSource::Fetch(idx_t begin, idx_t end) const {
  if (ExtendPrefix(wanted_to, begin, end)) {
    mapping->PrefetchMissing(begin, end - begin);
  }
}

void MappedRowSource::Report(idx_t begin, idx_t end) const {
  if (handle && ExtendPrefix(reported_to, begin, end)) {
    handle->ReadInPlace(context, end - begin, begin);
  }
}

std::shared_ptr<PiecedRowSource> PiecedRowSource::Open(
  ClientContext& context, const std::string& path,
  const FileCompressionType& compression, bool on_disk, idx_t size) {
  if (!compression.IsCompressed()) {
    return nullptr;
  }
  auto compressed = FileSystem::GetFileSystem(context).GetCompressedFileSystem(
    compression, path);
  if (!compressed) {
    return nullptr;
  }
  auto mapping = MapForReading(context, path, on_disk, size, 0);
  if (!mapping) {
    return nullptr;
  }
  std::vector<PieceSpan> pieces;
  if (!compressed->FindPieces(mapping->GetData(0, size), size, pieces) ||
      pieces.size() < 2) {
    return nullptr;
  }
  return std::make_shared<PiecedRowSource>(
    std::shared_ptr<MemoryMappedFile>(std::move(mapping)), *compressed,
    std::move(pieces));
}

PiecedRowSource::PiecedRowSource(std::shared_ptr<MemoryMappedFile> mapping_p,
                                 CompressedFileSystem& compressed_p,
                                 std::vector<PieceSpan> pieces_p)
  : mapping(std::move(mapping_p)),
    compressed(compressed_p),
    pieces(std::move(pieces_p)),
    data(mapping->GetData(0, mapping->Size())),
    size(pieces.back().output_offset + pieces.back().output_size) {}

class PiecedRowCursor : public RowSourceCursor {
 public:
  explicit PiecedRowCursor(const PiecedRowSource& source_p)
    : source(source_p), decompressor(source.decompressors.TakeOr([&] {
        return source.compressed.CreateDecompressor();
      })) {}

  idx_t Read(char* out, idx_t count, idx_t offset) override {
    if (offset >= source.size) {
      return 0;
    }
    count = std::min(count, source.size - offset);
    idx_t done = 0;
    while (done < count) {
      const idx_t position = offset + done;
      if (!begun || position != next) {
        Locate(position);
      }
      const auto& span = source.pieces[index];
      const idx_t end = span.output_offset + span.output_size;
      const idx_t take = std::min(count - done, end - position);
      D_ASSERT(take > 0);
      const auto target = data_ptr_cast(out + done);
      if (!begun) {
        source.mapping->PrefetchMissing(
          span.offset,
          std::min(ROW_PREFETCH_BYTES, source.mapping->Size() - span.offset));
        if (position == span.output_offset && take == span.output_size) {
          decompressor->DecompressAll(source.data + span.offset, span, target);
          done += take;
          continue;
        }
        decompressor->Begin(source.data + span.offset, span);
        decompressor->Continue(nullptr, position - span.output_offset);
        begun = true;
      }
      decompressor->Continue(target, take);
      done += take;
      next = position + take;
      begun = next < end;
    }
    return done;
  }

 private:
  void Locate(idx_t position) {
    index = source.PieceIndex(position);
    begun = false;
  }

  const PiecedRowSource& source;
  BlockCodecPool<PieceDecompressor>::Lease decompressor;
  idx_t index = 0;
  idx_t next = 0;
  bool begun = false;
};

idx_t PiecedRowSource::Read(char* out, idx_t count, idx_t offset) const {
  PiecedRowCursor cursor(*this);
  return cursor.Read(out, count, offset);
}

idx_t PiecedRowSource::PieceIndex(idx_t offset) const {
  auto piece =
    absl::c_upper_bound(pieces, offset, [](idx_t value, const PieceSpan& span) {
      return value < span.output_offset;
    });
  D_ASSERT(piece != pieces.begin());
  return NumericCast<idx_t>(piece - pieces.begin()) - 1;
}

idx_t PiecedRowSource::PieceStart(idx_t offset) const {
  return pieces[PieceIndex(offset)].output_offset;
}

std::unique_ptr<RowSourceCursor> PiecedRowSource::Cursor() {
  return std::make_unique<PiecedRowCursor>(*this);
}
class StreamAheadTask : public BaseExecutorTask {
 public:
  StreamAheadTask(TaskExecutor& executor, const FileRowSource& source_p)
    : BaseExecutorTask(executor), source(source_p) {}

  void ExecuteTask() override { source.Produce(); }
  void Cancel() override {
    absl::MutexLock guard(source.ahead_lock);
    source.producing = false;
  }

 private:
  const FileRowSource& source;
};

FileRowSource::FileRowSource(CSVBufferManager& manager_p, idx_t size_p,
                             optional_ptr<std::atomic<idx_t>> bytes_read_p,
                             TaskScheduler& scheduler_p)
  : manager(manager_p),
    size(size_p),
    bytes_read(bytes_read_p),
    stream(!manager_p.HasKnownBufferRanges()),
    scheduler(scheduler_p) {}

FileRowSource::~FileRowSource() {
  if (executor) {
    executor->CancelAndDrain();
  }
}

void FileRowSource::Produce() const {
  while (true) {
    idx_t at;
    {
      absl::MutexLock guard(ahead_lock);
      if (ended || produced_to >= wanted_to) {
        producing = false;
        return;
      }
      at = produced_to;
    }
    AllocatedData bytes;
    idx_t got = 0;
    ErrorData failure;
    try {
      bytes = BufferAllocator::Get(manager.context)
                .Allocate(STREAM_CHUNK_BYTES + RowWindow::PADDING);
      got =
        manager.ReadInOrder(char_ptr_cast(bytes.get()), STREAM_CHUNK_BYTES, at);
      memset(bytes.get() + got, 0, RowWindow::PADDING);
    } catch (std::exception& ex) {
      failure = ErrorData(ex);
    }
    absl::MutexLock guard(ahead_lock);
    if (failure.HasError()) {
      error = std::move(failure);
      ended = true;
      producing = false;
      return;
    }
    if (got > 0) {
      const auto data = const_char_ptr_cast(bytes.get());
      chunks.push_back(StreamChunk{
        at, got, std::make_shared<OwnedRowBuffer>(std::move(bytes)), data});
      produced_to = at + got;
    }
    if (got < STREAM_CHUNK_BYTES) {
      ended = true;
    }
  }
}

void FileRowSource::Restart(idx_t offset) const {
  chunks.clear();
  produced_to = offset;
  wanted_to = offset;
  ended = false;
  error = ErrorData();
  started = true;
}

void FileRowSource::ProduceAhead(idx_t until) const {
  wanted_to =
    std::max(wanted_to, until + STREAM_AHEAD_CHUNKS * STREAM_CHUNK_BYTES);
  if (producing || ended || produced_to >= wanted_to) {
    return;
  }
  producing = true;
  if (!executor) {
    executor = std::make_unique<TaskExecutor>(
      scheduler, TaskScheduler::CurrentAccount(), TaskSchedulerType::ASYNC);
  }
  executor->ScheduleTask(std::make_unique<StreamAheadTask>(*executor, *this));
}

idx_t FileRowSource::View(idx_t offset, idx_t want,
                          std::vector<RowView>& views) const {
  absl::MutexLock guard(ahead_lock);
  const auto await =
    [&](const absl::Condition& condition) ABSL_NO_THREAD_SAFETY_ANALYSIS {
      if (executor) {
        ahead_lock.unlock();
        absl::Cleanup relock = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
          ahead_lock.lock();
        };
        std::shared_ptr<Task> task;
        if (executor->GetTask(task)) {
          task->Execute(TaskExecutionMode::PROCESS_ALL);
        }
      }
      ahead_lock.Await(condition);
    };
  const auto idle = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS { return !producing; };
  const idx_t kept_from = chunks.empty() ? produced_to : chunks.front().offset;
  if (!started || offset < kept_from ||
      (chunks.empty() && offset > produced_to)) {
    await(absl::Condition(&idle));
    Restart(offset);
  }
  const auto ready = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return produced_to > offset || ended;
  };
  const auto settled = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return !producing || produced_to > offset || ended;
  };
  while (true) {
    ProduceAhead(offset + std::min(want, STREAM_CHUNK_BYTES));
    if (ready()) {
      break;
    }
    await(absl::Condition(&settled));
  }
  if (error.HasError() && produced_to <= offset) {
    error.Throw();
  }
  const idx_t end = offset + want;
  idx_t covered = 0;
  for (const auto& chunk : chunks) {
    const idx_t from = std::max(chunk.offset, offset);
    const idx_t to = std::min(chunk.offset + chunk.size, end);
    if (from < to) {
      views.push_back(RowView{chunk.owner, chunk.data + (from - chunk.offset),
                              from, to - from});
      covered = to - offset;
    }
  }
  return covered;
}

idx_t FileRowSource::Read(char* data, idx_t count, idx_t offset) const {
  if (Viewable()) {
    return ReadViews(data, count, offset);
  }
  if (manager.HasKnownBufferRanges()) {
    const idx_t available = offset < size ? std::min(count, size - offset) : 0;
    if (available > 0) {
      manager.file_handle->ReadAt(data, available, offset);
    }
    return available;
  }
  return in_order ? manager.ReadInOrder(data, count, offset)
                  : manager.ReadBuffered(data, count, offset);
}

void FileRowSource::IgnoreChecksums() {
  manager.file_handle->IgnoreChecksums();
}

void FileRowSource::Release(idx_t position) {
  if (stream) {
    absl::MutexLock guard(ahead_lock);
    idx_t drop = 0;
    while (drop < chunks.size() &&
           chunks[drop].offset + chunks[drop].size <= position) {
      drop++;
    }
    chunks.erase(chunks.begin(), chunks.begin() + NumericCast<int64_t>(drop));
  }
  const idx_t buffer_bytes = manager.GetBufferSize();
  for (; released < position / buffer_bytes; released++) {
    *bytes_read += buffer_bytes;
    manager.ResetBuffer(released);
  }
}

std::shared_ptr<RowSource> RowInput::HostStream(ClientContext& context,
                                                const CSVFileHandle& handle,
                                                const std::string& path,
                                                bool utf8) {
  if (handle.compression_type != FileCompressionType::UNCOMPRESSED || !utf8) {
    return nullptr;
  }
  return FindRowStream(context, path);
}

RowInput::RowInput(ClientContext& context, CSVBufferManager& manager,
                   const std::string& path, bool utf8,
                   optional_ptr<std::atomic<idx_t>> bytes_read)
  : host_stream(HostStream(context, *manager.file_handle, path, utf8)) {
  stream = host_stream || !manager.HasKnownBufferRanges();
  size = stream ? std::numeric_limits<idx_t>::max()
                : manager.file_handle->FileSize();
  if (host_stream) {
    return;
  }
  if (stream && utf8) {
    const auto& handle = *manager.file_handle;
    pieced = PiecedRowSource::Open(context, path, handle.compression_type,
                                   handle.OnDiskFile(), handle.FileSize());
    if (pieced) {
      stream = false;
      size = pieced->Size();
      return;
    }
  }
  mapped = manager.mapped;
  if (mapped) {
    return;
  }
  auto& handle = manager.file_handle->Handle();
  const auto cached = CachingFileSystemWrapper::CachingHandle(handle);
  if (!stream &&
      (FileSystem::IsRemoteFile(path) || (cached && cached->CacheAllowed()))) {
    remote = std::make_shared<RemoteRowSource>(
      handle, size, Allocator::Get(context),
      TaskScheduler::GetScheduler(context), context);
    return;
  }
  file = std::make_unique<FileRowSource>(manager, size, bytes_read,
                                         TaskScheduler::GetScheduler(context));
}

ScanFile::ScanFile(ClientContext& context, OpenFileInfo file_p,
                   std::shared_ptr<CSVBufferManager> manager_p)
  : file(std::move(file_p)), manager(std::move(manager_p)) {
  input =
    std::make_unique<RowInput>(context, *manager, file.path, true, &consumed);
}

bool ScanFile::CanReopen() const {
  return !HostStream() && !manager->file_handle->IsPipe() &&
         !manager->file_handle->Handle().IsAnonymousInput();
}

idx_t ScanFile::FileSize() const {
  return input->host_stream ? 0 : manager->file_handle->FileSize();
}

void ScanFile::ReadInOrder() { input->ReadInOrder(); }

double ScanFile::Progress() const {
  const idx_t size = FileSize();
  if (size == 0) {
    return 0;
  }
  const double position = Stream()
                            ? manager->file_handle->GetProgress()
                            : static_cast<double>(skipped + consumed.load());
  return std::min<double>(1.0, position / static_cast<double>(size));
}

}  // namespace duckdb
