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

#include "connector/copy_from_batches.h"

#include <absl/base/internal/endian.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/async_memory_governor.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_file_handle.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_reader_options.hpp>
#include <duckdb/formats/copy_from.hpp>
#include <duckdb/formats/range_lines.hpp>
#include <duckdb/formats/row_input.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "formats/binary_copy_decoder.h"
#include "pg/connection_context.h"
#include "pg/copy_batch_builder.h"
#include "pg/copy_binary.h"

namespace sdb::connector {
namespace {

constexpr std::string_view kCopyStdinPath = "/dev/stdin";

constexpr size_t kProbeRows = 4;

int32_t BinaryWidth(const duckdb::LogicalType& type) {
  if (type.HasAlias()) {
    return -1;
  }
  switch (type.id()) {
    using enum duckdb::LogicalTypeId;
    case BOOLEAN:
      return 1;
    case SMALLINT:
      return 2;
    case INTEGER:
    case DATE:
    case FLOAT:
      return 4;
    case BIGINT:
    case DOUBLE:
    case TIMESTAMP:
    case TIMESTAMP_TZ:
      return 8;
    case UUID:
      return 16;
    default:
      return -1;
  }
}

bool PlausibleRows(std::string_view bytes, size_t pos,
                   std::span<const int32_t> widths) {
  for (size_t row = 0; row < kProbeRows; ++row) {
    if (bytes.size() - pos < sizeof(int16_t)) {
      return false;
    }
    const auto fields =
      static_cast<int16_t>(absl::big_endian::Load16(bytes.data() + pos));
    if (fields == pg::kPgCopyTrailer && bytes.size() - pos == sizeof(int16_t)) {
      return row != 0;
    }
    if (fields < 0 || static_cast<size_t>(fields) != widths.size()) {
      return false;
    }
    pos = pg::BinaryRowEnd(bytes, pos, widths);
    if (pos == std::string_view::npos) {
      return false;
    }
  }
  return true;
}

size_t FindBinaryRow(std::string_view bytes, std::span<const int32_t> widths) {
  const auto columns = static_cast<uint16_t>(widths.size());
  for (size_t pos = 0; bytes.size() - pos >= sizeof(int16_t); ++pos) {
    if (absl::big_endian::Load16(bytes.data() + pos) == columns &&
        PlausibleRows(bytes, pos, widths)) {
      return pos;
    }
  }
  return std::string_view::npos;
}

class CopyFileReader {
 public:
  CopyFileReader(duckdb::ClientContext& context,
                 std::unique_ptr<duckdb::FileHandle> file)
    : _file{std::move(file)},
      _batches{duckdb::TaskScheduler::QueryThreads(context) *
               pg::kCopyBatchesPerThread},
      _memory{context},
      _fixed_budget{duckdb::TaskScheduler::QueryThreads(context) *
                    pg::kCopyBatchesPerThread * pg::kCopyBatchBytes},
      _executor{context, duckdb::TaskSchedulerType::ASYNC},
      _chunk(pg::kCopyBatchBytes, '\0') {
    UpdateBudget();
  }

  CopyFileReader(duckdb::ClientContext& context, pg::CopyInBatches& source)
    : _source{&source},
      _batches{duckdb::TaskScheduler::QueryThreads(context) *
               pg::kCopyBatchesPerThread},
      _memory{context},
      _fixed_budget{duckdb::TaskScheduler::QueryThreads(context) *
                    pg::kCopyBatchesPerThread * pg::kCopyBatchBytes},
      _executor{context, duckdb::TaskSchedulerType::ASYNC} {
    UpdateBudget();
  }

  ~CopyFileReader() {
    _ended.store(true, std::memory_order_release);
    if (_source) {
      _source->Nudge();
    }
    _executor.CancelAndDrain();
  }

  pg::CopyInBatches& Batches() noexcept { return _batches; }

  void Resume() {
    if (_ended.load(std::memory_order_acquire) || !HasRoom() ||
        _reading.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    _executor.ScheduleTask(duckdb::make_uniq<ReadTask>(_executor, *this));
  }

 private:
  class ReadTask final : public duckdb::BaseExecutorTask {
   public:
    ReadTask(duckdb::TaskExecutor& executor, CopyFileReader& reader)
      : BaseExecutorTask{executor}, _reader{reader} {}

    void ExecuteTask() final { _reader.Read(); }

   private:
    CopyFileReader& _reader;
  };

  bool HasRoom() const {
    const size_t budget =
      std::max(_budget.load(std::memory_order_relaxed), pg::kCopyBatchBytes);
    return _batches.RetainedBytes() < budget;
  }

  void UpdateBudget() {
    const size_t budget =
      _memory.IsActive() ? _memory.BackpressureBudget() : _fixed_budget;
    _budget.store(budget, std::memory_order_relaxed);
  }

  bool KeepReading() {
    return !_ended.load(std::memory_order_acquire) && HasRoom() &&
           !_reading.exchange(true, std::memory_order_acq_rel);
  }

  void Read() {
    do {
      ReadWhileRoom();
      _reading.store(false, std::memory_order_release);
    } while (KeepReading());
  }

  void ReadWhileRoom() {
    try {
      while (!_ended.load(std::memory_order_acquire) && HasRoom()) {
        ReadBatch();
      }
      _batches.Flush();
    } catch (...) {
      _ended.store(true, std::memory_order_release);
      _batches.Fail(std::current_exception());
    }
  }

  void Keep(const std::shared_ptr<void>& owner, bool viewed) {
    if (viewed && (_fed.empty() || _fed.back() != owner)) {
      _fed.push_back(owner);
    }
  }

  void ReadStream() {
    if (_builder.HasRows() && !_source->Pending()) {
      PushBuilt();
      return;
    }
    auto lease = _source->Next();
    if (!lease) {
      if (_source->Ended()) {
        FinishFile();
      }
      return;
    }
    bool viewed = false;
    for (const auto segment : lease->segments) {
      viewed |= _builder.Feed(segment, true);
    }
    if (viewed) {
      _fed.push_back(std::make_shared<pg::CopyBatchLease>(std::move(lease)));
    }
    if (_builder.Ready()) {
      PushBuilt();
    }
  }

  void ReadBatch() {
    if (_source) {
      ReadStream();
      return;
    }
    while (!_builder.Ready()) {
      const auto got =
        static_cast<size_t>(_file->Read(_chunk.data(), _chunk.size()));
      if (got == 0) {
        FinishFile();
        return;
      }
      _builder.Feed({_chunk.data(), got}, false);
    }
    PushBuilt();
  }

  void PushBuilt() {
    auto batch = _builder.Take();
    if (_fed.size() == 1) {
      batch->owner = std::move(_fed.front());
    } else if (!_fed.empty()) {
      batch->owner = std::make_shared<Owners>(std::move(_fed));
    }
    _fed.clear();
    Push(std::move(batch));
  }

  void FinishFile() {
    while (_builder.HasRows()) {
      PushBuilt();
    }
    _builder.Finish();
    _ended.store(true, std::memory_order_release);
    _batches.Finish();
  }

  void Push(std::unique_ptr<pg::CopyBatch> batch) {
    _batches.Push(std::move(batch), {});
    _memory.UpdateReservation(_batches.RetainedBytes());
    UpdateBudget();
  }

  using Owners = std::vector<std::shared_ptr<void>>;

  std::unique_ptr<duckdb::FileHandle> _file;
  pg::CopyInBatches* _source = nullptr;
  Owners _fed;
  pg::CopyBatchBuilder _builder{pg::CopyBatchFormat::Binary,
                                pg::kCopyBatchBytes};
  pg::CopyInBatches _batches;
  duckdb::ManagedAsyncMemoryGovernor _memory;
  const size_t _fixed_budget;
  std::atomic<size_t> _budget{0};
  std::atomic_bool _reading{false};
  std::atomic_bool _ended{false};
  duckdb::TaskExecutor _executor;
  std::string _chunk;
};

constexpr duckdb::idx_t kMinRangeBytes = duckdb::idx_t{1} << 20;
constexpr duckdb::idx_t kMaxRangeBytes = duckdb::idx_t{1} << 23;
constexpr duckdb::idx_t kWalkAheadBytesPerThread = duckdb::idx_t{1} << 22;
constexpr size_t kProbeBytes = size_t{1} << 16;
constexpr size_t kNoPos = std::string_view::npos;

enum class BinaryStop : uint8_t {
  More,
  Trailer,
  NegativeCount,
  NegativeLength,
};

BinaryStop StopAt(std::string_view bytes, size_t pos) {
  const char* const data = bytes.data();
  const size_t size = bytes.size();
  if (size - pos < sizeof(int16_t)) {
    return BinaryStop::More;
  }
  const auto fields =
    static_cast<int16_t>(absl::big_endian::Load16(data + pos));
  if (fields == pg::kPgCopyTrailer) {
    return BinaryStop::Trailer;
  }
  if (fields < 0) {
    return BinaryStop::NegativeCount;
  }
  pos += sizeof(int16_t);
  for (int16_t field = 0; field < fields; ++field) {
    if (size - pos < sizeof(int32_t)) {
      return BinaryStop::More;
    }
    const auto length =
      static_cast<int32_t>(absl::big_endian::Load32(data + pos));
    pos += sizeof(int32_t);
    if (length == pg::kPgCopyNull) {
      continue;
    }
    if (length < 0) {
      return BinaryStop::NegativeLength;
    }
    if (size - pos < static_cast<size_t>(length)) {
      return BinaryStop::More;
    }
    pos += static_cast<size_t>(length);
  }
  return BinaryStop::More;
}

std::exception_ptr CopyFormatError(std::string_view message) {
  try {
    pg::ThrowCopyFormat(message);
  } catch (...) {
    return std::current_exception();
  }
}

struct BinaryRangeScan {
  std::unique_ptr<duckdb::RowWindow> window;
  pg::CopyBatch batch;
  duckdb::idx_t range = 0;
  std::exception_ptr error;
};

struct BinaryWalk {
  std::unique_ptr<duckdb::RowWindow> window;
  std::exception_ptr error;
  bool ready = false;
};

class BinaryRanges {
 public:
  static std::unique_ptr<BinaryRanges> Open(
    duckdb::ClientContext& context, const std::string& path,
    std::span<const duckdb::LogicalType> types) {
    duckdb::CSVReaderOptions options;
    const duckdb::OpenFileInfo info{path};
    auto manager = duckdb::CSVBufferManager::Open(
      context, options, info, false,
      duckdb::CSVFileHandle::OpenFile(context, info, options,
                                      duckdb::CachingMode::ALWAYS_CACHE));
    auto file =
      std::make_unique<duckdb::ScanFile>(context, info, std::move(manager));
    if (file->Stream()) {
      return nullptr;
    }
    return std::unique_ptr<BinaryRanges>{
      new BinaryRanges{context, std::move(file), types}};
  }

  ~BinaryRanges() { _walker.CancelAndDrain(); }

  bool Next(BinaryRangeScan& scan) {
    duckdb::idx_t range;
    if (!_ranges->Claim(range)) {
      return false;
    }
    scan.range = range;
    scan.error = nullptr;
    size_t exact = kNoPos;
    size_t end = kNoPos;
    try {
      ScheduleWalks(range);
      size_t guess = kNoPos;
      exact = Take(range, scan, guess, end);
      if (exact != kNoPos && (exact != guess || end == kNoPos)) {
        bool stopped = false;
        end = Walk(*scan.window, exact, _ranges->RangeEnd(range), &scan.error,
                   &stopped);
        Exact(range, end, stopped);
      }
    } catch (...) {
      Fail();
      throw;
    }
    scan.batch = {};
    scan.batch.seq = range;
    if (exact != kNoPos && end > exact) {
      const auto& bytes = *scan.window->bytes;
      scan.batch.AddView({bytes.data + (exact - bytes.offset), end - exact});
    }
    return true;
  }

  void Finish(duckdb::idx_t range) { _ranges->Finish(range); }

 private:
  BinaryRanges(duckdb::ClientContext& context,
               std::unique_ptr<duckdb::ScanFile> file,
               std::span<const duckdb::LogicalType> types)
    : _file{std::move(file)},
      _walker{context},
      _ahead_limit{duckdb::TaskScheduler::QueryThreads(context) *
                   kWalkAheadBytesPerThread} {
    std::string header(pg::kPgCopyHeader.size(), '\0');
    const auto size = _file->Size();
    if (_file->Rows().ReadFully(header.data(), header.size(), 0) <
        header.size()) {
      pg::ThrowCopyFormat("invalid PGCOPY signature");
    }
    _start = header.size() + pg::BinaryCopyHeaderExtension(header);
    if (_start > size) {
      pg::ThrowCopyFormat("invalid PGCOPY signature");
    }
    const auto range_bytes = duckdb::RowRanges::RangeBytes(
      size - _start, duckdb::TaskScheduler::QueryThreads(context),
      kMinRangeBytes, kMaxRangeBytes);
    _ranges = std::make_unique<duckdb::RowRanges>(
      duckdb::BufferAllocator::Get(context), _file->Rows(), _start, size,
      range_bytes, true);
    const auto count = std::max<duckdb::idx_t>(_ranges->RangeCount(), 1);
    _walks = std::vector<BinaryWalk>(count);
    _guess.assign(count, kNoPos);
    _walked.assign(count, kNoPos);
    _exact.assign(count + 1, kNoPos);
    _exact[0] = _start;
    _widths.reserve(types.size());
    for (const auto& type : types) {
      _widths.push_back(BinaryWidth(type));
    }
  }

  void Ensure(duckdb::RowWindow& window, size_t keep, size_t to) {
    const auto size = _ranges->Size();
    while (window.read_to < std::min(to, size)) {
      const auto before = window.read_to;
      window.Read(keep, std::max<duckdb::idx_t>(duckdb::RowWindow::PIECE,
                                                to - window.read_to));
      if (window.read_to == before) {
        return;
      }
    }
  }

  void WalkAhead(duckdb::idx_t range) {
    auto window = std::make_unique<duckdb::RowWindow>(*_ranges);
    size_t guess = kNoPos;
    size_t walked = kNoPos;
    std::exception_ptr error;
    try {
      const auto begin = _ranges->RangeBegin(range);
      const auto limit = _ranges->RangeEnd(range);
      window->Start(begin, true);
      Ensure(*window, begin, limit + kProbeBytes);
      guess = range == 0 ? _start : Guess(*window, begin, limit);
      walked = guess == kNoPos ? kNoPos : Walk(*window, guess, limit, nullptr);
    } catch (...) {
      error = std::current_exception();
    }
    absl::MutexLock lock{&_lock};
    auto& walk = _walks[range];
    walk.window = std::move(window);
    walk.error = std::move(error);
    walk.ready = true;
    if (!walk.error) {
      _guess[range] = guess;
      _walked[range] = walked;
      Advance();
    }
  }

  void ScheduleWalks(duckdb::idx_t claimed) {
    duckdb::idx_t from;
    duckdb::idx_t to;
    {
      absl::MutexLock lock{&_lock};
      from = _scheduled;
      while (_scheduled < _walks.size() &&
             (_scheduled <= claimed || _ahead < _ahead_limit)) {
        _ahead += RangeSize(_scheduled++);
      }
      to = _scheduled;
    }
    for (auto range = from; range < to; ++range) {
      _walker.ScheduleTask([this, range] { WalkAhead(range); },
                           "binary copy walk");
    }
  }

  size_t Take(duckdb::idx_t range, BinaryRangeScan& scan, size_t& guess,
              size_t& walked) {
    const auto ready = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock) {
      const auto& walk = _walks[range];
      return _failed || (walk.ready && (walk.error || _resolved >= range));
    };
    duckdb::shared_ptr<duckdb::Task> task;
    while (true) {
      {
        absl::MutexLock lock{&_lock};
        if (ready()) {
          return Taken(range, scan, guess, walked);
        }
      }
      if (!_walker.GetTask(task)) {
        break;
      }
      task->Execute(duckdb::TaskExecutionMode::PROCESS_ALL);
      task.reset();
    }
    duckdb::TaskScheduler::BlockingScope blocking;
    absl::MutexLock lock{&_lock};
    _lock.Await(absl::Condition(&ready));
    return Taken(range, scan, guess, walked);
  }

  size_t Taken(duckdb::idx_t range, BinaryRangeScan& scan, size_t& guess,
               size_t& walked) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock) {
    auto& walk = _walks[range];
    if (walk.error) {
      _failed = true;
      std::rethrow_exception(walk.error);
    }
    if (!walk.ready || _resolved < range) {
      return kNoPos;
    }
    _ahead -= RangeSize(range);
    scan.window = std::move(walk.window);
    guess = _guess[range];
    walked = _walked[range];
    return _exact[range];
  }

  duckdb::idx_t RangeSize(duckdb::idx_t range) const {
    return _ranges->RangeEnd(range) - _ranges->RangeBegin(range);
  }

  size_t Guess(duckdb::RowWindow& window, size_t begin, size_t limit) {
    const auto& bytes = *window.bytes;
    const std::string_view view{bytes.data + (begin - bytes.offset),
                                window.read_to - begin};
    const auto found = FindBinaryRow(view, _widths);
    return found == kNoPos || begin + found >= limit ? kNoPos : begin + found;
  }

  size_t Walk(duckdb::RowWindow& window, size_t pos, size_t limit,
              std::exception_ptr* error, bool* stopped = nullptr) {
    const auto keep = pos;
    const auto size = _ranges->Size();
    while (pos < limit) {
      const auto& bytes = *window.bytes;
      const std::string_view view{bytes.data, window.read_to - bytes.offset};
      pos = bytes.offset +
            pg::WalkBinaryRows(view, pos - bytes.offset, limit - bytes.offset);
      if (pos >= limit) {
        break;
      }
      const auto stop = StopAt(view, pos - bytes.offset);
      if (stop == BinaryStop::More && window.read_to < size) {
        Ensure(window, keep, window.read_to + kProbeBytes);
        continue;
      }
      if (!error) {
        return kNoPos;
      }
      *stopped = true;
      switch (stop) {
        case BinaryStop::Trailer:
          if (pos + sizeof(int16_t) != size) {
            *error = CopyFormatError("received copy data after EOF marker");
          }
          break;
        case BinaryStop::NegativeCount:
          *error = CopyFormatError("negative field count");
          break;
        case BinaryStop::NegativeLength:
          *error = CopyFormatError("negative field length");
          break;
        case BinaryStop::More:
          if (pos != size) {
            *error = CopyFormatError("truncated row");
          }
          break;
      }
      break;
    }
    return pos;
  }

  void Exact(duckdb::idx_t range, size_t end, bool stopped) {
    absl::MutexLock lock{&_lock};
    _guess[range] = _exact[range];
    _walked[range] = end;
    _stopped = _stopped || stopped;
    Advance();
  }

  void Fail() {
    absl::MutexLock lock{&_lock};
    _failed = true;
  }

  void Advance() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_lock) {
    while (_resolved < _guess.size()) {
      const auto range = _resolved;
      if (_stopped && _exact[range] != kNoPos && _walked[range] != kNoPos &&
          _guess[range] == _exact[range]) {
        _exact[range + 1] = kNoPos;
        ++_resolved;
        continue;
      }
      if (_exact[range] == kNoPos) {
        _exact[range + 1] = kNoPos;
        ++_resolved;
        continue;
      }
      if (_walked[range] == kNoPos || _guess[range] != _exact[range]) {
        return;
      }
      _exact[range + 1] = _walked[range];
      ++_resolved;
    }
  }

  std::unique_ptr<duckdb::ScanFile> _file;
  duckdb::TaskExecutor _walker;
  const duckdb::idx_t _ahead_limit;
  std::unique_ptr<duckdb::RowRanges> _ranges;
  std::vector<int32_t> _widths;
  size_t _start = 0;
  absl::Mutex _lock;
  std::vector<BinaryWalk> _walks ABSL_GUARDED_BY(_lock);
  duckdb::idx_t _scheduled ABSL_GUARDED_BY(_lock) = 0;
  duckdb::idx_t _ahead ABSL_GUARDED_BY(_lock) = 0;
  std::vector<size_t> _guess ABSL_GUARDED_BY(_lock);
  std::vector<size_t> _walked ABSL_GUARDED_BY(_lock);
  std::vector<size_t> _exact ABSL_GUARDED_BY(_lock);
  duckdb::idx_t _resolved ABSL_GUARDED_BY(_lock) = 0;
  bool _stopped ABSL_GUARDED_BY(_lock) = false;
  bool _failed ABSL_GUARDED_BY(_lock) = false;
};

using Guard = duckdb::annotated_lock_guard<duckdb::annotated_mutex>;

class CopyErrors {
 public:
  explicit CopyErrors(const pg::CopyInTarget& target) : _target{target} {}

  void Finish(uint64_t seq, uint64_t lines) {
    Guard guard{_lock};
    _lines.Add(seq, lines);
    ThrowIfLocated();
  }

  void FailRow(uint64_t seq, const formats::CopyRowError& error) {
    Guard guard{_lock};
    if (_failure.Fail(seq, error.record)) {
      _error = error;
      _row = true;
    }
    ThrowIfLocated();
  }

  void FailStream(uint64_t seq, std::exception_ptr error, uint64_t record = 0) {
    Guard guard{_lock};
    if (_failure.Fail(seq, record)) {
      _error = formats::CopyRowError{.error = std::move(error)};
      _row = false;
    }
    ThrowIfLocated();
  }

  bool Failed() const {
    Guard guard{_lock};
    return _failure.Failed();
  }

 private:
  void ThrowIfLocated() const DUCKDB_REQUIRES(_lock) {
    const auto line = _failure.Line(_lines);
    if (!line.IsValid()) {
      return;
    }
    if (!_row) {
      std::rethrow_exception(_error.error);
    }
    formats::ThrowCopyRowError(_target, _error, line.GetIndex());
  }

  const pg::CopyInTarget& _target;
  mutable duckdb::annotated_mutex _lock;
  duckdb::RangeLines _lines DUCKDB_GUARDED_BY(_lock);
  duckdb::RangeFailure _failure DUCKDB_GUARDED_BY(_lock);
  formats::CopyRowError _error DUCKDB_GUARDED_BY(_lock);
  bool _row DUCKDB_GUARDED_BY(_lock) = false;
};

struct CopyFromGlobalState final : public duckdb::GlobalTableFunctionState {
  CopyFromGlobalState(duckdb::ClientContext& context, pg::CopyInBatches& source,
                      pg::CopyInTarget target, bool ordered)
    : target{std::move(target)},
      ordered{ordered},
      max_threads{duckdb::TaskScheduler::QueryThreads(context)} {
    reader.emplace(context, source);
    queue = &reader->Batches();
    reader->Resume();
  }

  CopyFromGlobalState(duckdb::ClientContext& context,
                      std::unique_ptr<duckdb::FileHandle> file,
                      pg::CopyInTarget target, bool ordered)
    : target{std::move(target)},
      ordered{ordered},
      max_threads{duckdb::TaskScheduler::QueryThreads(context)} {
    reader.emplace(context, std::move(file));
    queue = &reader->Batches();
    reader->Resume();
  }

  CopyFromGlobalState(duckdb::ClientContext& context,
                      std::unique_ptr<BinaryRanges> ranges_p,
                      pg::CopyInTarget target, bool ordered)
    : target{std::move(target)},
      ordered{ordered},
      max_threads{duckdb::TaskScheduler::QueryThreads(context)},
      ranges{std::move(ranges_p)} {}

  duckdb::idx_t MaxThreads() const final { return max_threads; }

  pg::CopyInTarget target;
  bool ordered;
  duckdb::idx_t max_threads;
  CopyErrors errors{target};
  std::optional<CopyFileReader> reader;
  pg::CopyInBatches* queue = nullptr;
  std::unique_ptr<BinaryRanges> ranges;
};

struct CopyFromLocalState final : public duckdb::LocalTableFunctionState {
  std::optional<formats::BinaryCopyDecoder> parser;
  std::vector<pg::CopyBatchLease> run;
  size_t next = 0;
  duckdb::idx_t batch_index = 0;
  std::optional<BinaryRangeScan> scan;
};

duckdb::OperatorPartitionData CopyFromPartitionData(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  if (input.partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("COPY FROM: partition columns are not supported"));
  }
  return duckdb::OperatorPartitionData{
    input.local_state->Cast<CopyFromLocalState>().batch_index};
}

bool TakeBatch(CopyFromGlobalState& g, duckdb::TableFunctionInput& input,
               CopyFromLocalState& l) {
  if (g.errors.Failed()) {
    return false;
  }
  try {
    return g.queue->Take(input, 1, l.run) == pg::CopyTake::Batches;
  } catch (...) {
    g.errors.FailStream(g.queue->FailedAt(), std::current_exception());
    return false;
  }
}

}  // namespace

bool BindCopyFrom(duckdb::ClientContext& context,
                  duckdb::CopyFromFunctionBindInput& input) {
  const bool ordered = duckdb::CopyFromKeepsOrder(context, input.info);
  if (ordered) {
    input.tf.get_partition_data = CopyFromPartitionData;
  } else {
    input.tf.get_partition_data = nullptr;
    input.tf.order_preservation_type = duckdb::OrderPreservationType::NO_ORDER;
  }
  return ordered;
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> InitCopyFromGlobal(
  duckdb::ClientContext& context, const std::string& path,
  pg::CopyInTarget target, bool ordered) {
  if (auto* queue =
        ConnectionContext::Get(context).GetSideChannel<pg::CopyInBatches>();
      queue && path == kCopyStdinPath) {
    return duckdb::make_uniq<CopyFromGlobalState>(context, *queue,
                                                  std::move(target), ordered);
  }
  auto file = duckdb::FileSystem::GetFileSystem(context).OpenFile(
    path, duckdb::FileFlags::FILE_FLAGS_READ |
            duckdb::FileCompressionType::AUTO_DETECT);
  if (file->OnDiskFile()) {
    file.reset();
    if (auto ranges = BinaryRanges::Open(context, path, target.types)) {
      return duckdb::make_uniq<CopyFromGlobalState>(context, std::move(ranges),
                                                    std::move(target), ordered);
    }
    file = duckdb::FileSystem::GetFileSystem(context).OpenFile(
      path, duckdb::FileFlags::FILE_FLAGS_READ |
              duckdb::FileCompressionType::AUTO_DETECT);
  }
  return duckdb::make_uniq<CopyFromGlobalState>(context, std::move(file),
                                                std::move(target), ordered);
}

duckdb::unique_ptr<duckdb::LocalTableFunctionState> InitCopyFromLocal(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState*) {
  return duckdb::make_uniq<CopyFromLocalState>();
}

void ScanRanges(CopyFromGlobalState& g, CopyFromLocalState& l,
                formats::BinaryCopyDecoder& parser, duckdb::DataChunk& output) {
  auto& ranges = *g.ranges;
  if (!l.scan) {
    l.scan.emplace();
  }
  auto& scan = *l.scan;
  duckdb::idx_t row = 0;
  while (row < STANDARD_VECTOR_SIZE) {
    if (!parser.Active()) {
      if (g.errors.Failed() || (row != 0 && g.ordered) || !ranges.Next(scan)) {
        break;
      }
      l.batch_index = scan.range;
      parser.Start(scan.batch);
    }
    row = parser.Parse(output, row);
    if (parser.Failed()) {
      output.SetChildCardinality(0);
      g.errors.FailRow(parser.Seq(), parser.Error());
      return;
    }
    if (parser.Exhausted()) {
      const auto lines = parser.Lines();
      parser.Stop();
      ranges.Finish(scan.range);
      g.errors.Finish(scan.range, lines);
      if (scan.error) {
        output.SetChildCardinality(0);
        g.errors.FailStream(scan.range, std::move(scan.error), lines);
        return;
      }
    }
  }
  output.SetChildCardinality(row);
}

void ScanCopyFrom(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  if (!l.parser) {
    l.parser.emplace(context, g.target);
  }
  auto& parser = *l.parser;
  if (g.ranges) {
    ScanRanges(g, l, parser, output);
    return;
  }
  duckdb::idx_t row = 0;
  while (row < STANDARD_VECTOR_SIZE) {
    if (!parser.Active()) {
      if (l.next == l.run.size()) {
        l.run.clear();
        l.next = 0;
        if (row != 0) {
          if (g.ordered || !g.queue->TryTake(1, l.run)) {
            break;
          }
        } else if (!TakeBatch(g, input, l)) {
          break;
        }
        l.batch_index = l.run.front()->seq;
      }
      parser.Start(*l.run[l.next++]);
    }
    row = parser.Parse(output, row);
    if (parser.Failed()) {
      output.SetChildCardinality(0);
      g.errors.FailRow(parser.Seq(), parser.Error());
      return;
    }
    if (parser.Exhausted()) {
      g.errors.Finish(parser.Seq(), parser.Lines());
      parser.Stop();
      l.run[l.next - 1].Reset();
      g.reader->Resume();
    }
  }
  output.SetChildCardinality(row);
}

}  // namespace sdb::connector
