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
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_reader_options.hpp>
#include <duckdb/formats/copy_from.hpp>
#include <duckdb/formats/range_lines.hpp>
#include <duckdb/formats/row_input.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "formats/binary_copy_decoder.h"
#include "pg/copy_batch_builder.h"
#include "pg/copy_binary.h"

namespace sdb::connector {
namespace {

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
    const auto stop = pg::StepBinaryRow(bytes, pos, widths);
    if (stop == pg::BinaryStop::Trailer) {
      return row != 0 && bytes.size() - pos == sizeof(int16_t);
    }
    if (stop != pg::BinaryStop::Row) {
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

constexpr duckdb::idx_t kMinRangeBytes = duckdb::idx_t{1} << 20;
constexpr duckdb::idx_t kMaxRangeBytes = duckdb::idx_t{1} << 23;
constexpr duckdb::idx_t kWalkAheadBytesPerThread = duckdb::idx_t{1} << 22;
constexpr size_t kProbeBytes = size_t{1} << 16;
constexpr size_t kNoPos = std::string_view::npos;

std::exception_ptr StopError(pg::BinaryStop stop, std::string_view view,
                             size_t pos, size_t rest, size_t columns) {
  try {
    switch (stop) {
      case pg::BinaryStop::Trailer:
        if (rest != sizeof(int16_t)) {
          pg::ThrowCopyFormat("received copy data after EOF marker");
        }
        break;
      case pg::BinaryStop::NegativeCount:
        pg::ThrowBinaryFieldCount(
          static_cast<int16_t>(absl::big_endian::Load16(view.data() + pos)),
          columns);
      case pg::BinaryStop::NegativeLength:
        pg::ThrowCopyFormat("invalid field size");
      case pg::BinaryStop::More:
        if (rest == 0) {
          break;
        }
        if (rest >= sizeof(int16_t)) {
          const auto fields =
            static_cast<int16_t>(absl::big_endian::Load16(view.data() + pos));
          if (static_cast<size_t>(fields) != columns) {
            pg::ThrowBinaryFieldCount(fields, columns);
          }
        }
        pg::ThrowCopyFormat("unexpected EOF in COPY data");
      case pg::BinaryStop::Row:
      case pg::BinaryStop::Width:
        SDB_UNREACHABLE();
    }
  } catch (...) {
    return std::current_exception();
  }
  return nullptr;
}

struct BinaryRangeScan {
  std::unique_ptr<duckdb::RowWindow> window;
  duckdb::vector<duckdb::RowView> views;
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
    duckdb::ClientContext& context, std::unique_ptr<duckdb::ScanFile> file,
    std::span<const duckdb::LogicalType> types) {
    return std::unique_ptr<BinaryRanges>{
      new BinaryRanges{context, std::move(file), types}};
  }

  double Progress() const { return _file->Progress(); }

  bool ReadRow(duckdb::idx_t offset, size_t columns, std::string& out) const {
    const auto start = out.size();
    size_t want = 64 * 1024;
    while (true) {
      out.resize(start + want);
      const auto got =
        _file->Rows().ReadFully(out.data() + start, want, offset);
      const std::string_view bytes{out.data() + start, got};
      size_t at = 0;
      const auto need = [&](size_t n) { return at + n <= bytes.size(); };
      bool complete = false;
      if (need(sizeof(int16_t)) &&
          static_cast<size_t>(static_cast<int16_t>(
            absl::big_endian::Load16(bytes.data()))) == columns) {
        at = sizeof(int16_t);
        complete = true;
        for (size_t column = 0; column < columns && complete; ++column) {
          if (!need(sizeof(int32_t))) {
            complete = false;
            break;
          }
          const auto length =
            static_cast<int32_t>(absl::big_endian::Load32(bytes.data() + at));
          at += sizeof(int32_t);
          if (length > 0) {
            complete = need(static_cast<size_t>(length));
            at += static_cast<size_t>(length);
          }
        }
      }
      if (complete) {
        out.resize(start + at);
        return true;
      }
      if (got < want) {
        out.resize(start);
        return false;
      }
      want *= 2;
    }
  }

  ~BinaryRanges() { _walker.CancelAndDrain(); }

  bool Claim(BinaryRangeScan& scan) {
    duckdb::idx_t range;
    if (!_ranges->Claim(range)) {
      return false;
    }
    scan.range = range;
    scan.error = nullptr;
    scan.batch = {};
    scan.batch.seq = range;
    return true;
  }

  bool Intake() const { return _ranges->Intake(); }

  bool Park(duckdb::idx_t range, duckdb::TableFunctionInput& input) {
    return _ranges->Park(range, input);
  }

  bool Read(BinaryRangeScan& scan) {
    const auto range = scan.range;
    if (_ranges->Intake()) {
      return NextPiece(scan, range);
    }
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
    if (exact != kNoPos && end > exact) {
      const auto& bytes = *scan.window->bytes;
      scan.batch.offset = exact;
      scan.batch.AddView({bytes.data + (exact - bytes.offset), end - exact});
    }
    return true;
  }

  void Finish(duckdb::idx_t range) { _ranges->Finish(range); }

  void FailIntake() { _ranges->FailIntake(); }

 private:
  bool NextViews(BinaryRangeScan& scan, duckdb::idx_t range) {
    duckdb::RowIntake intake{*scan.window};
    if (!intake.StartViews(range, _stream_bytes, scan.views)) {
      return false;
    }
    const auto begin = intake.claim.begin;
    if (_halted.load(std::memory_order_relaxed)) {
      intake.CutViews(intake.read_to, nullptr);
      return true;
    }
    pg::CopyBatchBuilder builder{pg::CopyBatchFormat::Binary,
                                 std::numeric_limits<size_t>::max()};
    builder.ExpectFields(_widths.size());
    try {
      if (_trailer.load(std::memory_order_relaxed) && intake.read_to > begin) {
        pg::ThrowCopyFormat("received copy data after EOF marker");
      }
      if (const auto& carry = intake.claim.carry; intake.from > begin) {
        builder.Feed(
          {carry->data + (begin - carry->offset), intake.from - begin}, false);
      }
      for (const auto& view : scan.views) {
        builder.Feed({view.data, view.size}, true);
      }
      if (intake.read_to >= _ranges->Size()) {
        builder.Finish();
      }
    } catch (...) {
      scan.error = std::current_exception();
      _halted.store(true, std::memory_order_relaxed);
    }
    if (builder.Ended()) {
      _trailer.store(true, std::memory_order_relaxed);
    }
    const auto partial = scan.error ? std::string_view{} : builder.Partial();
    const auto end = intake.read_to - partial.size();
    auto carry = partial.empty() ? nullptr : Carry(end, partial);
    if (end > begin || scan.error || intake.read_to >= _ranges->Size()) {
      intake.CutViews(end, std::move(carry));
    } else {
      intake.CarryViews(std::move(carry));
    }
    if (auto batch = builder.Take()) {
      scan.batch = std::move(*batch);
      scan.batch.seq = range;
      scan.batch.offset = begin;
    }
    return true;
  }

  duckdb::shared_ptr<duckdb::RowBytes> Carry(duckdb::idx_t offset,
                                             std::string_view partial) const {
    auto carry = duckdb::make_shared_ptr<duckdb::RowBytes>();
    carry->owned =
      _allocator.Allocate(partial.size() + duckdb::RowWindow::PADDING);
    auto* data = reinterpret_cast<char*>(carry->owned.get());
    std::memcpy(data, partial.data(), partial.size());
    std::memset(data + partial.size(), 0, duckdb::RowWindow::PADDING);
    carry->capacity = partial.size();
    carry->data = data;
    carry->offset = offset;
    carry->size = partial.size();
    return carry;
  }

  bool NextPiece(BinaryRangeScan& scan, duckdb::idx_t range) {
    if (!scan.window) {
      scan.window = std::make_unique<duckdb::RowWindow>(*_ranges);
    }
    if (_views) {
      return NextViews(scan, range);
    }
    auto& window = *scan.window;
    duckdb::RowIntake intake{window};
    if (!intake.Start(range, _stream_bytes)) {
      return false;
    }
    const auto begin = intake.claim.begin;
    const auto& bytes = *window.bytes;
    const std::string_view view{bytes.data, window.read_to - bytes.offset};
    auto at = begin - bytes.offset;
    const auto stop = pg::WalkBinaryRows(view, at, view.size());
    if (const auto end = bytes.offset + at; end > begin) {
      intake.Cut(end);
      scan.batch.offset = begin;
      scan.batch.AddView({bytes.data + (begin - bytes.offset), end - begin});
      return true;
    }
    const auto left = window.read_to - begin;
    if (window.read_to < _ranges->Size() &&
        (stop == pg::BinaryStop::More ||
         (stop == pg::BinaryStop::Trailer && left == sizeof(int16_t)))) {
      intake.CarryOn(duckdb::RowSearch{});
      return true;
    }
    intake.Cut(window.read_to);
    if (auto error = StopError(stop, view, at, left, _widths.size())) {
      scan.error = std::move(error);
    }
    return true;
  }

  BinaryRanges(duckdb::ClientContext& context,
               std::unique_ptr<duckdb::ScanFile> file,
               std::span<const duckdb::LogicalType> types)
    : _file{std::move(file)},
      _allocator{duckdb::BufferAllocator::Get(context)},
      _walker{context},
      _ahead_limit{duckdb::TaskScheduler::QueryThreads(context) *
                   kWalkAheadBytesPerThread} {
    _widths.reserve(types.size());
    for (const auto& type : types) {
      _widths.push_back(BinaryWidth(type));
    }
    std::string header(pg::kPgCopyHeader.size(), '\0');
    const auto size = _file->Size();
    const auto got = _file->Rows().ReadFully(header.data(), header.size(), 0);
    _start =
      header.size() + pg::BinaryCopyHeaderExtension({header.data(), got});
    if (_file->Stream()) {
      for (auto at = header.size(); at < _start;) {
        const auto want = std::min(_start - at, header.size());
        if (_file->Rows().ReadFully(header.data(), want, at) < want) {
          pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
        }
        at += want;
      }
    } else if (_start > size) {
      pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
    }
    if (_file->Stream()) {
      _file->ReadInOrder();
      _stream_bytes = duckdb::RowInput::StreamBytes(_file->HostStream());
      _views = _file->Rows().Viewable();
      _ranges = std::make_unique<duckdb::RowRanges>(
        duckdb::BufferAllocator::Get(context), _file->Rows(), _start, size,
        _stream_bytes);
      return;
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
      auto at = pos - bytes.offset;
      const auto stop = pg::WalkBinaryRows(view, at, limit - bytes.offset);
      pos = bytes.offset + at;
      if (pos >= limit) {
        break;
      }
      if (stop == pg::BinaryStop::More && window.read_to < size) {
        Ensure(window, keep, window.read_to + kProbeBytes);
        continue;
      }
      if (!error) {
        return kNoPos;
      }
      *stopped = true;
      if (auto stop_error =
            StopError(stop, view, at, size - pos, _widths.size())) {
        *error = std::move(stop_error);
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
  duckdb::Allocator& _allocator;
  duckdb::TaskExecutor _walker;
  const duckdb::idx_t _ahead_limit;
  std::unique_ptr<duckdb::RowRanges> _ranges;
  std::vector<int32_t> _widths;
  size_t _start = 0;
  duckdb::idx_t _stream_bytes = 0;
  bool _views = false;
  std::atomic_bool _trailer{false};
  std::atomic_bool _halted{false};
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
  CopyFromGlobalState(duckdb::ClientContext& context,
                      std::unique_ptr<BinaryRanges> ranges_p,
                      pg::CopyInTarget target)
    : target{std::move(target)},
      max_threads{duckdb::TaskScheduler::QueryThreads(context)},
      ranges{std::move(ranges_p)} {}

  duckdb::idx_t MaxThreads() const final { return max_threads; }

  pg::CopyInTarget target;
  duckdb::idx_t max_threads;
  CopyErrors errors{target};
  std::unique_ptr<BinaryRanges> ranges;
};

struct CopyFromLocalState final : public duckdb::LocalTableFunctionState {
  bool read = false;
  std::vector<duckdb::column_t> outputs;
  size_t row_number = formats::kNoColumn;
  std::string lookup_bytes;
  std::vector<int64_t> lookup_starts;
  std::vector<duckdb::idx_t> lookup_index;
  duckdb::PushedFilters filters;
  std::optional<formats::BinaryCopyDecoder> parser;
  BinaryRangeScan scan;
};

}  // namespace

std::unique_ptr<duckdb::ScanFile> OpenCopyFromFile(
  duckdb::ClientContext& context, const std::string& path) {
  duckdb::CSVReaderOptions options;
  const duckdb::OpenFileInfo info{path};
  auto manager = duckdb::CSVBufferManager::Open(context, options, info, false);
  return std::make_unique<duckdb::ScanFile>(context, info, std::move(manager));
}

double CopyFromProgress(const duckdb::GlobalTableFunctionState& state) {
  return 100.0 * state.Cast<CopyFromGlobalState>().ranges->Progress();
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> InitCopyFromGlobal(
  duckdb::ClientContext& context, std::unique_ptr<duckdb::ScanFile> file,
  pg::CopyInTarget target) {
  auto ranges = BinaryRanges::Open(context, std::move(file), target.types);
  return duckdb::make_uniq<CopyFromGlobalState>(context, std::move(ranges),
                                                std::move(target));
}

duckdb::unique_ptr<duckdb::LocalTableFunctionState> InitCopyFromLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  auto result = duckdb::make_uniq<CopyFromLocalState>();
  result->outputs.assign(input.column_ids.begin(), input.column_ids.end());
  if (const auto& virtuals =
        duckdb::TableFunctionFileInitInput::Get(input).virtual_columns) {
    for (size_t i = 0; i < result->outputs.size(); ++i) {
      const auto entry = virtuals->find(result->outputs[i]);
      if (entry != virtuals->end() &&
          entry->second ==
            duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
        result->row_number = i;
      }
    }
  }
  result->filters.Initialize(context.client, input.filters.get());
  return result;
}

bool ClaimCopyFromRange(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  if (!l.parser) {
    l.parser.emplace(context, g.target, l.outputs,
                     l.filters.Empty() ? nullptr : &l.filters, l.row_number);
  }
  l.read = false;
  if (g.errors.Failed() || !g.ranges->Claim(l.scan)) {
    return false;
  }
  if (g.ranges->Intake()) {
    return true;
  }
  absl::Cleanup fail = [&] { g.ranges->FailIntake(); };
  g.ranges->Read(l.scan);
  std::move(fail).Cancel();
  l.read = true;
  l.parser->Start(l.scan.batch);
  return true;
}

void ScanCopyFrom(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  l.filters.UseOrder(input.filter_order);
  auto& parser = *l.parser;
  auto& scan = l.scan;
  absl::Cleanup fail = [&] { g.ranges->FailIntake(); };
  if (!l.read) {
    if (g.ranges->Park(scan.range, input)) {
      std::move(fail).Cancel();
      output.SetChildCardinality(0);
      return;
    }
    l.read = true;
    if (!g.ranges->Read(scan)) {
      std::move(fail).Cancel();
      output.SetChildCardinality(0);
      return;
    }
    parser.Start(scan.batch);
  }
  duckdb::idx_t row = 0;
  while (parser.Active() && row < STANDARD_VECTOR_SIZE) {
    row = parser.Parse(output, row);
    if (parser.Failed()) {
      output.SetChildCardinality(0);
      g.errors.FailRow(parser.Seq(), parser.Error());
      std::move(fail).Cancel();
      return;
    }
    if (parser.Exhausted()) {
      const auto lines = parser.Lines();
      parser.Stop();
      scan.batch = {};
      scan.views.clear();
      g.ranges->Finish(scan.range);
      g.errors.Finish(scan.range, lines);
      if (scan.error) {
        output.SetChildCardinality(0);
        g.errors.FailStream(scan.range, std::move(scan.error), lines);
        std::move(fail).Cancel();
        return;
      }
    }
  }
  std::move(fail).Cancel();
  output.SetChildCardinality(row);
}

void LookupCopyFrom(duckdb::ClientContext& context,
                    duckdb::TableFunctionInput& input,
                    duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  if (!l.parser) {
    l.parser.emplace(context, g.target, l.outputs,
                     l.filters.Empty() ? nullptr : &l.filters, l.row_number);
  }
  l.filters.UseOrder(input.filter_order);
  l.lookup_bytes.clear();
  l.lookup_starts.clear();
  l.lookup_index.clear();
  for (duckdb::idx_t i = 0; i < input.pk_lookups.size(); ++i) {
    const auto offset = input.pk_lookups[i];
    if (offset >= 0 &&
        g.ranges->ReadRow(static_cast<duckdb::idx_t>(offset),
                          g.target.types.size(), l.lookup_bytes)) {
      l.lookup_starts.push_back(offset);
      l.lookup_index.push_back(i);
    }
  }
  pg::CopyBatch batch;
  batch.AddView(l.lookup_bytes);
  auto& parser = *l.parser;
  parser.Start(batch, l.lookup_starts);
  const auto rows = l.lookup_starts.empty() ? 0 : parser.Parse(output, 0);
  if (parser.Failed()) {
    formats::ThrowCopyRowError(g.target, parser.Error(),
                               parser.Error().record + 1);
  }
  parser.Stop();
  const bool narrowed = !l.filters.Empty() && rows < l.lookup_starts.size();
  for (duckdb::idx_t w = 0; w < rows; ++w) {
    input.pk_survivors[w] =
      l.lookup_index[narrowed ? l.filters.Rows().get_index(w) : w];
  }
  output.SetChildCardinality(rows);
}

}  // namespace sdb::connector
