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
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp>
#include <duckdb/execution/operator/csv_scanner/csv_reader_options.hpp>
#include <duckdb/formats/copy_from.hpp>
#include <duckdb/formats/range_lines.hpp>
#include <duckdb/formats/row_chain.hpp>
#include <duckdb/formats/row_input.hpp>
#include <duckdb/formats/row_ranges.hpp>
#include <duckdb/function/table_function.hpp>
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
    const auto stop = pg::StepBinaryRow(bytes, pos, widths.size(), widths);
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
constexpr size_t kProbeBytes = size_t{1} << 16;
constexpr size_t kNoPos = std::string_view::npos;

struct BinaryEntry {
  size_t begin = kNoPos;
  size_t end = kNoPos;
  bool computed = false;
};

struct BinaryStart {
  size_t offset = kNoPos;

  uint8_t Origin() const { return 0; }
  bool Accepts(const BinaryEntry& entry) const {
    return offset == kNoPos || entry.begin == offset;
  }
  BinaryStart Next(const BinaryEntry& entry) const {
    return {offset == kNoPos ? kNoPos : entry.end};
  }
};

struct BinaryRangeScan {
  std::unique_ptr<duckdb::RowWindow> window;
  duckdb::vector<duckdb::RowView> views;
  pg::CopyBatch batch;
  duckdb::idx_t range = 0;
  std::exception_ptr error;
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

  std::unique_ptr<duckdb::RowLookup> Lookup() const {
    return std::make_unique<duckdb::RowLookup>(*_ranges);
  }

  bool ReadRow(duckdb::RowLookup& lookup, duckdb::idx_t offset, size_t columns,
               std::string& out) const {
    if (offset < _start) {
      return false;
    }
    auto stop = pg::BinaryStop::More;
    duckdb::idx_t end = 0;
    const auto found = lookup.Record(
      offset, end,
      [&](const char* start, duckdb::idx_t available) -> duckdb::optional_idx {
        size_t size = 0;
        stop = pg::StepBinaryRow({start, available}, size, columns, {});
        if (stop == pg::BinaryStop::More) {
          return {};
        }
        return size;
      });
    if (!found.IsValid()) {
      return false;
    }
    const auto base = found.GetIndex();
    if (stop == pg::BinaryStop::Row) {
      out.append(lookup.At(base), end - base);
      return true;
    }
    const std::string_view bytes{lookup.At(base), lookup.End() - base};
    if (auto error = pg::BinaryStopError(stop, bytes, 0, columns)) {
      std::rethrow_exception(error);
    }
    return false;
  }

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
    auto& window = Window(scan);
    const auto begin = _ranges->RangeBegin(range);
    const auto limit = _ranges->RangeEnd(range);
    const auto count = _ranges->RangeCount();
    window.Start(begin, true);
    Ensure(window, begin, limit + kProbeBytes);
    if (range != 0) {
      _chain.Speculate(range, [&] {
        if (const auto guess = Guess(window, begin, limit); guess != kNoPos) {
          if (const auto walked = Walk(window, guess, limit, nullptr);
              walked != kNoPos) {
            _chain.Publish(range, 0, {guess, walked, true}, count);
          }
        }
      });
    }
    const auto start = _chain.StartState(
      range, count, [&](duckdb::idx_t missing, const BinaryStart& from) {
        duckdb::RowWindow other{*_ranges};
        other.Start(_ranges->RangeBegin(missing), true);
        std::exception_ptr ignored;
        size_t stop = 0;
        return Exact(other, missing, from, ignored, stop);
      });
    if (start.offset == kNoPos) {
      return true;
    }
    auto end = kNoPos;
    if (const auto entry = _chain.Entry(range, 0);
        entry.computed && entry.begin == start.offset && entry.end != kNoPos) {
      end = entry.end;
      Ensure(window, begin, end);
    } else {
      _chain.Speculate(range, [&] {
        _chain.Publish(range, 0, Exact(window, range, start, scan.error, end),
                       count, true);
      });
    }
    if (end > start.offset) {
      const auto& bytes = *window.bytes;
      scan.batch.offset = start.offset;
      scan.batch.AddView(
        {bytes.data + (start.offset - bytes.offset), end - start.offset});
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
    auto& window = Window(scan);
    if (_views) {
      return NextViews(scan, range);
    }
    duckdb::RowIntake intake{window};
    if (!intake.Start(range, _stream_bytes)) {
      return false;
    }
    const auto begin = intake.claim.begin;
    const auto& bytes = *window.bytes;
    const std::string_view view{bytes.data, window.read_to - bytes.offset};
    size_t at = begin - bytes.offset;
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
    if (auto error = pg::BinaryStopError(stop, view, at, _widths.size())) {
      scan.error = std::move(error);
    }
    return true;
  }

  BinaryRanges(duckdb::ClientContext& context,
               std::unique_ptr<duckdb::ScanFile> file,
               std::span<const duckdb::LogicalType> types)
    : _file{std::move(file)},
      _allocator{duckdb::BufferAllocator::Get(context)} {
    _widths.reserve(types.size());
    for (const auto& type : types) {
      _widths.push_back(BinaryWidth(type));
    }
    std::array<char, pg::kPgCopyHeader.size()> header;
    const auto size = _file->Size();
    const auto got = _file->Rows().ReadFully(header.data(), header.size(), 0);
    _start =
      header.size() + pg::BinaryCopyHeaderExtension({header.data(), got});
    if (!_file->Stream() && _start > size) {
      pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
    }
    if (_file->Stream()) {
      for (auto at = header.size(); at < _start;) {
        const auto want = std::min(_start - at, header.size());
        if (_file->Rows().ReadFully(header.data(), want, at) < want) {
          pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
        }
        at += want;
      }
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
    _chain.Assign(std::max<duckdb::idx_t>(_ranges->RangeCount(), 1),
                  BinaryStart{_start});
  }

  void Ensure(duckdb::RowWindow& window, size_t keep, size_t to) {
    const auto size = _ranges->Size();
    while (window.read_to < std::min<duckdb::idx_t>(to, size)) {
      const auto before = window.read_to;
      window.Read(keep, std::max<duckdb::idx_t>(duckdb::RowWindow::PIECE,
                                                to - window.read_to));
      if (window.read_to == before) {
        return;
      }
    }
  }

  duckdb::RowWindow& Window(BinaryRangeScan& scan) {
    if (!scan.window) {
      scan.window = std::make_unique<duckdb::RowWindow>(*_ranges);
    }
    return *scan.window;
  }

  BinaryEntry Exact(duckdb::RowWindow& window, duckdb::idx_t range,
                    const BinaryStart& from, std::exception_ptr& error,
                    size_t& stop) {
    if (from.offset == kNoPos) {
      return {kNoPos, kNoPos, true};
    }
    const auto limit = _ranges->RangeEnd(range);
    Ensure(window, window.bytes ? window.bytes->offset : from.offset,
           std::max<duckdb::idx_t>(from.offset, limit) + kProbeBytes);
    bool stopped = false;
    stop = Walk(window, from.offset, limit, &error, &stopped);
    return {from.offset, stopped ? kNoPos : stop, true};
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
      size_t at = pos - bytes.offset;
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
      if (stop == pg::BinaryStop::Trailer) {
        Ensure(window, keep, pos + sizeof(int16_t) + 1);
      }
      const auto& end_bytes = *window.bytes;
      *error = pg::BinaryStopError(
        stop, {end_bytes.data, window.read_to - end_bytes.offset},
        pos - end_bytes.offset, _widths.size());
      break;
    }
    return pos;
  }

  std::unique_ptr<duckdb::ScanFile> _file;
  duckdb::Allocator& _allocator;
  std::unique_ptr<duckdb::RowRanges> _ranges;
  std::vector<int32_t> _widths;
  size_t _start = 0;
  duckdb::idx_t _stream_bytes = 0;
  bool _views = false;
  std::atomic_bool _trailer{false};
  std::atomic_bool _halted{false};
  duckdb::RowChain<BinaryStart, BinaryEntry, 1> _chain;
};

struct CopyFailure {
  formats::CopyRowError error;
  bool row = false;
};

class CopyErrors {
 private:
  auto Raise() const {
    return [this](const CopyFailure& failure, duckdb::idx_t line) {
      if (!failure.row) {
        std::rethrow_exception(failure.error.error);
      }
      formats::ThrowCopyRowError(_target, failure.error, line);
    };
  }

 public:
  explicit CopyErrors(const pg::CopyInTarget& target) : _target{target} {}

  void Finish(uint64_t seq, uint64_t lines) {
    _errors.Finish(seq, lines, Raise());
  }

  void FailRow(uint64_t seq, const formats::CopyRowError& error) {
    _errors.Fail(seq, error.record, {.error = error, .row = true}, Raise());
  }

  void FailStream(uint64_t seq, std::exception_ptr error, uint64_t record = 0) {
    _errors.Fail(seq, record, {.error = {.error = std::move(error)}}, Raise());
  }

  bool Failed() const { return _errors.Failed(); }

 private:
  const pg::CopyInTarget& _target;
  duckdb::RangeErrors<CopyFailure> _errors;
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
  std::vector<duckdb::column_t> outputs;
  size_t row_number = formats::kNoColumn;
};

struct CopyFromLocalState final : public duckdb::LocalTableFunctionState {
  bool read = false;
  bool claimed_externally = false;
  bool holding = false;
  std::unique_ptr<duckdb::RowLookup> lookup;
  std::string lookup_bytes;
  std::vector<int64_t> lookup_starts;
  duckdb::DataChunk lookup_walk;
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
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input,
  std::unique_ptr<duckdb::ScanFile> file, pg::CopyInTarget target) {
  auto ranges = BinaryRanges::Open(context, std::move(file), target.types);
  auto result = duckdb::make_uniq<CopyFromGlobalState>(
    context, std::move(ranges), std::move(target));
  result->outputs.assign(input.column_ids.begin(), input.column_ids.end());
  const auto& file_input = duckdb::TableFunctionFileInitInput::Get(input);
  for (size_t i = 0; i < result->outputs.size(); ++i) {
    if (file_input.VirtualColumn(result->outputs[i]) ==
        duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      result->row_number = i;
    }
  }
  return result;
}

duckdb::unique_ptr<duckdb::LocalTableFunctionState> InitCopyFromLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  auto result = duckdb::make_uniq<CopyFromLocalState>();
  result->filters.Initialize(context.client, input.filters.get());
  return result;
}

bool ClaimCopyFromRange(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  l.read = false;
  l.claimed_externally = true;
  return !g.errors.Failed() && g.ranges->Claim(l.scan);
}

namespace {

formats::BinaryCopyDecoder& Parser(duckdb::ClientContext& context,
                                   const CopyFromGlobalState& g,
                                   CopyFromLocalState& l) {
  if (!l.parser) {
    l.parser.emplace(context, g.target.types, g.outputs,
                     l.filters.Empty() ? nullptr : &l.filters, g.row_number);
  }
  return *l.parser;
}

void ScanClaimedRange(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  l.filters.UseOrder(input.filter_order);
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
    Parser(context, g, l).Start(scan.batch);
  }
  auto& parser = *l.parser;
  duckdb::idx_t row = 0;
  while (parser.Active() && row < STANDARD_VECTOR_SIZE) {
    const auto before = row;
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
    } else if (row == before) {
      break;
    }
  }
  std::move(fail).Cancel();
  output.SetChildCardinality(row);
}

}  // namespace

void ScanCopyFrom(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  if (l.claimed_externally) {
    ScanClaimedRange(context, input, output);
    return;
  }
  while (true) {
    if (!l.holding) {
      if (g.errors.Failed() || !g.ranges->Claim(l.scan)) {
        output.SetChildCardinality(0);
        return;
      }
      l.holding = true;
      l.read = false;
    }
    ScanClaimedRange(context, input, output);
    if (input.async_result.GetResultType() ==
        duckdb::AsyncResultType::BLOCKED) {
      return;
    }
    if (l.read && (!l.parser || !l.parser->Active())) {
      l.holding = false;
    }
    if (output.size() != 0) {
      return;
    }
  }
}

void LookupCopyFrom(duckdb::ClientContext& context,
                    duckdb::TableFunctionInput& input,
                    duckdb::DataChunk& output) {
  auto& g = input.global_state->Cast<CopyFromGlobalState>();
  auto& l = input.local_state->Cast<CopyFromLocalState>();
  l.filters.UseOrder(input.filter_order);
  if (!l.lookup) {
    l.lookup = g.ranges->Lookup();
  }
  l.lookup_bytes.clear();
  l.lookup_starts.clear();
  for (duckdb::idx_t i = 0; i < input.pk_lookups.size(); ++i) {
    const auto offset = input.pk_lookups[i];
    if (offset >= 0 &&
        g.ranges->ReadRow(*l.lookup, static_cast<duckdb::idx_t>(offset),
                          g.target.types.size(), l.lookup_bytes)) {
      input.pk_survivors[l.lookup_starts.size()] = i;
      l.lookup_starts.push_back(offset);
    }
  }
  pg::CopyBatch batch;
  batch.AddView(l.lookup_bytes);
  auto& parser = Parser(context, g, l);
  parser.Start(batch, l.lookup_starts);
  const auto parse = [&](duckdb::DataChunk& chunk) {
    const auto kept = parser.Parse(chunk, 0);
    if (parser.Failed()) {
      formats::ThrowCopyRowError(g.target, parser.Error(),
                                 parser.Error().record + 1);
    }
    return kept;
  };
  const auto keep = [&](duckdb::idx_t at, duckdb::idx_t kept) {
    const auto& walked = l.filters.Rows();
    const auto from = parser.WalkStart();
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      input.pk_survivors[at + i] =
        input.pk_survivors[from + walked.get_index(i)];
    }
  };
  duckdb::idx_t rows = 0;
  if (!l.lookup_starts.empty()) {
    rows = parse(output);
    if (!l.filters.Empty() && rows != 0) {
      keep(0, rows);
      while (parser.Lines() < l.lookup_starts.size()) {
        if (l.lookup_walk.ColumnCount() == 0) {
          l.lookup_walk.Initialize(context, output.GetTypes());
        } else {
          l.lookup_walk.Reset();
        }
        const auto kept = parse(l.lookup_walk);
        if (kept == 0) {
          break;
        }
        output.SetChildCardinality(rows);
        output.Flatten();
        for (duckdb::idx_t c = 0; c < output.ColumnCount(); ++c) {
          duckdb::VectorOperations::Copy(l.lookup_walk.data[c], output.data[c],
                                         kept, 0, rows);
        }
        keep(rows, kept);
        rows += kept;
      }
    }
  }
  parser.Stop();
  output.SetChildCardinality(rows);
}

}  // namespace sdb::connector
