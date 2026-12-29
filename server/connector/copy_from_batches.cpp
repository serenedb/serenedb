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

#include "connector/copy_from_batches.hpp"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/multi_file/table_function_multi_file.hpp>
#include <iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp>
#include <iresearch/execution/operator/csv_scanner/csv_reader_options.hpp>
#include <iresearch/formats/copy_from.hpp>
#include <iresearch/formats/range_lines.hpp>
#include <iresearch/formats/row_chain.hpp>
#include <iresearch/formats/row_input.hpp>
#include <iresearch/formats/row_ranges.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/binary_copy_decoder.hpp>
#include <iresearch/pg/copy_batch_builder.hpp>
#include <iresearch/pg/copy_binary.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::connector {
namespace {

constexpr size_t kProbeRows = 4;

int32_t BinaryWidth(const duckdb::LogicalType& type) {
  if (type.IsNamed()) {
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
    const auto stop = irs::pg::StepBinaryRow(bytes, pos, widths.size(), widths);
    if (stop == irs::pg::BinaryStop::Trailer) {
      return row != 0 && bytes.size() - pos == sizeof(int16_t);
    }
    if (stop != irs::pg::BinaryStop::Row) {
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
  std::optional<duckdb::RowIntake> intake;
  std::vector<duckdb::RowView> views;
  irs::pg::CopyBatch batch;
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

  duckdb::idx_t MaxThreads(duckdb::ClientContext& context) const {
    return _ranges->MaxThreads(context);
  }

  std::unique_ptr<duckdb::RowLookup> Lookup() const {
    return std::make_unique<duckdb::RowLookup>(*_ranges);
  }

  bool ReadRow(duckdb::RowLookup& lookup, duckdb::idx_t offset,
               const irs::pg::CopyInTarget& target, std::string& out) const {
    if (offset < _start) {
      return false;
    }
    const auto columns = target.types.size();
    auto stop = irs::pg::BinaryStop::More;
    duckdb::idx_t end = 0;
    const auto found = lookup.Record(
      offset, end,
      [&](const char* start, duckdb::idx_t available) -> duckdb::optional_idx {
        size_t size = 0;
        stop = irs::pg::StepBinaryRow({start, available}, size, columns, {});
        if (stop == irs::pg::BinaryStop::More) {
          return {};
        }
        return size;
      });
    if (!found.IsValid()) {
      return false;
    }
    const auto base = found.GetIndex();
    if (stop == irs::pg::BinaryStop::Row) {
      out.append(lookup.At(base), end - base);
      return true;
    }
    const std::string_view bytes{lookup.At(base), lookup.End() - base};
    if (auto error = irs::pg::BinaryStopError(stop, bytes, 0, columns)) {
      irs::pg::ThrowCopyRowError(target, {.error = std::move(error)},
                                 absl::StrCat("byte offset ", offset));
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

  duckdb::RowTurn Read(BinaryRangeScan& scan,
                       duckdb::optional_ptr<duckdb::TableFunctionInput> input) {
    const auto range = scan.range;
    if (_ranges->Intake()) {
      return NextViews(scan, range, input);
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
      return duckdb::RowTurn::TAKEN;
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
    return duckdb::RowTurn::TAKEN;
  }

  void Finish(duckdb::idx_t range) { _ranges->Finish(range); }

  void FailIntake() { _ranges->FailIntake(); }

 private:
  duckdb::RowTurn NextViews(
    BinaryRangeScan& scan, duckdb::idx_t range,
    duckdb::optional_ptr<duckdb::TableFunctionInput> input) {
    if (!scan.intake) {
      scan.intake.emplace(Window(scan));
      if (!scan.intake->ReadViews(range, _stream_bytes, scan.views)) {
        scan.intake.reset();
        return duckdb::RowTurn::ENDED;
      }
    }
    const auto turn = scan.intake->ClaimTurn(input);
    if (turn == duckdb::RowTurn::PARKED) {
      return turn;
    }
    absl::Cleanup done = [&scan] { scan.intake.reset(); };
    if (turn == duckdb::RowTurn::ENDED) {
      return turn;
    }
    auto& intake = *scan.intake;
    const auto begin = intake.claim.begin;
    if (_halted.load(std::memory_order_relaxed)) {
      intake.CutViews(intake.read_to, nullptr);
      return duckdb::RowTurn::TAKEN;
    }
    SDB_ASSERT(intake.from - begin == _builder.Partial().size());
    try {
      for (const auto& view : scan.views) {
        _builder.Feed({view.data, view.size}, true);
      }
      if (intake.read_to >= _ranges->Size()) {
        _builder.Finish();
      }
    } catch (...) {
      scan.error = std::current_exception();
      _halted.store(true, std::memory_order_relaxed);
    }
    if (auto batch = _builder.Take()) {
      scan.batch = std::move(*batch);
      scan.batch.seq = range;
      scan.batch.offset = begin;
    }
    const auto end =
      intake.read_to - (scan.error ? 0 : _builder.Partial().size());
    SDB_ASSERT(!scan.error || end > begin);
    if (end > begin) {
      intake.CutViews(end, nullptr);
    } else {
      intake.CarryViews(nullptr);
    }
    return duckdb::RowTurn::TAKEN;
  }

  BinaryRanges(duckdb::ClientContext& context,
               std::unique_ptr<duckdb::ScanFile> file,
               std::span<const duckdb::LogicalType> types)
    : _file{std::move(file)} {
    _widths.reserve(types.size());
    for (const auto& type : types) {
      _widths.push_back(BinaryWidth(type));
    }
    _builder.ExpectFields(_widths.size());
    std::array<char, irs::pg::kPgCopyHeader.size()> header;
    const auto size = _file->Size();
    const auto got = _file->Rows().ReadFully(header.data(), header.size(), 0);
    _start =
      header.size() + irs::pg::BinaryCopyHeaderExtension({header.data(), got});
    if (!_file->Stream() && _start > size) {
      irs::pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
    }
    if (_file->Stream()) {
      for (auto at = header.size(); at < _start;) {
        const auto want = std::min(_start - at, header.size());
        if (_file->Rows().ReadFully(header.data(), want, at) < want) {
          irs::pg::ThrowCopyFormat("invalid COPY file header (wrong length)");
        }
        at += want;
      }
      _file->ReadInOrder();
      _stream_bytes = duckdb::RowInput::StreamBytes(_file->HostStream());
      SDB_ASSERT(_file->Rows().Viewable());
      _ranges = std::make_unique<duckdb::RowRanges>(
        duckdb::BufferAllocator::Get(context), _file->Rows(), _start, size,
        _stream_bytes);
      return;
    }
    const auto range_bytes = duckdb::RowRanges::RangeBytes(
      size - _start, duckdb::TaskScheduler::QueryThreads(context));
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
      const auto stop = irs::pg::WalkBinaryRows(view, at, limit - bytes.offset);
      pos = bytes.offset + at;
      if (pos >= limit) {
        break;
      }
      if (stop == irs::pg::BinaryStop::More && window.read_to < size) {
        Ensure(window, keep, window.read_to + kProbeBytes);
        continue;
      }
      if (!error) {
        return kNoPos;
      }
      *stopped = true;
      if (stop == irs::pg::BinaryStop::Trailer) {
        Ensure(window, keep, pos + sizeof(int16_t) + 1);
      }
      const auto& end_bytes = *window.bytes;
      *error = irs::pg::BinaryStopError(
        stop, {end_bytes.data, window.read_to - end_bytes.offset},
        pos - end_bytes.offset, _widths.size());
      break;
    }
    return pos;
  }

  std::unique_ptr<duckdb::ScanFile> _file;
  std::unique_ptr<duckdb::RowRanges> _ranges;
  irs::TrackedVector<int32_t> _widths;
  size_t _start = 0;
  duckdb::idx_t _stream_bytes = 0;
  std::atomic_bool _halted{false};
  irs::pg::CopyBatchBuilder _builder{irs::pg::CopyBatchFormat::Binary,
                                     std::numeric_limits<size_t>::max()};
  duckdb::RowChain<BinaryStart, BinaryEntry, 1> _chain;
};

class CopyErrors {
 private:
  auto Raise() const {
    return [this](const irs::pg::CopyRowError& error, duckdb::idx_t line) {
      irs::pg::ThrowCopyRowError(_target, error, absl::StrCat("line ", line));
    };
  }

 public:
  explicit CopyErrors(const irs::pg::CopyInTarget& target) : _target{target} {}

  void Finish(uint64_t seq, uint64_t lines) {
    _errors.Finish(seq, lines, Raise());
  }

  void FailRow(uint64_t seq, const irs::pg::CopyRowError& error) {
    _errors.Fail(seq, error.record, error, Raise());
  }

  bool Failed() const { return _errors.Failed(); }

 private:
  const irs::pg::CopyInTarget& _target;
  duckdb::RangeErrors<irs::pg::CopyRowError> _errors;
};

struct CopyFromGlobalState final : public duckdb::GlobalTableFunctionState {
  CopyFromGlobalState(duckdb::ClientContext& context,
                      std::unique_ptr<BinaryRanges> ranges_p,
                      irs::pg::CopyInTarget target)
    : target{std::move(target)},
      max_threads{ranges_p->MaxThreads(context)},
      ranges{std::move(ranges_p)} {}

  duckdb::idx_t MaxThreads() const final { return max_threads; }

  irs::pg::CopyInTarget target;
  duckdb::idx_t max_threads;
  CopyErrors errors{target};
  std::unique_ptr<BinaryRanges> ranges;
  std::vector<duckdb::column_t> outputs;
  size_t row_number = irs::pg::kNoColumn;
};

struct CopyFromLocalState final : public duckdb::LocalTableFunctionState {
  bool read = false;
  bool claimed_externally = false;
  bool holding = false;
  std::unique_ptr<duckdb::RowLookup> lookup;
  std::string lookup_bytes;
  irs::TrackedVector<int64_t> lookup_starts;
  duckdb::PushedFilters filters;
  std::optional<irs::pg::BinaryCopyDecoder> parser;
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
  return 100.0 *
         irs::utils::downCast<CopyFromGlobalState>(state).ranges->Progress();
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitCopyFromGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input,
  std::unique_ptr<duckdb::ScanFile> file, irs::pg::CopyInTarget target) {
  auto ranges = BinaryRanges::Open(context, std::move(file), target.types);
  auto result = std::make_unique<CopyFromGlobalState>(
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

std::unique_ptr<duckdb::LocalTableFunctionState> InitCopyFromLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  auto result = std::make_unique<CopyFromLocalState>();
  result->filters.Initialize(context.client, input.filters.get());
  return result;
}

bool ClaimCopyFromRange(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input) {
  auto& g = irs::utils::downCast<CopyFromGlobalState>(*input.global_state);
  auto& l = irs::utils::downCast<CopyFromLocalState>(*input.local_state);
  l.read = false;
  l.claimed_externally = true;
  return !g.errors.Failed() && g.ranges->Claim(l.scan);
}

namespace {

irs::pg::BinaryCopyDecoder& Parser(duckdb::ClientContext& context,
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
  auto& g = irs::utils::downCast<CopyFromGlobalState>(*input.global_state);
  auto& l = irs::utils::downCast<CopyFromLocalState>(*input.local_state);
  l.filters.UseOrder(input.filter_order);
  auto& scan = l.scan;
  absl::Cleanup fail = [&] { g.ranges->FailIntake(); };
  if (!l.read) {
    if (!scan.intake && g.ranges->Park(scan.range, input)) {
      std::move(fail).Cancel();
      output.SetChildCardinality(0);
      return;
    }
    const auto turn = g.ranges->Read(scan, input);
    if (turn == duckdb::RowTurn::PARKED) {
      std::move(fail).Cancel();
      output.SetChildCardinality(0);
      return;
    }
    l.read = true;
    if (turn == duckdb::RowTurn::ENDED) {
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
        g.errors.FailRow(scan.range,
                         {.error = std::move(scan.error), .record = lines});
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
  auto& g = irs::utils::downCast<CopyFromGlobalState>(*input.global_state);
  auto& l = irs::utils::downCast<CopyFromLocalState>(*input.local_state);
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
  auto& g = irs::utils::downCast<CopyFromGlobalState>(*input.global_state);
  auto& l = irs::utils::downCast<CopyFromLocalState>(*input.local_state);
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
                          g.target, l.lookup_bytes)) {
      input.pk_survivors[l.lookup_starts.size()] = i;
      l.lookup_starts.push_back(offset);
    }
  }
  irs::pg::CopyBatch batch;
  batch.AddView(l.lookup_bytes);
  auto& parser = Parser(context, g, l);
  parser.Start(batch, l.lookup_starts);
  const auto rows = l.lookup_starts.empty() ? 0 : parser.Parse(output, 0);
  if (parser.Failed()) {
    irs::pg::ThrowCopyRowError(
      g.target, parser.Error(),
      absl::StrCat("byte offset ", l.lookup_starts[parser.Error().record]));
  }
  parser.Stop();
  if (!l.filters.Empty() && rows < l.lookup_starts.size()) {
    l.filters.Remap(input.pk_survivors, rows);
  }
  output.SetChildCardinality(rows);
}

}  // namespace sdb::connector
