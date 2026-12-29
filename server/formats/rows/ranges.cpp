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

#include "server/formats/rows/ranges.hpp"

#include <absl/algorithm/container.h>

#include <bit>

#include "absl/cleanup/cleanup.h"
#include "iresearch/io/cache/read_ahead_window.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace {

constexpr idx_t RANGE_OVERLAP = 1 << 12;
constexpr idx_t SYNC_WINDOW = 1 << 14;
constexpr idx_t WINDOW_BYTES = 1 << 18;
constexpr idx_t UNSETTLED_BYTES = 1 << 22;
constexpr idx_t REBASE_BYTES = 1 << 29;
constexpr idx_t ROW_LIMIT = idx_t(3) << 29;
constexpr idx_t INTAKE_AHEAD = 2;
constexpr idx_t INTAKE_OWNERS = 2;
constexpr idx_t CUT_SEARCH_BYTES = 1 << 16;
constexpr idx_t LINE_WALK_BYTES = 1 << 12;

[[noreturn]] void ThrowRowTooLong(idx_t at, const std::string& path) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("The row at byte ", at, " of \"", path, "\" is longer than ",
            ROW_LIMIT, " bytes, the longest row that can be read"));
}

class RowCarry final : public RowBuffer {
 public:
  RowCarry(Allocator& allocator, idx_t capacity_p)
    : data(allocator.Allocate(capacity_p + RowWindow::PADDING)),
      capacity(capacity_p) {
    memset(data.get() + capacity, 0, RowWindow::PADDING);
  }

  char* Append(const char* end, idx_t count) override {
    if (end != char_ptr_cast(data.get()) + used || capacity - used < count) {
      return nullptr;
    }
    return Take(count);
  }

  char* Take(idx_t count) {
    D_ASSERT(capacity - used >= count);
    char* out = char_ptr_cast(data.get()) + used;
    used += count;
    return out;
  }

 private:
  AllocatedData data;
  idx_t capacity;
  idx_t used = 0;
};

char LastDelimiterByte(const RowDialect& dialect) {
  return dialect.delimiter_size > 1
           ? dialect.delimiter_tail[dialect.delimiter_size - 2]
           : dialect.delimiter;
}

char* OwnedData(RowBytes& bytes) { return char_ptr_cast(bytes.owned.get()); }

idx_t Lead(RowBytes& bytes) {
  return NumericCast<idx_t>(bytes.data - OwnedData(bytes));
}

void Reserve(Allocator& allocator, RowBytes& bytes, idx_t need,
             idx_t capacity) {
  if (bytes.owned.IsSet() && bytes.capacity >= need) {
    return;
  }
  GrowAllocatedData(allocator, bytes.owned, 0, capacity, RowWindow::PADDING);
  bytes.capacity = capacity;
}

char* WriteAt(RowBytes& bytes, idx_t position) {
  return OwnedData(bytes) + Lead(bytes) + (position - bytes.offset);
}

bool QuotedEscape(const RowDialect& dialect) {
  return dialect.escape != '\0' && dialect.escape != dialect.quote;
}

bool OddCount(std::string_view bytes, char byte) {
  return CountSpecials(bytes, MatchAny(byte)) % 2 != 0;
}

bool Contains(std::string_view bytes, char byte) {
  return byte != '\0' && bytes.find(byte) != std::string_view::npos;
}

bool QuoteParity(const RowDialect& dialect) {
  return dialect.quoting == RowQuoting::ANYWHERE &&
         dialect.escape == dialect.quote;
}

idx_t FirstNewline(const RowDialect& dialect, const char* bytes, idx_t base,
                   idx_t begin, idx_t end, bool eof) {
  const auto at = [&](idx_t position) { return bytes[position - base]; };
  const bool escapes = QuotedEscape(dialect);
  const auto ends = [&](idx_t position, idx_t& found) {
    if (dialect.carriage_terms && at(position) == '\r') {
      if (position + 1 >= end) {
        if (!eof) {
          found = DConstants::INVALID_INDEX;
          return true;
        }
      } else if (at(position + 1) == '\n') {
        return false;
      }
    }
    if (escapes) {
      if (position > base && at(position - 1) == dialect.escape) {
        return false;
      }
      if (position > base + 1 && at(position - 1) == '\r' &&
          at(position - 2) == dialect.escape) {
        return false;
      }
    }
    found = position + 1;
    return true;
  };
  idx_t found;
  const std::string_view range(bytes + (begin - base), end - begin);
  for (idx_t block = 0; block < range.size(); block += CSV_BLOCK_BYTES) {
    uint64_t candidates =
      dialect.carriage_terms
        ? SpecialBits(range, block, MatchAny('\n', '\r'))
        : SpecialBits(range, block, MatchAny(dialect.line_break));
    while (candidates) {
      const idx_t position = begin + block + std::countr_zero(candidates);
      candidates &= candidates - 1;
      if (ends(position, found)) {
        return found;
      }
    }
  }
  return DConstants::INVALID_INDEX;
}

bool OpensRecord(const RowDialect& dialect, const char* bytes, idx_t base,
                 idx_t candidate, idx_t quote, idx_t limit) {
  const auto at = [&](idx_t position) { return bytes[position - base]; };
  if (quote + 1 >= limit) {
    return false;
  }
  const char before = quote == candidate ? '\n' : at(quote - 1);
  const char after = at(quote + 1);
  const bool field_start =
    before == LastDelimiterByte(dialect) || before == '\n' || before == '\r';
  const bool data_follows = after != dialect.delimiter && after != '\n' &&
                            after != '\r' && after != dialect.quote &&
                            after != dialect.escape;
  return field_start && data_follows;
}

}  // namespace
namespace {

class RowAheadCursor final : public RowSourceCursor {
 public:
  explicit RowAheadCursor(RowSource& source_p) : source(source_p) {}

  idx_t Read(char* data, idx_t count, idx_t offset) override {
    return source.Read(data, count, offset);
  }

  void ReadInPlace(idx_t begin, idx_t end) override {
    source.ReadInPlace(begin, end);
    const auto known = source.End();
    window.Until(known.IsValid() ? std::max(known.GetIndex(), end) : end);
    if (const auto range = window.Follow(begin, end); range.size) {
      source.Want(range.offset, range.offset + range.size);
    }
  }

 private:
  RowSource& source;
  ReadAheadWindow<SteppedRefill<ROW_PREFETCH_BYTES, ROW_PREFETCH_STEP>> window;
};

}  // namespace

std::unique_ptr<RowSourceCursor> RowSource::Cursor() {
  return std::make_unique<RowAheadCursor>(*this);
}

idx_t RowSource::ReadFully(char* data, idx_t count, idx_t offset) const {
  idx_t total = Read(data, count, offset);
  while (total < count && Live()) {
    const idx_t more = Read(data + total, count - total, offset + total);
    if (more == 0) {
      break;
    }
    total += more;
  }
  return total;
}

idx_t RowSource::ReadViews(char* data, idx_t count, idx_t offset) const {
  idx_t done = 0;
  std::vector<RowView> views;
  while (done < count) {
    views.clear();
    if (View(offset + done, count - done, views) == 0) {
      break;
    }
    for (const auto& view : views) {
      const idx_t take = std::min(view.size, count - done);
      memcpy(data + done, view.data, take);
      done += take;
      if (done == count) {
        break;
      }
    }
  }
  return done;
}

idx_t RowSync(const RowDialect& dialect, const char* bytes, idx_t base,
              idx_t begin, idx_t end, bool eof) {
  idx_t first = FirstNewline(dialect, bytes, base, begin, end, eof);
  if (first != DConstants::INVALID_INDEX && dialect.backslash) {
    const bool pairs = dialect.line_break == '\n';
    while (first < end) {
      const char byte = bytes[first - base];
      if (byte == dialect.line_break) {
        first++;
      } else if (pairs && byte == '\r' && first + 1 < end &&
                 bytes[first + 1 - base] == '\n') {
        first += 2;
      } else if (pairs && byte == '\r' && first + 1 == end && !eof) {
        return DConstants::INVALID_INDEX;
      } else {
        break;
      }
    }
    return first == end && !eof ? DConstants::INVALID_INDEX : first;
  }
  if (first == DConstants::INVALID_INDEX || !dialect.quote) {
    return first;
  }
  const idx_t window = first + SYNC_WINDOW;
  if (window > end && !eof) {
    return DConstants::INVALID_INDEX;
  }
  const idx_t limit = std::min(window, end);
  for (idx_t candidate = first; candidate < limit;) {
    const auto found = static_cast<const char*>(
      memchr(bytes + (candidate - base), dialect.quote, limit - candidate));
    if (!found) {
      break;
    }
    const idx_t quote = static_cast<idx_t>(found - bytes) + base;
    if (OpensRecord(dialect, bytes, base, candidate, quote, limit)) {
      return candidate;
    }
    const idx_t next = FirstNewline(dialect, bytes, base, quote, limit, true);
    if (next == DConstants::INVALID_INDEX || next >= limit) {
      break;
    }
    candidate = next;
  }
  return first;
}

RowRanges::RowRanges(Allocator& allocator_p, const RowLexer& lexer_p,
                     RowSource& source_p, idx_t start_p, idx_t size_p,
                     idx_t range_bytes_p, bool file_start_p)
  : allocator(allocator_p),
    lexer(&lexer_p),
    source(source_p),
    start(start_p),
    stream(size_p == std::numeric_limits<idx_t>::max()),
    file_start(file_start_p),
    piece_aligned(false),
    size(size_p) {
  Layout(range_bytes_p);
  ViewMemory();
}

RowRanges::RowRanges(Allocator& allocator_p, RowSource& source_p, idx_t start_p,
                     idx_t size_p, idx_t range_bytes_p, bool piece_aligned_p)
  : allocator(allocator_p),
    source(source_p),
    start(start_p),
    stream(size_p == std::numeric_limits<idx_t>::max()),
    file_start(true),
    piece_aligned(piece_aligned_p),
    size(size_p) {
  Layout(range_bytes_p);
  ViewMemory();
}

void RowRanges::ViewMemory() {
  auto memory = source.Memory();
  whole_buffer = std::move(memory.buffer);
  whole_data = memory.data;
}

void RowRanges::Layout(idx_t range_bytes_p) {
  const idx_t end = size.load(std::memory_order_relaxed);
  intake = stream && range_bytes_p != DConstants::INVALID_INDEX;
  bounds.clear();
  idx_t count;
  if (intake) {
    range_bytes = std::max<idx_t>(range_bytes_p, 1);
    count = std::numeric_limits<idx_t>::max();
  } else if (stream || range_bytes_p == DConstants::INVALID_INDEX) {
    range_bytes = end - std::min(start, end);
    count = 1;
  } else {
    range_bytes = std::max<idx_t>(range_bytes_p, 1);
    const idx_t data_size = end - std::min(start, end);
    count = std::max<idx_t>((data_size + range_bytes - 1) / range_bytes, 1);
    if (piece_aligned && count > 1) {
      bounds.push_back(start);
      for (idx_t at = start; at < end;) {
        const idx_t nominal = end - at > range_bytes ? at + range_bytes : end;
        const idx_t piece = nominal == end ? end : source.PieceStart(nominal);
        at = piece > at ? piece : nominal;
        bounds.push_back(at);
      }
      count = bounds.size() - 1;
    }
  }
  range_count.store(count, std::memory_order_release);
  CsvRangeStart first;
  first.line_end = start;
  first.last_position = start;
  chain.Assign(intake ? 1 : count, first);
  intake_begin = start;
  intake_carry.reset();
  intake_carry_to = start;
  intake_origin = CSVState::NOT_SET;
  intake_line_end = start;
  intake_resumed = false;
  idle_from = start;
  reading = 0;
  read_pos = start;
  serving = 0;
  intake_drained = false;
  failed = false;
}

void RowRanges::FoundEnd(idx_t end) {
  std::vector<InterruptState> wake;
  {
    const absl::MutexLock guard(&lock);
    if (end < size.load(std::memory_order_relaxed)) {
      size.store(end, std::memory_order_release);
    }
    WakeAllParked(wake);
  }
  for (auto& state : wake) {
    state.Callback();
  }
}

bool RowRanges::Parks(const TableFunctionInput& input) const {
  return intake && input.interrupt_state &&
         input.results_execution_mode ==
           AsyncResultsExecutionMode::TASK_EXECUTOR;
}

bool RowRanges::Park(idx_t range, TableFunctionInput& input) {
  if (!Parks(input)) {
    return false;
  }
  {
    const absl::MutexLock guard(&lock);
    if (failed || intake_drained) {
      return false;
    }
    if (reading != range || range > serving + INTAKE_AHEAD) {
      parked.push_back({range, false, *input.interrupt_state});
      input.async_result = AsyncResultType::BLOCKED;
      return true;
    }
    const idx_t from = read_pos;
    if ((serving == range && finished_ranges == range && idle_from < from) ||
        !source.Live() || source.Available(from) ||
        !source.Park(from, *input.interrupt_state)) {
      return false;
    }
  }
  input.async_result = AsyncResultType::BLOCKED;
  source.Parked();
  return true;
}

bool RowRanges::ParkCut(idx_t range, TableFunctionInput& input) {
  if (!Parks(input)) {
    return false;
  }
  const absl::MutexLock guard(&lock);
  if (failed || intake_drained || serving == range) {
    return false;
  }
  parked.push_back({range, true, *input.interrupt_state});
  input.async_result = AsyncResultType::BLOCKED;
  return true;
}

void RowRanges::WakeParked(std::vector<InterruptState>& wake) {
  for (idx_t i = 0; i < parked.size();) {
    auto& entry = parked[i];
    if (entry.cut
          ? entry.range == serving
          : (entry.range == reading && reading <= serving + INTAKE_AHEAD)) {
      wake.push_back(std::move(entry.state));
      entry = std::move(parked.back());
      parked.pop_back();
    } else {
      i++;
    }
  }
}

void RowRanges::WakeAllParked(std::vector<InterruptState>& wake) {
  for (auto& entry : parked) {
    wake.push_back(std::move(entry.state));
  }
  parked.clear();
}

void RowRanges::ReadInto(RowBytes& bytes, idx_t offset, idx_t count) {
  const idx_t end = Size();
  count = offset < end ? std::min(count, end - offset) : 0;
  if (whole_data) {
    if (count > 0) {
      source.Want(offset, offset + count);
      source.ReadInPlace(offset, offset + count);
    }
    bytes.buffer = whole_buffer;
    bytes.data = whole_data + offset;
    bytes.offset = offset;
    bytes.size = count;
    return;
  }
  if (bytes.capacity < count || !bytes.owned.IsSet()) {
    bytes.capacity = std::max<idx_t>(count, 1);
    bytes.owned = allocator.Allocate(bytes.capacity);
  }
  bytes.buffer.reset();
  bytes.data = OwnedData(bytes);
  bytes.offset = offset;
  bytes.size = count ? Read(OwnedData(bytes), count, offset) : 0;
  if (stream && bytes.size < count) {
    if (bytes.size > 0) {
      SourceEnded(offset + bytes.size);
    } else if (const auto known = source.End(); known.IsValid()) {
      FoundEnd(known.GetIndex());
    }
  }
}

void RowRanges::SourceEnded(idx_t read_to) {
  const auto known = source.End();
  if (known.IsValid()) {
    FoundEnd(known.GetIndex());
  } else if (!source.Live()) {
    FoundEnd(read_to);
  }
}

void RowRanges::ViewWholeFile(RowBytes& bytes, idx_t from) const {
  from = std::min(from, Size());
  bytes.owned.Reset();
  bytes.capacity = 0;
  bytes.buffer = whole_buffer;
  bytes.data = whole_data + from;
  bytes.offset = from;
  bytes.size = 0;
}

bool RowRanges::Empty(idx_t range, const RowBytes& bytes) const {
  D_ASSERT(range > 0);
  const idx_t end = RangeEnd(range);
  const idx_t first = FirstNewline(lexer->Dialect(), bytes.data, bytes.offset,
                                   RangeBegin(range) - 1, end, false);
  return first == DConstants::INVALID_INDEX || first == end;
}

void RowRanges::PublishEmpty(idx_t range, const RowBytes& bytes) {
  const idx_t end = RangeEnd(range);
  CsvRangeTransfer transfer;
  for (idx_t origin = 0; origin < CSV_RANGE_ORIGINS; origin++) {
    transfer[origin] =
      LexTransfer(bytes, end, end, static_cast<CSVState>(origin));
  }
  for (idx_t origin = 0; origin < CSV_RANGE_ORIGINS; origin++) {
    Publish(range, static_cast<CSVState>(origin), transfer[origin]);
  }
}

RowRangeBounds RowRanges::Bounds(idx_t range, RowBytes& bytes) {
  const idx_t begin = RangeBegin(range);
  const idx_t end = RangeEnd(range);
  const idx_t from = begin >= 3 ? begin - 3 : 0;
  idx_t want = end - from + RANGE_OVERLAP;
  ReadInto(bytes, from, want);
  RowRangeBounds bounds;
  if (range > 0 && Empty(range, bytes)) {
    bounds.begin = end;
    bounds.end = end;
    return bounds;
  }
  bounds.begin = range == 0 ? start : SyncIn(bytes, from, want, begin - 1);
  bounds.end =
    range + 1 == RangeCount() ? Size() : SyncIn(bytes, from, want, end - 1);
  bounds.end = std::max(bounds.end, bounds.begin);
  return bounds;
}

CSVState RowRanges::Origin(const RowBytes& bytes, idx_t begin) const {
  if (begin == start) {
    return CSVState::NOT_SET;
  }
  const char newline = bytes.data[begin - 1 - bytes.offset];
  return newline == '\r' && lexer->Dialect().carry_on
           ? CSVState::CARRIAGE_RETURN
           : CSVState::RECORD_SEPARATOR;
}

CsvRangeEntry RowRanges::Transfer(idx_t range, CSVState origin) {
  RowBytes bytes;
  const auto bounds = Bounds(range, bytes);
  return LexTransfer(bytes, bounds.begin, bounds.end, origin);
}

CsvRangeEntry RowRanges::LexTransfer(const RowBytes& bytes, idx_t begin,
                                     idx_t end, CSVState origin) const {
  RowCursor cursor;
  lexer->Start(cursor, begin, true, false);
  switch (origin) {
    case CSVState::QUOTED:
    case CSVState::QUOTED_NEW_LINE:
      cursor.in_quotes = 1;
      break;
    case CSVState::STANDARD:
      cursor.after_term = 0;
      break;
    case CSVState::CARRIAGE_RETURN:
      cursor.after_cr = 1;
      break;
    default:
      cursor.file_start = begin == start && file_start;
      break;
  }
  lexer->Feed(cursor, bytes.data, bytes.offset, end, true, nullptr);
  CsvRangeEntry entry;
  lexer->Finish(cursor, bytes.data, bytes.offset, end, end >= Size(), nullptr,
                origin, entry);
  return entry;
}

idx_t RowRanges::SyncAt(idx_t position) {
  const idx_t from = position >= 2 ? position - 2 : 0;
  idx_t want = RANGE_OVERLAP;
  RowBytes bytes;
  ReadInto(bytes, from, want);
  return SyncIn(bytes, from, want, position);
}

idx_t RowRanges::SyncIn(RowBytes& bytes, idx_t from, idx_t& want,
                        idx_t position) {
  while (true) {
    const idx_t available = bytes.offset + bytes.size;
    const bool eof = available >= Size();
    const idx_t found = RowSync(lexer->Dialect(), bytes.data, bytes.offset,
                                position, available, eof);
    if (found != DConstants::INVALID_INDEX) {
      return found;
    }
    if (eof) {
      return Size();
    }
    want *= 2;
    ReadInto(bytes, from, want);
  }
}

idx_t RowRanges::MaxThreads(ClientContext& context) const {
  return std::max<idx_t>(
    Intake() ? TaskScheduler::QueryThreads(context) : RangeCount(), 1);
}

bool RowRanges::Claim(idx_t& range) {
  const absl::MutexLock guard(&lock);
  const bool left =
    intake ? !failed && intake_begin < size.load(std::memory_order_relaxed)
           : next_range < range_count.load(std::memory_order_relaxed);
  if (!left) {
    return false;
  }
  range = next_range++;
  return true;
}

bool RowRanges::ClaimRead(idx_t range, idx_t& from) {
  const auto turn = [&] {
    return failed || intake_drained ||
           (reading == range && range <= serving + INTAKE_AHEAD);
  };
  {
    const absl::MutexLock guard(&lock);
    if (turn()) {
      from = read_pos;
      return !failed;
    }
  }
  TaskScheduler::BlockingScope blocking;
  const absl::MutexLock guard(&lock);
  lock.Await(absl::Condition(&turn));
  from = read_pos;
  return !failed;
}

void RowRanges::PassRead(idx_t to) {
  std::vector<InterruptState> wake;
  {
    const absl::MutexLock guard(&lock);
    D_ASSERT(to >= read_pos);
    read_pos = to;
    reading++;
    source.Release(to);
    WakeParked(wake);
  }
  for (auto& state : wake) {
    state.Callback();
  }
}

bool RowRanges::Idle(idx_t range, idx_t read_to) const {
  const absl::MutexLock guard(&lock);
  return serving == range && finished_ranges == range && idle_from < read_to;
}

bool RowRanges::ClaimCut(idx_t range, RowClaim& claim) {
  std::vector<InterruptState> wake;
  absl::Cleanup notify = [&wake] {
    for (auto& state : wake) {
      state.Callback();
    }
  };
  const auto turn = [&] {
    return failed || intake_drained || serving == range;
  };
  const auto take = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    if (failed) {
      return false;
    }
    if (intake_begin >= size.load(std::memory_order_relaxed)) {
      intake_drained = true;
      serving++;
      finished_ranges++;
      WakeAllParked(wake);
      return false;
    }
    claim.begin = intake_begin;
    claim.carry = std::move(intake_carry);
    claim.views = std::move(intake_views);
    intake_views.clear();
    claim.carry_to = intake_carry_to;
    claim.origin = intake_origin;
    claim.line_end = intake_line_end;
    claim.resumed = intake_resumed;
    if (intake_resumed) {
      claim.search = intake_search;
    }
    return true;
  };
  {
    const absl::MutexLock guard(&lock);
    if (turn()) {
      return take();
    }
  }
  TaskScheduler::BlockingScope blocking;
  const absl::MutexLock guard(&lock);
  lock.Await(absl::Condition(&turn));
  return take();
}

void RowRanges::Cut(idx_t end, std::shared_ptr<RowBytes> rest, idx_t read_to,
                    CSVState origin, idx_t line_end) {
  PassCut(end, std::move(rest), std::vector<RowView>(), read_to, origin,
          line_end);
}

void RowRanges::Cut(idx_t end, std::vector<RowView> rest, idx_t read_to,
                    CSVState origin, idx_t line_end) {
  PassCut(end, nullptr, std::move(rest), read_to, origin, line_end);
}

void RowRanges::PassCut(idx_t end, std::shared_ptr<RowBytes> rest,
                        std::vector<RowView> views, idx_t read_to,
                        CSVState origin, idx_t line_end) {
  std::vector<InterruptState> wake;
  absl::Cleanup notify = [&wake] {
    for (auto& state : wake) {
      state.Callback();
    }
  };
  const absl::MutexLock guard(&lock);
  intake_begin = end;
  intake_carry = std::move(rest);
  intake_views = std::move(views);
  intake_carry_to = std::max(end, read_to);
  intake_origin = origin;
  if (line_end != DConstants::INVALID_INDEX) {
    intake_line_end = line_end;
  }
  intake_resumed = false;
  idle_from = end;
  serving++;
  WakeParked(wake);
}

void RowRanges::CarryOn(std::shared_ptr<RowBytes> rest, idx_t read_to,
                        const RowSearch& search, bool idle) {
  PassCarry(std::move(rest), std::vector<RowView>(), read_to, search, idle);
}

void RowRanges::CarryOn(std::vector<RowView> rest, idx_t read_to,
                        const RowSearch& search, bool idle) {
  PassCarry(nullptr, std::move(rest), read_to, search, idle);
}

void RowRanges::PassCarry(std::shared_ptr<RowBytes> rest,
                          std::vector<RowView> views, idx_t read_to,
                          const RowSearch& search, bool idle) {
  std::vector<InterruptState> wake;
  absl::Cleanup notify = [&wake] {
    for (auto& state : wake) {
      state.Callback();
    }
  };
  const absl::MutexLock guard(&lock);
  intake_carry = std::move(rest);
  intake_views = std::move(views);
  intake_carry_to = read_to;
  intake_resumed = true;
  intake_search = search;
  if (idle) {
    idle_from = read_to;
  }
  serving++;
  WakeParked(wake);
}

void RowRanges::FailIntake() {
  std::vector<InterruptState> wake;
  {
    const absl::MutexLock guard(&lock);
    failed = true;
    WakeAllParked(wake);
  }
  source.Nudge();
  for (auto& state : wake) {
    state.Callback();
  }
}

bool RowRanges::Failed() const {
  const absl::MutexLock guard(&lock);
  return failed;
}

bool RowRanges::Complete() const {
  if (intake) {
    return serving == next_range &&
           intake_begin >= size.load(std::memory_order_relaxed) &&
           finished_ranges == next_range;
  }
  return finished_ranges ==
         std::max(range_count.load(std::memory_order_relaxed), next_range);
}

bool RowRanges::Finish(idx_t range) {
  bool complete;
  bool drained;
  {
    const absl::MutexLock guard(&lock);
    D_ASSERT(range < next_range);
    finished_ranges++;
    complete = Complete();
    drained = intake && !complete && serving == finished_ranges;
  }
  if (drained) {
    source.Nudge();
  }
  if (whole_data) {
    source.Done(RangeBegin(range), RangeEnd(range));
  }
  return complete;
}

bool RowRanges::AllFinished() const {
  const absl::MutexLock guard(&lock);
  return Complete();
}

void RowRanges::Computing(idx_t range, bool value) {
  chain.Computing(range, value);
}

void RowRanges::Publish(idx_t range, CSVState origin,
                        const CsvRangeEntry& entry) {
  chain.Publish(range, static_cast<uint8_t>(origin), entry,
                range_count.load(std::memory_order_relaxed));
}

CsvRangeEntry RowRanges::Entry(idx_t range, CSVState origin) const {
  return chain.Entry(range, static_cast<uint8_t>(origin));
}

bool RowRanges::KnownStart(idx_t range, CsvRangeStart& start) const {
  return chain.Known(range, start);
}

CsvRangeStart RowRanges::StartState(idx_t range) {
  return chain.StartState(range, range_count.load(std::memory_order_relaxed),
                          [&](idx_t missing, const CsvRangeStart& start) {
                            return Transfer(
                              missing, static_cast<CSVState>(start.Origin()));
                          });
}

RowWindow::RowWindow(RowRanges& ranges_p) : ranges(ranges_p) {}

void RowWindow::Start(idx_t from, bool release_p) {
  release = release_p;
  if (bytes && bytes.use_count() > 1) {
    std::swap(bytes, spare);
  }
  if (!bytes || bytes.use_count() > 1) {
    bytes = std::make_shared<RowBytes>();
  }
  if (ranges.WholeFile()) {
    ranges.ViewWholeFile(*bytes, from);
    read_to = bytes->offset;
    return;
  }
  if (bytes->buffer) {
    bytes = std::make_shared<RowBytes>();
  }
  bytes->offset = from;
  bytes->size = 0;
  bytes->data = OwnedData(*bytes);
  read_to = from;
  if (!ranges.stream) {
    const idx_t end = ranges.Size();
    const idx_t span = ranges.range_bytes + PIECE;
    Cursor().Expect(from, from < end && end - from > span ? from + span : end);
  }
}

void RowWindow::Prepare(idx_t keep_from, idx_t need) {
  auto& window = *bytes;
  const idx_t kept = read_to - keep_from;
  const bool owned = window.owned.IsSet();
  const bool fits =
    owned && Lead(window) + (read_to - window.offset) + need <= window.capacity;
  const auto to_front = [&] {
    memmove(OwnedData(window), window.data + (keep_from - window.offset), kept);
    window.data = OwnedData(window);
    window.offset = keep_from;
    window.size = kept;
  };
  if (bytes.use_count() == 1 && owned && window.capacity >= kept + need) {
    if (!fits || (keep_from > window.offset && kept <= PIECE)) {
      to_front();
    }
    return;
  }
  if (fits) {
    return;
  }
  if (bytes.use_count() == 1 && owned) {
    if (keep_from > window.offset) {
      to_front();
    }
    const idx_t lead = Lead(window);
    const idx_t capacity = std::max(WINDOW_BYTES, lead + kept * 2 + need);
    GrowAllocatedData(ranges.allocator, window.owned, lead + kept, capacity,
                      RowWindow::PADDING);
    window.capacity = capacity;
    window.data = OwnedData(window) + lead;
    return;
  }
  std::shared_ptr<RowBytes> next;
  if (spare && spare.use_count() == 1) {
    next = std::move(spare);
  } else {
    next = std::make_shared<RowBytes>();
  }
  Reserve(ranges.allocator, *next, kept + need,
          std::max(WINDOW_BYTES, kept * 2 + need));
  if (kept) {
    memcpy(OwnedData(*next), window.data + (keep_from - window.offset), kept);
  }
  next->buffer.reset();
  next->data = OwnedData(*next);
  next->offset = keep_from;
  next->size = kept;
  if (bytes.use_count() > 1) {
    spare = std::move(bytes);
  }
  bytes = std::move(next);
}

void RowWindow::StartAhead(idx_t from) {
  release = false;
  if (!bytes || bytes.use_count() > 1) {
    std::swap(bytes, spare);
    if (!bytes || bytes.use_count() > 1) {
      bytes = std::make_shared<RowBytes>();
    }
  }
  auto& window = *bytes;
  const idx_t headroom =
    std::min<idx_t>(PIECE, from - std::min(from, ranges.start));
  const idx_t need = headroom + ranges.range_bytes;
  Reserve(ranges.allocator, window, need, std::max(WINDOW_BYTES, need));
  window.data = OwnedData(window) + headroom;
  window.offset = from;
  window.size = 0;
  read_to = from;
  memset(WriteAt(window, from), 0, PADDING);
}

std::shared_ptr<RowBytes> RowWindow::Tail(idx_t from) const {
  if (from >= read_to) {
    return nullptr;
  }
  const idx_t count = read_to - from;
  auto tail = std::make_shared<RowBytes>();
  tail->owned = ranges.allocator.Allocate(count + PADDING);
  tail->capacity = count;
  tail->data = OwnedData(*tail);
  tail->offset = from;
  tail->size = count;
  memcpy(OwnedData(*tail), bytes->data + (from - bytes->offset), count);
  memset(OwnedData(*tail) + count, 0, PADDING);
  return tail;
}

void RowWindow::Prepend(std::shared_ptr<RowBytes> carry, idx_t begin,
                        idx_t from) {
  D_ASSERT(begin <= from && from <= read_to);
  const idx_t count = from - begin;
  if (count == 0) {
    return;
  }
  D_ASSERT(carry && carry.use_count() == 1 && carry->owned.IsSet() &&
           carry->offset <= begin && from <= carry->offset + carry->size);
  auto& window = *bytes;
  D_ASSERT(window.offset == from);
  if (Lead(window) >= count) {
    char* head = OwnedData(window) + Lead(window) - count;
    memcpy(head, carry->data + (begin - carry->offset), count);
    window.data = head;
    window.offset = begin;
    window.size += count;
    return;
  }
  auto& held = *carry;
  if (held.capacity < Lead(held) + (read_to - held.offset)) {
    const idx_t capacity = std::max(held.capacity * 2, read_to - begin);
    auto grown = ranges.allocator.Allocate(capacity + PADDING);
    memcpy(grown.get(), held.data + (begin - held.offset), count);
    held.owned = std::move(grown);
    held.capacity = capacity;
    held.data = OwnedData(held);
    held.offset = begin;
  }
  memcpy(WriteAt(held, from), window.data, read_to - from);
  held.size = read_to - held.offset;
  memset(WriteAt(held, read_to), 0, PADDING);
  spare = std::move(bytes);
  bytes = std::move(carry);
}

void RowWindow::Read(idx_t keep_from, idx_t piece) {
  if (parted) {
    D_ASSERT(keep_from <= read_to);
    if (pulls) {
      idx_t passed = 0;
      while (passed + 1 < parts.size() &&
             parts[passed].offset + parts[passed].size <= keep_from) {
        passed++;
      }
      parts.erase(parts.begin(), parts.begin() + NumericCast<int64_t>(passed));
    }
    if (read_to >= parts_end && (!pulls || !Pull(piece))) {
      return;
    }
    const idx_t index = PartIndex(read_to);
    if (keep_from >= parts[index].offset) {
      stitch_bytes = 0;
      Present(index, keep_from);
    } else {
      Stitch(keep_from, index);
    }
    return;
  }
  if (ranges.WholeFile()) {
    const idx_t end = ranges.Size();
    const idx_t before = read_to;
    read_to = end - read_to > piece ? read_to + piece : end;
    bytes->size = read_to - bytes->offset;
    Cursor().ReadInPlace(before, read_to);
    return;
  }
  const idx_t end = ranges.Size();
  const idx_t want = end > read_to ? std::min<idx_t>(piece, end - read_to) : 0;
  Prepare(keep_from, want);
  auto& window = *bytes;
  const idx_t got =
    want ? ReadSource(WriteAt(window, read_to), want, read_to) : 0;
  window.size += got;
  read_to += got;
  memset(WriteAt(window, read_to), 0, PADDING);
  if (!ranges.stream) {
    return;
  }
  if (got < want) {
    ranges.SourceEnded(read_to);
  }
  if (release) {
    ranges.source.Release(read_to);
  }
}

RowSourceCursor& RowWindow::Cursor() {
  if (!cursor) {
    cursor = ranges.source.Cursor();
  }
  return *cursor;
}

idx_t RowWindow::ReadSource(char* data, idx_t count, idx_t offset) {
  return Cursor().Read(data, count, offset);
}

bool RowWindow::Waits() const {
  if (parted && read_to < parts_end) {
    return false;
  }
  return ranges.stream && ranges.source.Live() &&
         !ranges.source.Available(read_to);
}

void RowWindow::AppendParts(std::span<RowView> views) {
  for (auto& view : views) {
    if (view.size == 0) {
      continue;
    }
    if (!parts.empty()) {
      auto& prior = parts.back();
      if (prior.owner == view.owner && prior.data + prior.size == view.data) {
        prior.size += view.size;
        continue;
      }
    }
    parts.push_back(std::move(view));
  }
  if (!parts.empty()) {
    parts_end = parts.back().offset + parts.back().size;
  }
}

void RowWindow::StartParts(std::vector<RowView> views, idx_t begin) {
  parts.clear();
  parts_end = begin;
  AppendParts(views);
  D_ASSERT(parts.empty() || parts.front().offset == begin);
  parted = true;
  pulls = false;
  release = false;
  stitch_bytes = 0;
  parts_begin = begin;
  Rewind(begin);
}

void RowWindow::StartViews(idx_t begin) {
  StartParts({}, begin);
  pulls = true;
}

bool RowWindow::Pull(idx_t want) {
  std::vector<RowView> views;
  if (ranges.source.View(parts_end, want, views) == 0) {
    return false;
  }
  D_ASSERT(!views.empty() && views.front().offset == parts_end);
  AppendParts(views);
  return true;
}

void RowWindow::Share(const RowWindow& other) {
  D_ASSERT(other.parted);
  bytes = other.bytes;
  spare.reset();
  read_to = other.read_to;
  release = other.release;
  parts = other.parts;
  parts_begin = other.parts_begin;
  parts_end = other.parts_end;
  stitch_bytes = other.stitch_bytes;
  parted = other.parted;
  pulls = other.pulls;
}

void RowWindow::Rewind(idx_t from) {
  stitch_bytes = 0;
  if (from < parts_end) {
    Present(PartIndex(from), from);
    return;
  }
  if (!bytes || bytes.use_count() > 1 || bytes->owned.IsSet()) {
    bytes = std::make_shared<RowBytes>();
  }
  bytes->buffer.reset();
  bytes->data = nullptr;
  bytes->offset = from;
  bytes->size = 0;
  read_to = from;
}

idx_t RowWindow::PartIndex(idx_t position) const {
  D_ASSERT(!parts.empty() && position >= parts.front().offset &&
           position < parts_end);
  const auto after = absl::c_upper_bound(
    parts, position,
    [](idx_t at, const RowView& part) { return at < part.offset; });
  return NumericCast<idx_t>(after - parts.begin()) - 1;
}

void RowWindow::Present(idx_t index, idx_t from) {
  const auto& part = parts[index];
  D_ASSERT(part.offset <= from && from <= part.offset + part.size);
  if (!bytes || bytes.use_count() > 1 || bytes->owned.IsSet()) {
    if (bytes && bytes.use_count() == 1) {
      spare = std::move(bytes);
    }
    bytes = std::make_shared<RowBytes>();
  }
  bytes->buffer = part.owner;
  bytes->capacity = 0;
  bytes->data = part.data + (from - part.offset);
  bytes->offset = from;
  bytes->size = part.offset + part.size - from;
  read_to = part.offset + part.size;
}

void RowWindow::Stitch(idx_t keep_from, idx_t index) {
  const auto& part = parts[index];
  stitch_bytes =
    stitch_bytes ? std::min(stitch_bytes * 2, PIECE) : STITCH_BYTES;
  const idx_t head = std::min(part.offset + part.size - read_to, stitch_bytes);
  const char* source = part.data + (read_to - part.offset);
  auto& window = *bytes;
  const idx_t kept = read_to - keep_from;
  if (bytes.use_count() == 1 && window.owned.IsSet() &&
      keep_from - window.offset <= kept &&
      Lead(window) + (read_to - window.offset) + head <= window.capacity) {
    memcpy(WriteAt(window, read_to), source, head);
  } else {
    std::shared_ptr<RowBytes> next;
    if (spare && spare.use_count() == 1 && spare->owned.IsSet()) {
      next = std::move(spare);
    } else {
      next = std::make_shared<RowBytes>();
    }
    Reserve(ranges.allocator, *next, kept + head,
            std::max<idx_t>(2 * (kept + head), PIECE));
    char* data = OwnedData(*next);
    memcpy(data, window.data + (keep_from - window.offset), kept);
    memcpy(data + kept, source, head);
    next->buffer.reset();
    next->data = data;
    next->offset = keep_from;
    if (bytes.use_count() == 1 && window.owned.IsSet()) {
      spare = std::move(bytes);
    }
    bytes = std::move(next);
  }
  read_to += head;
  bytes->size = read_to - bytes->offset;
  memset(WriteAt(*bytes, read_to), 0, PADDING);
}

bool RowWindow::Stitches(idx_t keep_from) const {
  return parted && read_to < parts_end &&
         keep_from < parts[PartIndex(read_to)].offset;
}

char RowWindow::At(idx_t position) const {
  const auto& part = parts[PartIndex(position)];
  return part.data[position - part.offset];
}

void RowWindow::Copy(idx_t position, idx_t count, char* out) const {
  for (idx_t index = PartIndex(position); count > 0; index++) {
    const auto& part = parts[index];
    const idx_t take = std::min(count, part.offset + part.size - position);
    memcpy(out, part.data + (position - part.offset), take);
    out += take;
    position += take;
    count -= take;
  }
}

idx_t RowWindow::FindLast(char byte, idx_t from) const {
  for (idx_t index = parts.size(); index > 0 && parts_end > from; index--) {
    const auto& part = parts[index - 1];
    const idx_t begin = std::max(part.offset, from);
    if (begin >= part.offset + part.size) {
      break;
    }
    const std::string_view span(part.data + (begin - part.offset),
                                part.offset + part.size - begin);
    const auto found = duckdb::FindLast(span, byte);
    if (found != std::string_view::npos) {
      return begin + found;
    }
  }
  return DConstants::INVALID_INDEX;
}

bool RowWindow::Contains(char byte, idx_t from, idx_t to) const {
  to = std::min(to, parts_end);
  if (byte == '\0' || from >= to) {
    return false;
  }
  for (idx_t index = PartIndex(from);
       index < parts.size() && parts[index].offset < to; index++) {
    const auto& part = parts[index];
    const idx_t begin = std::max(part.offset, from);
    if (memchr(part.data + (begin - part.offset), byte,
               std::min(part.offset + part.size, to) - begin)) {
      return true;
    }
  }
  return false;
}

bool RowWindow::Odd(char byte, idx_t from, idx_t to) const {
  to = std::min(to, parts_end);
  bool odd = false;
  if (from >= to) {
    return odd;
  }
  for (idx_t index = PartIndex(from);
       index < parts.size() && parts[index].offset < to; index++) {
    const auto& part = parts[index];
    const idx_t begin = std::max(part.offset, from);
    odd = odd != OddCount(std::string_view(
                            part.data + (begin - part.offset),
                            std::min(part.offset + part.size, to) - begin),
                          byte);
  }
  return odd;
}

std::vector<RowView> RowWindow::TailViews(idx_t from) const {
  std::vector<RowView> tail;
  if (parts.empty() || from >= parts_end) {
    return tail;
  }
  from = std::max(from, parts.front().offset);
  for (idx_t index = PartIndex(from); index < parts.size(); index++) {
    auto view = parts[index];
    if (view.offset < from) {
      view.data += from - view.offset;
      view.size -= from - view.offset;
      view.offset = from;
    }
    tail.push_back(std::move(view));
  }
  return tail;
}

std::vector<RowView> RowWindow::Carry(idx_t from) const {
  auto tail = TailViews(from);
  bool shared = false;
  for (idx_t i = 1; i < tail.size(); i++) {
    shared = shared || tail[i].owner != tail[0].owner;
  }
  if (!shared) {
    return tail;
  }
  const auto& head = tail.front();
  const idx_t total = parts_end - head.offset;
  std::shared_ptr<RowBuffer> owner = head.owner;
  const char* data = head.data;
  idx_t copied = 1;
  char* out = owner->Append(head.data + head.size, total - head.size);
  if (!out) {
    auto carry = std::make_shared<RowCarry>(ranges.allocator,
                                            std::max<idx_t>(2 * total, PIECE));
    out = carry->Take(total);
    data = out;
    owner = std::move(carry);
    copied = 0;
  }
  for (idx_t i = copied; i < tail.size(); i++) {
    memcpy(out, tail[i].data, tail[i].size);
    out += tail[i].size;
  }
  std::vector<RowView> carry;
  carry.push_back(RowView{std::move(owner), data, head.offset, total});
  return carry;
}

void RowWindow::DropParts() {
  if (!parted) {
    return;
  }
  parts.clear();
  parted = false;
  pulls = false;
  parts_end = 0;
  if (bytes && bytes->buffer) {
    bytes.reset();
  }
}

RowLookup::RowLookup(RowRanges& ranges_p)
  : bytes(std::make_shared<RowBytes>()), ranges(ranges_p) {
  if (!ranges.WholeFile()) {
    ranges.source.IgnoreChecksums();
  }
}

void RowLookup::Read(idx_t from, idx_t want) {
  if (ranges.WholeFile()) {
    const idx_t size = ranges.Size();
    const idx_t end = from < size ? from + std::min(want, size - from) : from;
    if (end > from) {
      ranges.source.Want(from, end);
      ranges.source.ReadInPlace(from, end);
    }
    if (!bytes->buffer) {
      ranges.ViewWholeFile(*bytes, 0);
      bytes->size = size;
    }
    window_end = end;
    window_eof = end - from < want;
    return;
  }
  const idx_t request = std::max(want, ROW_STREAM_READ_BYTES);
  if (bytes->size + request > bytes->capacity) {
    const bool carry = from == window_end && window_end > window_begin;
    const idx_t keep = std::min(row_begin, window_end);
    const idx_t row = window_offset + (keep - window_begin);
    const idx_t kept = carry ? bytes->offset + bytes->size - row : 0;
    auto next = std::make_shared<RowBytes>();
    next->capacity = std::max(kept + request, SEGMENT_BYTES);
    next->owned =
      ranges.allocator.Allocate(next->capacity + RowWindow::PADDING);
    next->data = OwnedData(*next);
    next->offset = carry ? row : bytes->offset + bytes->size;
    if (kept) {
      memcpy(OwnedData(*next), bytes->data + (row - bytes->offset), kept);
    }
    if (carry) {
      window_offset = row;
      window_begin = keep;
    }
    next->size = kept;
    bytes = std::move(next);
  }
  auto& arena = *bytes;
  const idx_t got = ranges.Read(OwnedData(arena) + arena.size, request, from);
  arena.size += got;
  memset(OwnedData(arena) + arena.size, 0, RowWindow::PADDING);
  window_end = from + got;
  window_eof = got < request;
}

optional_idx RowLookup::Find(idx_t from, idx_t offset, idx_t want) {
  row_begin = from;
  if (from < window_begin || offset >= window_end) {
    if (window_end > window_begin && !window_eof && from >= window_end &&
        from - window_end < want) {
      Read(window_end, offset + want - window_end);
    } else {
      window_offset = ranges.WholeFile() ? from : bytes->offset + bytes->size;
      window_begin = from;
      Read(from, offset + want - from);
    }
    if (offset >= window_end) {
      return optional_idx();
    }
  }
  return window_offset + (offset - window_begin);
}

void RowLookup::Extend(idx_t want) { Read(window_end, want); }

RowRangeReader::RowRangeReader(RowRanges& ranges_p)
  : ranges(ranges_p),
    lexer(*ranges_p.lexer),
    dialect(ranges_p.lexer->Dialect()),
    columns(ranges_p.lexer->Columns()),
    window(ranges_p) {}

void RowRangeReader::Start(idx_t range_p, bool extract_p, bool release_p,
                           bool validate_count_utf8_p) {
  range = range_p;
  intake = false;
  extract_rows = extract_p;
  release = release_p;
  validate_count_utf8 = validate_count_utf8_p;
  force_extract = false;
  recover_pending = false;
  StartPass(false);
}

RowIntake::RowIntake(RowWindow& window_p) : window(window_p) {}

RowIntake::~RowIntake() {
  if (open) {
    window.ranges.FailIntake();
  }
}

bool RowIntake::Read(
  idx_t range_p, idx_t want,
  const std::function<void(const std::vector<RowView>&)>& read) {
  range = range_p;
  auto& ranges = window.ranges;
  if (ranges.source.Viewable()) {
    window.DropParts();
    if (!ReadViews(range, want, read_views)) {
      return false;
    }
    if (read) {
      read(read_views);
    }
    return true;
  }
  if (!ranges.ClaimRead(range, from)) {
    return false;
  }
  open = true;
  window.StartAhead(from);
  while (window.read_to - from < want && window.read_to < ranges.Size() &&
         !ranges.Failed()) {
    if (window.Waits() && ranges.Idle(range, window.read_to)) {
      idle = true;
      break;
    }
    window.Read(window.bytes->offset, want - (window.read_to - from));
  }
  ranges.PassRead(window.read_to);
  return true;
}

RowTurn RowIntake::ClaimTurn(optional_ptr<TableFunctionInput> input) {
  auto& ranges = window.ranges;
  if (input && ranges.ParkCut(range, *input)) {
    SDB_PARK_ONCE_ON_FAILURE("intake_cut_parked");
    return RowTurn::PARKED;
  }
  if (!ranges.ClaimCut(range, claim)) {
    open = false;
    return RowTurn::ENDED;
  }
  SDB_PARK_ONCE_ON_FAILURE("hold_intake_cut");
  return RowTurn::TAKEN;
}

RowTurn RowIntake::Claim(optional_ptr<TableFunctionInput> input) {
  const auto turn = ClaimTurn(input);
  if (turn != RowTurn::TAKEN) {
    return turn;
  }
  if (window.ranges.source.Viewable()) {
    auto parts = std::move(claim.views);
    claim.views.clear();
    const idx_t begin = parts.empty() ? claim.begin : parts.front().offset;
    parts.insert(parts.end(), std::make_move_iterator(read_views.begin()),
                 std::make_move_iterator(read_views.end()));
    read_views.clear();
    window.StartParts(std::move(parts), begin);
    return RowTurn::TAKEN;
  }
  const idx_t begin = claim.carry ? claim.carry->offset : claim.begin;
  window.Prepend(std::move(claim.carry), begin, from);
  return RowTurn::TAKEN;
}

bool RowIntake::ReadViews(idx_t range_p, idx_t want,
                          std::vector<RowView>& views) {
  range = range_p;
  auto& ranges = window.ranges;
  if (!ranges.ClaimRead(range, from)) {
    return false;
  }
  open = true;
  views.clear();
  read_to = from;
  idx_t owners = 0;
  while (read_to - from < want && read_to < ranges.Size() &&
         owners < INTAKE_OWNERS && !ranges.Failed()) {
    if (ranges.source.Live() && !ranges.source.Available(read_to) &&
        ranges.Idle(range, read_to)) {
      idle = true;
      break;
    }
    const idx_t first = views.size();
    const idx_t got =
      ranges.source.View(read_to, want - (read_to - from), views);
    for (idx_t i = first; i < views.size(); i++) {
      if (i == 0 || views[i].owner != views[i - 1].owner) {
        if (owners == INTAKE_OWNERS) {
          views.erase(views.begin() + NumericCast<int64_t>(i), views.end());
          break;
        }
        owners++;
      }
      read_to += views[i].size;
    }
    if (got == 0) {
      ranges.SourceEnded(read_to);
    }
  }
  ranges.PassRead(read_to);
  return true;
}

void RowIntake::Cut(idx_t end, CSVState origin, idx_t line_end) {
  const idx_t text = line_end == DConstants::INVALID_INDEX ? end : line_end;
  if (window.Parted()) {
    window.ranges.Cut(end, window.Carry(text), window.PartsEnd(), origin,
                      line_end);
  } else {
    window.ranges.Cut(end, window.Tail(text), window.read_to, origin, line_end);
  }
  open = false;
}

void RowIntake::CutViews(idx_t end, std::shared_ptr<RowBytes> rest) {
  window.ranges.Cut(end, std::move(rest), read_to, CSVState::RECORD_SEPARATOR,
                    DConstants::INVALID_INDEX);
  open = false;
}

void RowIntake::CarryViews(std::shared_ptr<RowBytes> rest) {
  window.ranges.CarryOn(std::move(rest), read_to, RowSearch(), idle);
  open = false;
}

void RowIntake::CarryOn(const RowSearch& search) {
  if (window.Parted()) {
    window.ranges.CarryOn(window.Carry(window.PartsBegin()), window.PartsEnd(),
                          search, idle);
    window.DropParts();
  } else {
    const idx_t read_to = window.read_to;
    window.ranges.CarryOn(std::move(window.bytes), read_to, search, idle);
  }
  window.read_to = claim.begin;
  open = false;
}

bool RowRangeReader::ReadIntake(idx_t range_p, bool extract_p, bool release_p,
                                bool validate_count_utf8_p) {
  range = range_p;
  intake = true;
  extract_rows = extract_p;
  release = release_p;
  validate_count_utf8 = validate_count_utf8_p;
  force_extract = false;
  recover_pending = false;
  cut_ready = false;
  taken.emplace(window);
  const auto prepare = [this](const std::vector<RowView>& views) {
    PrepareCut(views, taken->from, taken->read_to, taken->idle);
  };
  if (!taken->Read(range, ranges.range_bytes, prepare)) {
    taken.reset();
    return false;
  }
  return true;
}

RowTurn RowRangeReader::ClaimIntake(optional_ptr<TableFunctionInput> input) {
  const auto turn = taken->Claim(input);
  if (turn != RowTurn::TAKEN) {
    if (turn == RowTurn::ENDED) {
      taken.reset();
    }
    return turn;
  }
  absl::Cleanup done = [this] { taken.reset(); };
  const auto& claim = taken->claim;
  lex_start = claim.begin;
  origin = claim.origin;
  line_end = claim.line_end;
  RowSearch search;
  if (claim.resumed) {
    search = claim.search;
  } else {
    StartSearch(search);
  }
  CSVState cut_origin = CSVState::RECORD_SEPARATOR;
  idx_t cut_line_end = DConstants::INVALID_INDEX;
  if (window.Parted()) {
    lex_stop =
      CutParts(search, taken->idle, taken->from, cut_origin, cut_line_end);
  } else {
    lex_stop = CutIntake(search, taken->idle);
    if (lex_stop != DConstants::INVALID_INDEX) {
      cut_origin = ranges.Origin(*window.bytes, lex_stop);
      cut_line_end =
        LineEndBefore(*window.bytes, lex_stop, lex_start, line_end);
    }
  }
  if (lex_stop == DConstants::INVALID_INDEX) {
    taken->CarryOn(search);
    FinishEmpty();
    return RowTurn::TAKEN;
  }
  D_ASSERT(lex_stop > lex_start);
  taken->Cut(lex_stop, cut_origin, cut_line_end);
  StartPass(true);
  return RowTurn::TAKEN;
}

idx_t RowRangeReader::CutParts(RowSearch& search, bool idle, idx_t from,
                               CSVState& cut_origin, idx_t& cut_line_end) {
  const idx_t parts_end = window.PartsEnd();
  if (cut_ready && search.scanned_to <= from && parts_end < ranges.Size()) {
    idx_t cut = DConstants::INVALID_INDEX;
    if (QuoteParity(dialect)) {
      const bool quoted =
        search.quoted != window.Odd(dialect.quote, search.scanned_to, from);
      cut = cuts[quoted != cut_odd];
    } else if (dialect.backslash) {
      cut = cuts[0];
    } else if (search.plain && !cut_quote &&
               !window.Contains(dialect.quote, search.scanned_to, from) &&
               !(dialect.unquoted_escape &&
                 window.Contains(dialect.escape, search.scanned_to, from))) {
      cut = cuts[0];
    }
    if (cut != DConstants::INVALID_INDEX) {
      window.Rewind(cut - 1);
      cut_origin = ranges.Origin(*window.bytes, cut);
      cut_line_end = LineEndBefore(*window.bytes, cut, lex_start, line_end);
      return cut;
    }
  }
  if (!QuoteParity(dialect) && search.scanned_to < parts_end) {
    if (search.plain) {
      search.plain =
        !window.Contains(dialect.quote, search.scanned_to, parts_end) &&
        !(dialect.unquoted_escape &&
          window.Contains(dialect.escape, search.scanned_to, parts_end));
    }
    search.scanned_to = parts_end;
  }
  window.Rewind(std::max(SearchKeep(search), lex_start));
  idx_t cut = DConstants::INVALID_INDEX;
  while (true) {
    const bool last = window.read_to >= parts_end;
    const idx_t found = CutIntake(search, last && idle);
    const bool probing = !QuoteParity(dialect) && !search.plain &&
                         !search.scan_quotes && !dialect.backslash;
    if (probing && search.probe.pos < window.bytes->offset) {
      window.Rewind(search.probe.pos);
      cut = DConstants::INVALID_INDEX;
      continue;
    }
    if (found != DConstants::INVALID_INDEX && found != cut) {
      cut = found;
      cut_origin = ranges.Origin(*window.bytes, cut);
      cut_line_end = LineEndBefore(*window.bytes, cut, lex_start, line_end);
    }
    if (last) {
      return cut;
    }
    window.Read(std::min(std::max(SearchKeep(search), window.bytes->offset),
                         window.read_to));
  }
}

void RowRangeReader::PrepareCut(const std::vector<RowView>& views, idx_t from,
                                idx_t end, bool idle) {
  const bool parity = QuoteParity(dialect);
  cuts[0] = DConstants::INVALID_INDEX;
  cuts[1] = DConstants::INVALID_INDEX;
  if (end <= from || (!parity && !dialect.backslash && !PlainSearch())) {
    return;
  }
  window.StartParts(views, from);
  const idx_t limit = idle ? end : end - 1;
  const idx_t floor = end - std::min(end - from, CUT_SEARCH_BYTES);
  if (parity) {
    cut_odd = window.Odd(dialect.quote, from, end);
    cuts[0] = LastTerm(floor, limit, end, false);
    cuts[1] = LastTerm(floor, limit, end, true);
  } else {
    cut_quote =
      !dialect.backslash &&
      (window.Contains(dialect.quote, from, end) ||
       (dialect.unquoted_escape && window.Contains(dialect.escape, from, end)));
    cuts[0] = LastTerm(floor, limit, end, false);
  }
  cut_ready = cuts[0] != DConstants::INVALID_INDEX ||
              cuts[1] != DConstants::INVALID_INDEX;
}

idx_t RowRangeReader::LastTerm(idx_t floor, idx_t limit, idx_t end,
                               bool inside) {
  const auto& parts = window.Parts();
  for (idx_t index = parts.size(); index > 0; index--) {
    const auto& part = parts[index - 1];
    if (part.offset + part.size <= floor) {
      break;
    }
    window.Rewind(part.offset);
    const auto& bytes = *window.bytes;
    const idx_t begin = std::max(part.offset, floor);
    const idx_t stop = std::min(part.offset + part.size, limit);
    RowCursor last;
    if (QuoteParity(dialect)) {
      inside = QuoteParityTerm(bytes, begin, limit, inside, last);
    } else if (dialect.backslash) {
      if (!EscapeParityTerm(bytes, begin, std::max(begin, stop), floor, true,
                            last)) {
        return DConstants::INVALID_INDEX;
      }
    } else {
      PlainTerm(bytes, begin, std::max(begin, stop), last);
    }
    if (last.last_term != DConstants::INVALID_INDEX) {
      idx_t cut = last.last_term + 1;
      if (dialect.carry_on && last.last_term_cr && cut < end &&
          window.At(cut) == '\n') {
        cut++;
      }
      return cut;
    }
  }
  return DConstants::INVALID_INDEX;
}

bool RowRangeReader::PlainSearch() const {
  const bool strict_lines = dialect.duckdb && dialect.strict &&
                            dialect.new_line != NewLineIdentifier::NOT_SET;
  return !QuoteParity(dialect) && !dialect.backslash &&
         (!strict_lines || dialect.new_line == NewLineIdentifier::SINGLE_N);
}

idx_t RowRangeReader::SearchKeep(const RowSearch& search) const {
  idx_t keep = search.searched_to;
  if (!QuoteParity(dialect) && !search.plain && !dialect.backslash) {
    keep =
      std::min(keep, search.scan_quotes ? search.quotes.pos : search.probe.pos);
  }
  return keep - std::min<idx_t>(keep, 2);
}

char RowRangeReader::ByteAt(const RowBytes& bytes, idx_t position) const {
  return position >= bytes.offset ? bytes.data[position - bytes.offset]
                                  : window.At(position);
}

void RowRangeReader::StartSearch(RowSearch& search) const {
  search.searched_to = lex_start;
  search.scanned_to = lex_start;
  search.quoted = false;
  search.plain = PlainSearch();
  search.scan_quotes = lexer.ScansQuotes();
  search.quotes = RowQuoteScan();
  search.quotes.pos = lex_start;
  lexer.Start(search.probe, lex_start, true, false);
  search.probe.file_start = origin == CSVState::NOT_SET && ranges.file_start;
  search.probe.after_cr = origin == CSVState::CARRIAGE_RETURN;
}

idx_t RowRangeReader::CutIntake(RowSearch& search, bool idle) const {
  const idx_t read_to = window.read_to;
  if (read_to >= ranges.Size()) {
    return ranges.Size();
  }
  const auto& bytes = *window.bytes;
  const bool quote_parity = QuoteParity(dialect);
  if (read_to > search.scanned_to) {
    const std::string_view scan(bytes.data + (search.scanned_to - bytes.offset),
                                read_to - search.scanned_to);
    if (quote_parity) {
      search.quoted = search.quoted != OddCount(scan, dialect.quote);
    } else if (search.plain) {
      search.plain =
        !Contains(scan, dialect.quote) &&
        !(dialect.unquoted_escape && Contains(scan, dialect.escape));
    }
    search.scanned_to = read_to;
  }
  if (!quote_parity && !search.plain && search.scan_quotes) {
    search.scan_quotes = lexer.ScanQuotes(search.quotes, bytes.data,
                                          bytes.offset, read_to, search.quoted);
  }
  RowCursor last;
  idx_t limit = read_to;
  if (quote_parity || (!search.plain && search.scan_quotes)) {
    limit = idle ? read_to : read_to - 1;
    QuoteParityTerm(bytes, search.searched_to, limit, search.quoted, last);
  } else if (dialect.backslash) {
    limit = idle ? read_to : read_to - 1;
    EscapeParityTerm(bytes, search.searched_to, limit, lex_start, false, last);
  } else if (search.plain) {
    limit = idle ? read_to : read_to - 1;
    PlainTerm(bytes, search.searched_to, limit, last);
  } else {
    auto& probe = search.probe;
    if (probe.pos < bytes.offset) {
      return DConstants::INVALID_INDEX;
    }
    if (read_to - probe.pos > CSV_BLOCK_BYTES + lexer.Lookahead()) {
      [[maybe_unused]] const bool fed = lexer.Feed(
        probe, bytes.data, bytes.offset, read_to - 1, false, nullptr);
      D_ASSERT(fed);
    }
    last = probe;
    if (idle) {
      D_ASSERT(last.pos < read_to);
      [[maybe_unused]] const bool fed =
        lexer.Feed(last, bytes.data, bytes.offset, read_to, true, nullptr);
      D_ASSERT(fed);
    }
  }
  const idx_t cut = IntakeCut(last);
  search.searched_to = std::max(search.searched_to, limit);
  if (cut != DConstants::INVALID_INDEX) {
    return cut;
  }
  if (read_to - lex_start >= ROW_LIMIT) {
    ThrowRowTooLong(lex_start, ranges.path);
  }
  return DConstants::INVALID_INDEX;
}

bool RowRangeReader::QuoteParityTerm(const RowBytes& bytes, idx_t from,
                                     idx_t limit, bool quoted,
                                     RowCursor& last) const {
  bool inside = quoted;
  for (idx_t high = window.read_to; high > from;) {
    const idx_t low = high - std::min<idx_t>(high - from, CSV_BLOCK_BYTES);
    const idx_t available = high - low;
    const auto block = LoadBlock(bytes.data + (low - bytes.offset), available);
    const uint64_t valid = BlockMask(available);
    const uint64_t quotes = block.Equal(dialect.quote) & valid;
    const uint64_t parity = CsvPrefixXor(quotes);
    const bool odd = (parity >> 63) & 1;
    const uint64_t outside = ~(CsvSpread(uint64_t(inside != odd)) ^ parity);
    const uint64_t before_limit = limit > low ? BlockMask(limit - low) : 0;
    const uint64_t terms =
      block.Equal(dialect.line_break) & valid & outside & before_limit;
    if (terms) {
      last.last_term = low + static_cast<idx_t>(63 - std::countl_zero(terms));
      last.last_term_cr = dialect.line_break == '\r';
      return false;
    }
    inside = inside != odd;
    high = low;
  }
  return inside;
}

idx_t RowRangeReader::LineEndBefore(const RowBytes& bytes, idx_t position,
                                    idx_t floor, idx_t end_before_floor) const {
  const auto line_break = [&](idx_t at) {
    const char byte = ByteAt(bytes, at);
    return byte == '\n' || byte == '\r';
  };
  idx_t end = position;
  if (dialect.merge_terms && !dialect.empty_lines) {
    while (end > floor && line_break(end - 1)) {
      end--;
    }
    return end > floor ? end : end_before_floor;
  }
  D_ASSERT(end > floor);
  if (!line_break(end - 1)) {
    return DConstants::INVALID_INDEX;
  }
  end--;
  if (end > floor && ByteAt(bytes, end) == '\n' &&
      ByteAt(bytes, end - 1) == '\r') {
    end--;
  }
  return end;
}

idx_t RowRangeReader::RowEndBefore(idx_t position) const {
  const auto& bytes = *window.bytes;
  const idx_t floor = std::max(bytes.offset, ranges.start);
  const idx_t end =
    LineEndBefore(bytes, position, floor, DConstants::INVALID_INDEX);
  if (end != DConstants::INVALID_INDEX) {
    return end;
  }
  char block[LINE_WALK_BYTES];
  for (idx_t to = floor; to > ranges.start;) {
    const idx_t count = std::min(LINE_WALK_BYTES, to - ranges.start);
    ranges.source.ReadFully(block, count, to - count);
    idx_t left = count;
    while (left > 0 && (block[left - 1] == '\n' || block[left - 1] == '\r')) {
      left--;
    }
    to -= count - left;
    if (left > 0) {
      return to;
    }
  }
  return ranges.start;
}

bool RowRangeReader::EscapeParityTerm(const RowBytes& bytes, idx_t from,
                                      idx_t limit, idx_t floor, bool open,
                                      RowCursor& last) const {
  const auto at = [&](idx_t position) { return ByteAt(bytes, position); };
  std::string_view piece(bytes.data + (from - bytes.offset),
                         limit - std::min(from, limit));
  while (true) {
    const auto found = FindLast(piece, dialect.line_break);
    if (found == std::string_view::npos) {
      return true;
    }
    const idx_t term = from + found;
    idx_t run = term;
    while (run > floor && at(run - 1) == dialect.escape) {
      run--;
    }
    if (open && run == floor) {
      return false;
    }
    if ((term - run) % 2 == 0) {
      last.last_term = term;
      last.last_term_cr = dialect.line_break == '\r';
      return true;
    }
    piece = piece.substr(0, found);
  }
}

void RowRangeReader::PlainTerm(const RowBytes& bytes, idx_t from, idx_t limit,
                               RowCursor& last) const {
  const std::string_view piece(bytes.data + (from - bytes.offset),
                               limit - std::min(from, limit));
  idx_t found;
  if (!dialect.carriage_terms) {
    found = FindLast(piece, dialect.line_break);
  } else if (dialect.strict &&
             dialect.new_line == NewLineIdentifier::SINGLE_N) {
    found = FindLast(piece, '\n');
  } else {
    found = FindLast(piece, '\r', '\n');
  }
  if (found == std::string_view::npos) {
    return;
  }
  last.last_term = from + found;
  last.last_term_cr = piece[found] == '\r';
}

idx_t RowRangeReader::IntakeCut(const RowCursor& probe) const {
  if (probe.last_term == DConstants::INVALID_INDEX) {
    return DConstants::INVALID_INDEX;
  }
  const auto& bytes = *window.bytes;
  idx_t cut = probe.last_term + 1;
  if (dialect.carry_on && probe.last_term_cr && cut < window.read_to &&
      ByteAt(bytes, cut) == '\n') {
    cut++;
  }
  return cut;
}

void RowRangeReader::Adopt(std::shared_ptr<RowBytes> bytes_p,
                           const RowCursor& cursor_p) {
  window.bytes = std::move(bytes_p);
  cursor = cursor_p;
  active = false;
  finished = true;
  held_rows = 0;
  emitted_rows = 0;
  last_emitted_end = DConstants::INVALID_INDEX;
  line_end = DConstants::INVALID_INDEX;
  lex_start = 0;
}

void RowRangeReader::StartPass(bool second_pass_p) {
  active = true;
  extract = force_extract || extract_rows;
  probe_only = false;
  finished = false;
  extending = false;
  open_end = false;
  second_pass = second_pass_p;
  held_rows = 0;
  counted_rows = DConstants::INVALID_INDEX;
  range_lines = DConstants::INVALID_INDEX;
  emitted_rows = 0;
  last_emitted_end = DConstants::INVALID_INDEX;
  fields.Clear();
  if (!second_pass) {
    lex_start = DConstants::INVALID_INDEX;
    lex_stop = range + 1 == ranges.RangeCount() ? ranges.Size()
                                                : DConstants::INVALID_INDEX;
    line_end = range == 0 ? ranges.start : DConstants::INVALID_INDEX;
  }
  if (!intake) {
    const idx_t begin = ranges.RangeBegin(range);
    const idx_t from =
      second_pass
        ? lex_start
        : (range == 0 ? ranges.start : begin - std::min<idx_t>(begin, 3));
    window.Start(from, release);
  } else if (window.Parted()) {
    const idx_t text = second_pass ? std::min(line_end, lex_start) : lex_start;
    window.Rewind(std::max(text, window.PartsBegin()));
    while (window.read_to <= lex_start && window.read_to < window.PartsEnd()) {
      window.Read(window.bytes->offset);
    }
  }
  if (second_pass) {
    lexer.Start(cursor, lex_start, true);
    cursor.file_start = origin == CSVState::NOT_SET && ranges.file_start;
    cursor.after_cr = origin == CSVState::CARRIAGE_RETURN;
    validated_to = lex_start;
  }
}

void RowRangeReader::Mark() {
  if (!lexing) {
    lexing = true;
    ranges.Computing(range, true);
  }
}

void RowRangeReader::Unmark() {
  if (lexing) {
    lexing = false;
    ranges.Computing(range, false);
  }
}

void RowRangeReader::PublishOwnTransfer() {
  if (range + 1 >= ranges.RangeCount()) {
    return;
  }
  ranges.Speculate(range, [&] {
    RowBytes span;
    const auto bounds = ranges.Bounds(range, span);
    if (dialect.quote) {
      const auto quoted =
        ranges.LexTransfer(span, bounds.begin, bounds.end, CSVState::QUOTED);
      ranges.Publish(range, CSVState::QUOTED, quoted);
      ranges.Publish(range, CSVState::QUOTED_NEW_LINE, quoted);
    }
    ranges.Publish(range, origin,
                   ranges.LexTransfer(span, bounds.begin, bounds.end, origin));
  });
}

bool RowRangeReader::FromChain() {
  PublishOwnTransfer();
  const auto start = ranges.StartState(range);
  const auto state = start.states[1];
  if (state == origin) {
    line_end = start.line_end;
    StartPass(true);
    return true;
  }
  auto entry = ranges.Entry(range, state);
  if (!entry.computed) {
    entry = ranges.Transfer(range, state);
    ranges.Publish(range, state, entry);
  }
  if (lex_stop == DConstants::INVALID_INDEX) {
    lex_stop = std::max(ranges.SyncAt(ranges.RangeEnd(range) - 1), lex_start);
  }
  if (entry.first_boundary == DConstants::INVALID_INDEX ||
      entry.first_boundary >= lex_stop) {
    return false;
  }
  auto boundary = entry.boundary;
  boundary.Inherit(start);
  lex_start = entry.first_boundary;
  origin = boundary.states[1];
  line_end = boundary.line_end;
  StartPass(true);
  return true;
}

void RowRangeReader::FinishEmpty() {
  lex_stop = lex_start;
  StartPass(true);
  active = false;
  finished = true;
  range_lines = 0;
  counted_rows = 0;
}

idx_t RowRangeReader::KeepFrom() const {
  if (lex_start == DConstants::INVALID_INDEX) {
    return window.bytes->offset;
  }
  idx_t keep = cursor.pos;
  if (extract && !probe_only) {
    if (fields.row_count > held_rows) {
      keep = std::min<idx_t>(keep, cursor.anchor + fields.rows[held_rows]);
    }
    const idx_t begin = RowBegin(held_rows);
    if (begin != DConstants::INVALID_INDEX) {
      keep = std::min(keep, begin);
    }
  }
  if (!extract && validate_count_utf8) {
    keep = std::min(keep, validated_to);
  }
  if (lex_stop == DConstants::INVALID_INDEX) {
    const idx_t end = ranges.RangeEnd(range);
    keep = std::min(keep, end - std::min<idx_t>(end, 3));
  }
  return std::max(keep, window.bytes->offset);
}

void RowRangeReader::ReadPiece(idx_t piece) {
  window.Read(KeepFrom(), piece);
  if (ranges.stream) {
    lex_stop = std::min(lex_stop, ranges.Size());
  }
}

bool RowRangeReader::Waits() const {
  return lexer.Lookahead() == 0 && window.Waits();
}

bool RowRangeReader::CheckCountUtf8(idx_t end) {
  if (!validate_count_utf8) {
    return true;
  }
  if (!cursor.non_ascii) {
    validated_to = cursor.pos;
    return true;
  }
  if (end <= validated_to) {
    return true;
  }
  const auto& bytes = window.bytes;
  if (!irs::utf8_utils::IsValid(bytes->data + (validated_to - bytes->offset),
                                end - validated_to)) {
    return false;
  }
  validated_to = end;
  return true;
}

bool RowRangeReader::Lex() {
  const auto& bytes = window.bytes;
  const idx_t& read_to = window.read_to;
  const idx_t size = ranges.Size();
  const bool eof = read_to >= size;
  if (lex_start == DConstants::INVALID_INDEX) {
    idx_t found = ranges.start;
    if (range > 0) {
      const idx_t from = ranges.RangeBegin(range, size) - 1;
      const idx_t end = ranges.RangeEnd(range, size);
      if (read_to >= end && ranges.Empty(range, *bytes)) {
        ranges.PublishEmpty(range, *bytes);
        lex_start = end;
        FinishEmpty();
        return true;
      }
      found = read_to > from ? RowSync(dialect, bytes->data, bytes->offset,
                                       from, read_to, eof)
                             : DConstants::INVALID_INDEX;
      if (found == DConstants::INVALID_INDEX) {
        D_ASSERT(!eof);
        const idx_t piece =
          std::max<idx_t>(RowWindow::PIECE, read_to - std::min(read_to, from));
        ReadPiece(read_to < end ? std::min(piece, end - read_to) : piece);
        return true;
      }
    }
    if (lex_stop != DConstants::INVALID_INDEX) {
      found = std::min(found, lex_stop);
    }
    lex_start = found;
    origin =
      found == ranges.start ? CSVState::NOT_SET : ranges.Origin(*bytes, found);
    if (found > ranges.start) {
      line_end = RowEndBefore(found);
    }
    CsvRangeStart known;
    const bool settled = range == 0 || (ranges.KnownStart(range, known) &&
                                        known.states[1] == origin);
    lexer.Start(cursor, lex_start, settled);
    cursor.file_start = origin == CSVState::NOT_SET && ranges.file_start;
    cursor.after_cr = origin == CSVState::CARRIAGE_RETURN;
    validated_to = lex_start;
    return true;
  }
  if (lex_stop == DConstants::INVALID_INDEX) {
    const idx_t end = ranges.RangeEnd(range, size);
    if (end >= size) {
      lex_stop = size;
    } else if (read_to >= end) {
      const idx_t found =
        RowSync(dialect, bytes->data, bytes->offset, end - 1, read_to, eof);
      if (found != DConstants::INVALID_INDEX) {
        lex_stop = std::max(found, lex_start);
      } else if (eof) {
        lex_stop = size;
      }
    }
  }
  const idx_t limit = lex_stop != DConstants::INVALID_INDEX
                        ? lex_stop
                        : ranges.RangeEnd(range, size);
  idx_t feed_end = std::min(limit, read_to);
  bool last = lex_stop != DConstants::INVALID_INDEX && feed_end == lex_stop;
  if (feed_end > cursor.pos + ranges.feed_bytes) {
    feed_end = cursor.pos + ranges.feed_bytes;
    last = false;
  }
  const bool whole =
    cursor.pos < feed_end &&
    (last || feed_end - cursor.pos >= CSV_BLOCK_BYTES + lexer.Lookahead());
  const bool waits =
    !whole && cursor.pos < feed_end && feed_end == read_to && Waits();
  if (whole || waits) {
    auto out = extract && !probe_only ? &fields : nullptr;
    if (!lexer.Feed(cursor, bytes->data, bytes->offset, feed_end, last || waits,
                    out)) {
      return false;
    }
    if (!extract &&
        !CheckCountUtf8(cursor.last_term == DConstants::INVALID_INDEX
                          ? lex_start
                          : cursor.last_term + 1)) {
      return false;
    }
    if (out && !cursor.settled && read_to - KeepFrom() > UNSETTLED_BYTES) {
      probe_only = true;
      fields.Clear();
    }
    return true;
  }
  if (lex_stop != DConstants::INVALID_INDEX && cursor.pos == lex_stop) {
    return FinishRange();
  }
  const idx_t sync_from = limit - std::min<idx_t>(limit, 1);
  const bool syncing =
    lex_stop == DConstants::INVALID_INDEX && read_to > sync_from;
  ReadPiece(syncing ? std::max<idx_t>(RowWindow::PIECE, read_to - sync_from)
                    : RowWindow::PIECE);
  return true;
}

bool RowRangeReader::FinishRange() {
  CsvRangeEntry entry;
  auto out = extract && !probe_only ? &fields : nullptr;
  const bool eof = lex_stop == ranges.Size();
  const auto& bytes = window.bytes;
  if (!lexer.Finish(cursor, bytes->data, bytes->offset, lex_stop, eof, out,
                    origin, entry)) {
    return false;
  }
  if (!extract && !CheckCountUtf8(lex_stop)) {
    return false;
  }
  if (!second_pass && !extending) {
    ranges.Publish(range, origin, entry);
  }
  Unmark();
  const auto state = entry.end.states[1];
  open_end = !eof && state != CSVState::RECORD_SEPARATOR &&
             state != CSVState::CARRIAGE_RETURN;
  finished = true;
  if (cursor.settled && open_end) {
    return Extend();
  }
  range_lines = cursor.lines;
  if (!extract) {
    counted_rows = cursor.rows;
  }
  return true;
}

void RowRangeReader::Rebase() {
  if (cursor.pos - cursor.anchor < REBASE_BYTES) {
    return;
  }
  const auto delta = fields.row_count
                       ? fields.rows[0]
                       : static_cast<uint32_t>(cursor.pos - cursor.anchor);
  if (delta > 0) {
    fields.Rebase(delta);
    cursor.anchor += delta;
  }
}

void RowRangeReader::OpenRowFits() {
  Rebase();
  if (cursor.pos - cursor.anchor >= ROW_LIMIT) {
    ThrowRowTooLong(cursor.anchor, ranges.path);
  }
}

bool RowRangeReader::Extend() {
  const auto& bytes = window.bytes;
  const idx_t& read_to = window.read_to;
  RowCursor probe = cursor;
  probe.first_term = DConstants::INVALID_INDEX;
  probe.first_term_cr = false;
  probe.check_arity = false;
  while (true) {
    const bool eof = read_to >= ranges.Size();
    if (probe.pos < read_to &&
        (eof || read_to - probe.pos >= CSV_BLOCK_BYTES + lexer.Lookahead())) {
      [[maybe_unused]] const bool fed =
        lexer.Feed(probe, bytes->data, bytes->offset, read_to, eof, nullptr);
      D_ASSERT(fed);
      if (probe.first_term != DConstants::INVALID_INDEX) {
        break;
      }
      continue;
    }
    if (eof) {
      break;
    }
    ReadPiece(RowWindow::PIECE);
  }
  idx_t stop = ranges.Size();
  if (probe.first_term != DConstants::INVALID_INDEX) {
    const idx_t first = probe.first_term;
    const auto at = [&](idx_t position) {
      return bytes->data[position - bytes->offset];
    };
    stop = first + 1;
    if (dialect.carry_on && at(first) == '\r' && stop < read_to &&
        at(stop) == '\n') {
      stop++;
    }
  }
  lex_stop = stop;
  extending = true;
  open_end = false;
  finished = false;
  return true;
}

bool RowRangeReader::Recover() {
  range_lines = DConstants::INVALID_INDEX;
  counted_rows = DConstants::INVALID_INDEX;
  if (!cursor.settled && !second_pass) {
    active = false;
    return FromChain();
  }
  if (extract) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("The row lexer refused a verified range of \"",
                            ranges.path, "\""));
  }
  force_extract = true;
  StartPass(true);
  return true;
}

RowReadResult RowRangeReader::Advance(idx_t want) {
  if (!intake && !finished && !second_pass) {
    Mark();
  }
  absl::Cleanup unmark = [&] { Unmark(); };
  while (active) {
    const bool settled = cursor.settled;
    if (recover_pending && held_rows == 0) {
      recover_pending = false;
      if (!Recover()) {
        return RowReadResult::DONE;
      }
      continue;
    }
    if (finished && !settled) {
      const auto start = ranges.StartState(range);
      if (start.states[1] != origin) {
        active = false;
        range_lines = DConstants::INVALID_INDEX;
        counted_rows = DConstants::INVALID_INDEX;
        if (!FromChain()) {
          return RowReadResult::DONE;
        }
        continue;
      }
      cursor.settled = true;
      if (open_end && !probe_only) {
        Extend();
      }
      continue;
    }
    if (finished && probe_only) {
      StartPass(true);
      continue;
    }
    if (!extract) {
      if (finished) {
        active = false;
        return RowReadResult::COUNTED;
      }
      if (!Lex() && !Recover()) {
        return RowReadResult::DONE;
      }
      continue;
    }
    const idx_t ready = Ready();
    const bool full_span = cursor.pos - cursor.anchor >= REBASE_BYTES;
    const bool piece_ends =
      window.Parted() && lex_stop > window.read_to &&
      window.read_to < window.PartsEnd() &&
      window.read_to - cursor.pos < CSV_BLOCK_BYTES + lexer.Lookahead();
    if (settled && ready > held_rows &&
        (ready >= want || finished || full_span || piece_ends ||
         (cursor.pos == window.read_to && Waits()))) {
      return RowReadResult::ROWS;
    }
    if (settled && held_rows > 0 && ready == held_rows &&
        (finished || full_span || recover_pending ||
         (cursor.pos == window.read_to && Waits()))) {
      return RowReadResult::FLUSH;
    }
    if (finished) {
      active = false;
      return RowReadResult::DONE;
    }
    OpenRowFits();
    if (!Lex()) {
      if (held_rows > 0) {
        recover_pending = true;
        continue;
      }
      if (!Recover()) {
        return RowReadResult::DONE;
      }
    }
  }
  return RowReadResult::DONE;
}

void RowRangeReader::Emit(idx_t count) {
  last_emitted_end = RowEnd(count - 1);
  fields.Drop(count, count * columns);
  Rebase();
  emitted_rows += count;
  held_rows = 0;
}

idx_t RowRangeReader::RowEnd(idx_t row) const {
  const auto anomaly = fields.HasAnomalies() ? fields.Anomaly(row) : nullptr;
  if (anomaly && anomaly->fields > columns) {
    return cursor.anchor + anomaly->end;
  }
  return cursor.anchor +
         (fields.ends[(row + 1) * columns - 1] & ROW_FIELD_MASK);
}

idx_t RowRangeReader::RowBegin(idx_t row) const {
  if (row > 0) {
    return RowEnd(row - 1);
  }
  return emitted_rows > 0 ? last_emitted_end : line_end;
}

idx_t RowRangeReader::LinesAt(idx_t position, idx_t start_lines) {
  if (position > cursor.pos) {
    return start_lines + cursor.lines;
  }
  const auto& bytes = window.bytes;
  if (lines_at == DConstants::INVALID_INDEX || position < lines_at) {
    const idx_t lexed =
      cursor.lines - (cursor.unterminated && !cursor.unfinished ? 1 : 0);
    lines_counted =
      lexed -
      lexer.CountLines(bytes->data, bytes->offset, position, cursor.pos) +
      start_lines;
  } else {
    lines_counted +=
      lexer.CountLines(bytes->data, bytes->offset, lines_at, position);
  }
  lines_at = position;
  return lines_counted;
}

}  // namespace duckdb
