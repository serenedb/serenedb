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

#pragma once

#include <absl/synchronization/mutex.h>

#include <functional>
#include <optional>
#include <span>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/buffer.hpp"
#include "server/formats/rows/chain.hpp"
#include "server/formats/rows/lexer.hpp"

namespace duckdb {

struct TableFunctionInput;

class RowBuffer {
 public:
  virtual ~RowBuffer() = default;

  virtual char* Append(const char* end, idx_t count) { return nullptr; }
};

template<typename T>
class HeldRowBuffer final : public RowBuffer {
 public:
  explicit HeldRowBuffer(T held_p) : held(std::move(held_p)) {}

  const T held;
};

struct RowBytes {
  std::shared_ptr<RowBuffer> buffer;
  AllocatedData owned;
  idx_t capacity = 0;
  const char* data = nullptr;
  idx_t offset = 0;
  idx_t size = 0;
};

using RowBytesHolder = SharedDataHolder<RowBytes>;
using RowBufferHolder = SharedDataHolder<RowBuffer>;

struct RowMemory {
  std::shared_ptr<RowBuffer> buffer;
  const char* data = nullptr;
};

struct RowView {
  std::shared_ptr<RowBuffer> owner;
  const char* data = nullptr;
  idx_t offset = 0;
  idx_t size = 0;
};

class RowSourceCursor {
 public:
  virtual ~RowSourceCursor() = default;

  virtual idx_t Read(char* data, idx_t count, idx_t offset) = 0;
  virtual void ReadInPlace(idx_t begin, idx_t end) {}
  virtual void Expect(idx_t begin, idx_t end) {}
};

constexpr idx_t ROW_STREAM_READ_BYTES = idx_t(1) << 16;
constexpr idx_t ROW_PREFETCH_BYTES = idx_t(1) << 22;
constexpr idx_t ROW_PREFETCH_STEP = idx_t(1) << 20;
constexpr idx_t ROW_LOOKUP_BYTES = idx_t(1) << 13;

class RowSource {
 public:
  virtual ~RowSource() = default;

  virtual idx_t Read(char* data, idx_t count, idx_t offset) const = 0;
  virtual std::unique_ptr<RowSourceCursor> Cursor();
  virtual RowMemory Memory() const { return {}; }
  virtual idx_t PieceStart(idx_t offset) const { return offset; }
  virtual bool Viewable() const { return false; }
  virtual idx_t View(idx_t offset, idx_t want,
                     std::vector<RowView>& views) const {
    return 0;
  }
  virtual void Want(idx_t begin, idx_t end) {}
  virtual void ReadInPlace(idx_t begin, idx_t end) {}
  virtual void Done(idx_t begin, idx_t end) {}
  virtual void Release(idx_t position) {}
  virtual optional_idx End() const { return optional_idx(); }
  virtual bool Live() const { return false; }
  virtual bool Available(idx_t offset) const { return true; }
  virtual bool Park(idx_t offset, const InterruptState& state) { return false; }
  virtual void Parked() {}
  virtual void IgnoreChecksums() {}
  virtual void Nudge() {}
  idx_t ReadFully(char* data, idx_t count, idx_t offset) const;

 protected:
  idx_t ReadViews(char* data, idx_t count, idx_t offset) const;
};

struct RowRangeBounds {
  idx_t begin = 0;
  idx_t end = 0;
};

struct RowSearch {
  idx_t searched_to = 0;
  idx_t scanned_to = 0;
  bool quoted = false;
  bool plain = true;
  bool scan_quotes = false;
  RowQuoteScan quotes;
  RowCursor probe;
};

struct RowClaim {
  idx_t begin = 0;
  std::shared_ptr<RowBytes> carry;
  std::vector<RowView> views;
  idx_t carry_to = 0;
  CSVState origin = CSVState::NOT_SET;
  bool resumed = false;
  idx_t line_end = DConstants::INVALID_INDEX;
  RowSearch search;
};

idx_t RowSync(const RowDialect& dialect, const char* bytes, idx_t base,
              idx_t begin, idx_t end, bool eof);

class RowRanges {
 public:
  static constexpr idx_t FEED_BYTES = 1 << 20;
  static constexpr idx_t RANGES_PER_THREAD = 4;

  RowRanges(Allocator& allocator, const RowLexer& lexer, RowSource& source,
            idx_t start, idx_t size, idx_t range_bytes, bool file_start);
  RowRanges(Allocator& allocator, RowSource& source, idx_t start, idx_t size,
            idx_t range_bytes, bool piece_aligned = false);

  static constexpr idx_t MIN_RANGE_BYTES = idx_t(1) << 20;
  static constexpr idx_t MAX_RANGE_BYTES = idx_t(1) << 23;

  static idx_t RangeBytes(idx_t data_size, idx_t threads,
                          idx_t max_bytes = MAX_RANGE_BYTES) {
    return std::min(
      std::max(data_size / (std::max<idx_t>(threads, 1) * RANGES_PER_THREAD),
               MIN_RANGE_BYTES),
      max_bytes);
  }

  bool Claim(idx_t& range);
  bool ClaimRead(idx_t range, idx_t& from);
  void PassRead(idx_t to);
  bool Idle(idx_t range, idx_t read_to) const;
  bool ClaimCut(idx_t range, RowClaim& claim);
  void Cut(idx_t end, std::shared_ptr<RowBytes> rest, idx_t read_to,
           CSVState origin, idx_t line_end);
  void Cut(idx_t end, std::vector<RowView> rest, idx_t read_to, CSVState origin,
           idx_t line_end) {
    PassCut(end, nullptr, std::move(rest), read_to, origin, line_end);
  }
  void CarryOn(std::shared_ptr<RowBytes> rest, idx_t read_to,
               const RowSearch& search, bool idle) {
    PassCarry(std::move(rest), std::vector<RowView>(), read_to, search, idle);
  }
  void CarryOn(std::vector<RowView> rest, idx_t read_to,
               const RowSearch& search, bool idle) {
    PassCarry(nullptr, std::move(rest), read_to, search, idle);
  }
  void FailIntake();
  bool Failed() const;
  bool Finish(idx_t range);
  bool AllFinished() const;
  void Publish(idx_t range, CSVState origin, const CsvRangeEntry& entry);
  CsvRangeEntry Entry(idx_t range, CSVState origin) const {
    return chain.Entry(range, static_cast<uint8_t>(origin));
  }
  void Computing(idx_t range, bool value) { chain.Computing(range, value); }
  template<typename COMPUTE>
  void Speculate(idx_t range, COMPUTE&& compute) {
    chain.Speculate(range, compute);
  }
  CsvRangeStart StartState(idx_t range);
  bool KnownStart(idx_t range, CsvRangeStart& start) const {
    return chain.Known(range, start);
  }
  idx_t Size() const { return size.load(std::memory_order_acquire); }
  idx_t RangeCount() const {
    return range_count.load(std::memory_order_acquire);
  }
  idx_t MaxThreads(ClientContext& context) const;
  bool Intake() const { return intake; }
  void FoundEnd(idx_t end);
  void SourceEnded(idx_t read_to);
  bool Park(idx_t range, TableFunctionInput& input);
  bool ParkCut(idx_t range, TableFunctionInput& input);
  idx_t RangeBegin(idx_t range, idx_t size_p) const {
    return std::min(Bound(range), size_p);
  }
  idx_t RangeEnd(idx_t range, idx_t size_p) const {
    return std::min(Bound(range + 1), size_p);
  }
  idx_t RangeBegin(idx_t range) const { return RangeBegin(range, Size()); }
  idx_t RangeEnd(idx_t range) const { return RangeEnd(range, Size()); }
  idx_t Read(char* data, idx_t count, idx_t offset) const {
    return source.Read(data, count, offset);
  }
  void ReadInto(RowBytes& bytes, idx_t offset, idx_t count);
  bool Empty(idx_t range, const RowBytes& bytes) const;
  void PublishEmpty(idx_t range, const RowBytes& bytes);
  RowRangeBounds Bounds(idx_t range, RowBytes& bytes);
  CSVState Origin(const RowBytes& bytes, idx_t begin) const;
  CsvRangeEntry Transfer(idx_t range, CSVState origin);
  CsvRangeEntry LexTransfer(const RowBytes& bytes, idx_t begin, idx_t end,
                            CSVState origin) const;
  idx_t SyncAt(idx_t position);
  idx_t SyncIn(RowBytes& bytes, idx_t from, idx_t& want, idx_t position);
  bool WholeFile() const { return whole_data != nullptr; }
  void ViewWholeFile(RowBytes& bytes, idx_t from) const;

 public:
  Allocator& allocator;
  optional_ptr<const RowLexer> lexer;
  RowSource& source;
  const idx_t start;
  const bool stream;
  const bool file_start;
  const bool piece_aligned;
  idx_t range_bytes;
  idx_t feed_bytes = FEED_BYTES;
  std::string path;

 private:
  struct ParkedRange {
    idx_t range;
    bool cut;
    InterruptState state;
  };

  bool Parks(const TableFunctionInput& input) const;
  void Layout(idx_t range_bytes);
  void ViewMemory();
  void PassCut(idx_t end, std::shared_ptr<RowBytes> rest,
               std::vector<RowView> views, idx_t read_to, CSVState origin,
               idx_t line_end);
  void PassCarry(std::shared_ptr<RowBytes> rest, std::vector<RowView> views,
                 idx_t read_to, const RowSearch& search, bool idle);
  bool Complete() const;
  idx_t Bound(idx_t range) const {
    return bounds.empty() ? start + range * range_bytes
                          : bounds[std::min<idx_t>(range, bounds.size() - 1)];
  }

 private:
  mutable absl::Mutex lock;
  std::atomic<idx_t> size;
  std::atomic<idx_t> range_count;
  irs::TrackedVector<idx_t> bounds;
  void WakeParked(std::vector<InterruptState>& wake)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void WakeAllParked(std::vector<InterruptState>& wake)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  std::vector<ParkedRange> parked;
  bool intake = false;
  CSVState intake_origin = CSVState::NOT_SET;
  bool intake_resumed = false;
  bool intake_drained = false;
  bool failed = false;
  std::shared_ptr<RowBuffer> whole_buffer;
  const char* whole_data = nullptr;
  idx_t next_range = 0;
  idx_t finished_ranges = 0;
  idx_t intake_begin = 0;
  std::shared_ptr<RowBytes> intake_carry;
  std::vector<RowView> intake_views;
  idx_t intake_carry_to = 0;
  idx_t intake_line_end = DConstants::INVALID_INDEX;
  RowSearch intake_search;
  idx_t idle_from = 0;
  idx_t reading = 0;
  idx_t read_pos = 0;
  idx_t serving = 0;
  RowChain<CsvRangeStart, CsvRangeEntry, CSV_RANGE_ORIGINS> chain;
};

enum class RowReadResult : uint8_t {
  ROWS,
  FLUSH,
  COUNTED,
  DONE,
};

class RowWindow {
 public:
  static constexpr idx_t PADDING = 64;
  static constexpr idx_t PIECE = 1 << 16;
  static constexpr idx_t STITCH_BYTES = 1 << 7;

  explicit RowWindow(RowRanges& ranges_p) : ranges(ranges_p) {}

  void Start(idx_t from, bool release);
  void StartAhead(idx_t from);
  std::shared_ptr<RowBytes> Tail(idx_t from) const;
  void Prepend(std::shared_ptr<RowBytes> carry, idx_t begin, idx_t from);
  void Read(idx_t keep_from, idx_t piece = PIECE);
  bool Waits() const;
  void StartParts(std::vector<RowView> views, idx_t begin);
  void StartViews(idx_t begin);
  void Share(const RowWindow& other);
  void Rewind(idx_t from);
  bool Parted() const { return parted; }
  idx_t PartsBegin() const { return parts_begin; }
  const std::vector<RowView>& Parts() const { return parts; }
  idx_t PartsEnd() const { return parts_end; }
  bool Stitches(idx_t keep_from) const;
  char At(idx_t position) const;
  void Copy(idx_t position, idx_t count, char* out) const;
  idx_t FindLast(char byte, idx_t from) const;
  bool Contains(char byte, idx_t from, idx_t to) const;
  bool Odd(char byte, idx_t from, idx_t to) const;
  std::vector<RowView> TailViews(idx_t from) const;
  std::vector<RowView> Carry(idx_t from) const;
  void DropParts();

 public:
  RowRanges& ranges;
  std::shared_ptr<RowBytes> bytes;
  idx_t read_to = 0;

 private:
  void Prepare(idx_t keep_from, idx_t need);
  RowSourceCursor& Cursor();
  idx_t ReadSource(char* data, idx_t count, idx_t offset) {
    return Cursor().Read(data, count, offset);
  }
  void AppendParts(std::span<RowView> views);
  template<typename Stops>
  bool AnySpan(idx_t from, idx_t to, Stops&& stops) const;
  bool Pull(idx_t want);
  idx_t PartIndex(idx_t position) const;
  void Present(idx_t index, idx_t from);
  void Stitch(idx_t keep_from, idx_t index);

 private:
  std::shared_ptr<RowBytes> spare;
  bool release = false;
  bool parted = false;
  bool pulls = false;
  std::unique_ptr<RowSourceCursor> cursor;
  std::vector<RowView> parts;
  idx_t parts_begin = 0;
  idx_t parts_end = 0;
  idx_t stitch_bytes = 0;
};

enum class RowTurn : uint8_t {
  TAKEN,
  PARKED,
  ENDED,
};

class RowIntake {
 public:
  explicit RowIntake(RowWindow& window_p) : window(window_p) {}
  ~RowIntake();
  RowIntake(const RowIntake&) = delete;
  RowIntake& operator=(const RowIntake&) = delete;

  void Reserve(idx_t range);
  bool Park(TableFunctionInput& input);
  RowTurn Take(idx_t want, optional_ptr<TableFunctionInput> input);
  RowTurn TakeViews(idx_t want, std::vector<RowView>& views,
                    optional_ptr<TableFunctionInput> input);
  bool Read(
    idx_t range, idx_t want,
    const std::function<void(const std::vector<RowView>&)>& read = nullptr);
  RowTurn Claim(optional_ptr<TableFunctionInput> input);
  void Cut(idx_t end, CSVState origin = CSVState::RECORD_SEPARATOR,
           idx_t line_end = DConstants::INVALID_INDEX);
  void CutViews(idx_t end, std::shared_ptr<RowBytes> rest);
  void CarryViews(std::shared_ptr<RowBytes> rest);
  void CarryOn(const RowSearch& search);

 public:
  RowClaim claim;
  idx_t from = 0;
  idx_t read_to = 0;
  bool idle = false;

 private:
  enum class Stage : uint8_t {
    IDLE,
    RESERVED,
    READ,
  };

  bool ClaimRead();
  bool ReadViews(idx_t range, idx_t want, std::vector<RowView>& views);
  RowTurn ClaimTurn(optional_ptr<TableFunctionInput> input);

 private:
  Stage stage = Stage::IDLE;
  RowWindow& window;
  idx_t range = 0;
  std::vector<RowView> read_views;
};

class RowLookup {
 public:
  static constexpr idx_t SEGMENT_BYTES = idx_t(1) << 20;

  explicit RowLookup(RowRanges& ranges);

  optional_idx Find(idx_t from, idx_t offset, idx_t want);
  void Extend(idx_t want) { Read(window_end, want); }
  idx_t End() const { return window_offset + (window_end - window_begin); }
  bool Eof() const { return window_eof; }
  const char* At(idx_t position) const {
    return bytes->data + (position - bytes->offset);
  }
  template<typename RECORD_END>
  idx_t ReadUntil(idx_t grow, RECORD_END&& record_end) {
    while (true) {
      const optional_idx end = record_end();
      if (end.IsValid()) {
        return end.GetIndex();
      }
      if (Eof()) {
        return End();
      }
      Extend(grow);
      grow *= 2;
    }
  }
  template<typename RECORD_SIZE>
  optional_idx Record(idx_t offset, idx_t& end, RECORD_SIZE&& record_size) {
    const auto found = Find(offset, offset, ROW_LOOKUP_BYTES);
    if (!found.IsValid()) {
      return optional_idx();
    }
    const idx_t begin = found.GetIndex();
    end = ReadUntil(ROW_LOOKUP_BYTES, [&] {
      const optional_idx size = record_size(At(begin), End() - begin);
      return size.IsValid() ? optional_idx(begin + size.GetIndex())
                            : optional_idx();
    });
    return begin;
  }
  void Pin(irs::TrackedVector<std::shared_ptr<RowBytes>>& held) const {
    if (held.empty() || held.back() != bytes) {
      held.push_back(bytes);
    }
  }

 public:
  std::shared_ptr<RowBytes> bytes;

 private:
  void Read(idx_t from, idx_t want);

 private:
  RowRanges& ranges;
  idx_t window_begin = 0;
  idx_t window_end = 0;
  idx_t window_offset = 0;
  idx_t row_begin = 0;
  bool window_eof = false;
};

class RowRangeReader {
 public:
  explicit RowRangeReader(RowRanges& ranges);

  void Start(idx_t range, bool extract, bool release, bool validate_count_utf8);
  bool ReadIntake(idx_t range, bool extract, bool release,
                  bool validate_count_utf8);
  RowTurn ClaimIntake(optional_ptr<TableFunctionInput> input);
  void Adopt(std::shared_ptr<RowBytes> bytes, const RowCursor& cursor);
  RowReadResult Advance(idx_t want);
  idx_t Ready() const {
    return fields.end_count / columns - (cursor.phase >= columns ? 1 : 0);
  }
  void Hold(idx_t rows) { held_rows = rows; }
  void Emit(idx_t count);
  idx_t RowEnd(idx_t row) const;
  idx_t RowBegin(idx_t row) const;
  idx_t LinesAt(idx_t position, idx_t start_lines);
  void ResetLines() { lines_at = DConstants::INVALID_INDEX; }
  bool Finished() const { return finished; }
  bool Active() const { return active; }
  idx_t CountedRows() const { return counted_rows; }
  idx_t RangeLines() const { return range_lines; }
  idx_t Range() const { return range; }
  idx_t Begin() const { return lex_start; }
  idx_t Stop() const { return lex_stop; }

 public:
  RowRanges& ranges;
  const RowLexer& lexer;
  const RowDialect& dialect;
  const idx_t columns;
  RowWindow window;
  RowCursor cursor;
  RowFields fields;
  idx_t emitted_rows = 0;
  idx_t last_emitted_end = DConstants::INVALID_INDEX;
  idx_t line_end = DConstants::INVALID_INDEX;

 private:
  void StartPass(bool second_pass);
  void StartSearch(RowSearch& search) const;
  idx_t CutIntake(RowSearch& search, bool idle) const;
  idx_t CutParts(RowSearch& search, bool idle, idx_t from, CSVState& cut_origin,
                 idx_t& cut_line_end);
  void PrepareCut(const std::vector<RowView>& views, idx_t from, idx_t end,
                  bool idle);
  idx_t LastTerm(idx_t floor, idx_t limit, idx_t end, bool inside);
  bool PlainSearch() const;
  idx_t SearchKeep(const RowSearch& search) const;
  char ByteAt(const RowBytes& bytes, idx_t position) const;
  bool QuoteParityTerm(const RowBytes& bytes, idx_t from, idx_t read_to,
                       bool quoted, RowCursor& last) const;
  idx_t LineEndBefore(const RowBytes& bytes, idx_t position, idx_t floor,
                      idx_t end_before_floor) const;
  idx_t RowEndBefore(idx_t position) const;
  bool EscapeParityTerm(const RowBytes& bytes, idx_t from, idx_t limit,
                        idx_t floor, bool open, RowCursor& last) const;
  void PlainTerm(const RowBytes& bytes, idx_t from, idx_t limit,
                 RowCursor& last) const;
  idx_t IntakeCut(const RowCursor& probe) const;
  void PublishOwnTransfer();
  void Mark();
  void Unmark();
  bool FromChain();
  void FinishEmpty();
  bool Lex();
  bool FinishRange();
  bool Extend();
  void Rebase();
  void OpenRowFits();
  void ReadPiece(idx_t piece);
  bool Waits() const { return lexer.Lookahead() == 0 && window.Waits(); }
  idx_t KeepFrom() const;
  bool CheckCountUtf8(idx_t end);
  bool Recover();

 private:
  idx_t range = 0;
  bool intake = false;
  bool active = false;
  bool extract = false;
  bool extract_rows = false;
  bool recover_pending = false;
  bool release = false;
  bool validate_count_utf8 = false;
  bool probe_only = false;
  bool finished = false;
  bool second_pass = false;
  bool extending = false;
  bool open_end = false;
  bool force_extract = false;
  bool lexing = false;
  CSVState origin = CSVState::NOT_SET;
  idx_t lex_start = 0;
  idx_t lex_stop = 0;
  idx_t validated_to = 0;
  idx_t held_rows = 0;
  idx_t counted_rows = DConstants::INVALID_INDEX;
  idx_t range_lines = DConstants::INVALID_INDEX;
  idx_t lines_at = DConstants::INVALID_INDEX;
  idx_t lines_counted = 0;
  bool cut_ready = false;
  bool cut_odd = false;
  bool cut_quote = false;
  idx_t cuts[2] = {DConstants::INVALID_INDEX, DConstants::INVALID_INDEX};
  std::optional<RowIntake> taken;
};

}  // namespace duckdb
