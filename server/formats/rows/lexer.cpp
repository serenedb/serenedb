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

#include "server/formats/rows/lexer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstring>
#include <span>

#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/rows/run.hpp"

namespace duckdb {
namespace {

constexpr idx_t FIELD_SLACK = 8;
constexpr idx_t ROW_BASE_LIMIT = idx_t(1) << 20;
constexpr idx_t PREFETCH_BYTES = 1024;
static_assert(ROW_RUN_BLOCK == CSV_BLOCK_BYTES);

uint64_t ExpectedPattern(idx_t columns, idx_t phase) {
  uint64_t result = 0;
  for (idx_t i = (columns - 1 - phase % columns) % columns; i < 64;
       i += columns) {
    result |= uint64_t(1) << i;
  }
  return result;
}

struct QuotedBlockMasks {
  uint64_t in;
  uint64_t terms;
  uint64_t delims;
  uint64_t from_delims;
  uint64_t after_terms;
  uint64_t field_starts;
  uint64_t openers;
  uint64_t closers;
};

[[gnu::always_inline]] inline QuotedBlockMasks QuotedMasks(
  uint64_t raw_quote, uint64_t line_feed, uint64_t delimiter,
  uint64_t in_quotes, uint64_t after_delimiter, uint64_t after_term) {
  QuotedBlockMasks masks;
  masks.in =
    (raw_quote ? irs::simd::PrefixXor(raw_quote) : 0) ^ CsvSpread(in_quotes);
  masks.terms = line_feed & ~masks.in;
  masks.delims = delimiter & ~masks.in;
  masks.from_delims = (masks.delims << 1) | after_delimiter;
  masks.after_terms = (masks.terms << 1) | after_term;
  masks.field_starts = masks.from_delims | masks.after_terms;
  masks.openers = raw_quote & masks.in;
  masks.closers = raw_quote & ~masks.in;
  return masks;
}

[[gnu::always_inline]] inline uint64_t MisplacedQuotes(
  const QuotedBlockMasks& masks, uint64_t follow, uint64_t after_closer) {
  return (masks.openers & ~masks.field_starts) |
         (((masks.closers << 1) | after_closer) & ~follow);
}

struct GenericRunSimd {
  using Vector = CsvVector;

  template<bool STRICT_ROWS>
  static bool Consume(const RowRunArgs& args,
                      const uint64_t (*block_masks)[ROW_RUN_BATCH],
                      RowRunSteps& steps) {
    return false;
  }

  struct QuoteScan {
    void Note(const CsvVector& vector, char quote, uint64_t* masks,
              idx_t block) {
      found.MergeEqual(vector, quote);
    }
    bool Any() const { return found.Any(); }
    void Load(const char* batch, idx_t blocks, char quote, uint64_t* masks) {
      count = 0;
      for (idx_t block = 0; block < blocks; block++) {
        const uint64_t mask =
          CsvVector(batch + block * CSV_BLOCK_BYTES).Equal(quote);
        masks[block] = mask;
        quoted[count] = static_cast<uint8_t>(block);
        count += mask != 0;
      }
    }
    idx_t Fix(uint64_t* terms, uint64_t* delims, uint64_t* quotes, idx_t blocks,
              uint64_t in_quotes, uint64_t after_closer, uint64_t after_term,
              uint64_t after_delimiter, uint64_t& carries) const {
      uint64_t carry = in_quotes;
      uint64_t closer = after_closer;
      carries = 0;
      idx_t next = 0;
      for (idx_t k = 0; k <= count; k++) {
        const idx_t block = k < count ? quoted[k] : blocks;
        if ((carry | closer) && next < block) {
          if (carry) {
            for (idx_t inside = next; inside < block; inside++) {
              terms[inside] = 0;
              delims[inside] = 0;
            }
            carries |= BitsBelow(block) & ~BitsBelow(next);
          } else if (!((terms[next] | delims[next]) & 1)) {
            return next;
          } else {
            closer = 0;
          }
        }
        if (block == blocks) {
          break;
        }
        const uint64_t line_feed = terms[block];
        const uint64_t delimiter = delims[block];
        const auto masks = QuotedMasks(
          quotes[block], line_feed, delimiter, carry,
          block ? delims[block - 1] >> (CSV_BLOCK_BYTES - 1) : after_delimiter,
          block ? terms[block - 1] >> (CSV_BLOCK_BYTES - 1) : after_term);
        if (MisplacedQuotes(masks, line_feed | delimiter, closer)) {
          return block;
        }
        terms[block] = masks.terms;
        delims[block] = masks.delims;
        carries |= carry << block;
        carry = masks.in >> (CSV_BLOCK_BYTES - 1);
        closer = masks.closers >> (CSV_BLOCK_BYTES - 1);
        next = block + 1;
      }
      return blocks;
    }

    CsvVector found;
    uint8_t quoted[ROW_RUN_BATCH];
    idx_t count = 0;
  };
};

std::atomic<bool> portable_runs{false};

template<bool EXTRACT, bool STRICT_ROWS, bool QUOTES, bool ESCAPE,
         bool SHAPE = false>
void RunBlocks(const RowRunArgs& args, RowRunState& state) {
#ifdef DUCKDB_ROW_RUN_AVX512
  if (!portable_runs.load(std::memory_order_relaxed) &&
      RowRunAvx512Supported()) {
    RowRunAvx512<EXTRACT, STRICT_ROWS, QUOTES, ESCAPE, SHAPE>(args, state);
    return;
  }
#endif
  RowRunBlocks<GenericRunSimd, EXTRACT, STRICT_ROWS, QUOTES, ESCAPE, SHAPE>(
    args, state);
}

template<bool EXTRACT, bool STRICT_ROWS>
void RunBlocks(bool quotes, bool escape, const RowRunArgs& args,
               RowRunState& state) {
  if (quotes) {
    RunBlocks<EXTRACT, STRICT_ROWS, true, false>(args, state);
  } else if (!STRICT_ROWS && escape) {
    RunBlocks<EXTRACT, false, false, true>(args, state);
  } else {
    RunBlocks<EXTRACT, STRICT_ROWS, false, false>(args, state);
  }
}

bool EmitShape(void* shapes, const RowCount& row) {
  auto& target = *static_cast<RowShapes*>(shapes);
  target.rows.push_back(row);
  return target.rows.size() >= target.limit;
}

}  // namespace

#ifdef SDB_GTEST
ScopedPortableRowRuns::ScopedPortableRowRuns(bool enable) noexcept
  : _previous{portable_runs.exchange(enable, std::memory_order_relaxed)} {}

ScopedPortableRowRuns::~ScopedPortableRowRuns() noexcept {
  portable_runs.store(_previous, std::memory_order_relaxed);
}
#endif

#ifdef DUCKDB_ROW_RUN_AVX512
bool RowRunAvx512Supported() {
  static const bool supported = [] {
    __builtin_cpu_init();
    return __builtin_cpu_supports("avx512f") &&
           __builtin_cpu_supports("avx512bw") &&
           __builtin_cpu_supports("avx512dq") &&
           __builtin_cpu_supports("avx512vl") &&
           __builtin_cpu_supports("avx512vbmi2") &&
           __builtin_cpu_supports("avx512vpopcntdq") &&
           __builtin_cpu_supports("vpclmulqdq") &&
           __builtin_cpu_supports("pclmul") && __builtin_cpu_supports("bmi2");
  }();
  return supported;
}
#endif

void RowDialect::SetDelimiter(const CsvGrammar& grammar) {
  delimiter = grammar.delimiter[0];
  delimiter_size = grammar.delimiter_size;
  for (idx_t i = 1; i < grammar.delimiter_size; i++) {
    delimiter_tail[i - 1] = grammar.delimiter[i];
  }
  distinct_delimiter = grammar.distinct_delimiter;
}

RowDialect RowDialect::SkippedLines() const {
  auto lines = *this;
  if (!duckdb) {
    lines.quote = '\0';
    lines.escape = '\0';
    lines.quoting = RowQuoting::NONE;
    lines.backslash = false;
    lines.escape_in_quotes = false;
  }
  return lines;
}

RowDialect RowDialect::For(const CSVStateMachine& state_machine) {
  const auto grammar = CsvGrammar::For(state_machine);
  const auto& options = state_machine.options;
  return options.PostgresRows()
           ? Postgres(grammar, options.escape_sequences, grammar.new_line)
           : DuckDB(grammar);
}

RowDialect RowDialect::DuckDB(const CsvGrammar& grammar) {
  RowDialect result;
  result.SetDelimiter(grammar);
  result.quote = grammar.quote;
  result.escape = grammar.escape;
  result.comment = grammar.comment;
  result.quoting = grammar.quote ? RowQuoting::FIELD_START : RowQuoting::NONE;
  result.duckdb = true;
  result.escape_in_quotes = grammar.quoted_escape && grammar.strict_mode;
  result.unquoted_escape = grammar.quoted_escape && !grammar.strict_mode;
  result.carriage_terms = true;
  result.merge_terms = true;
  result.carry_on = grammar.carry_on_newline;
  result.strict = grammar.strict_mode;
  result.reopen = grammar.quote == grammar.escape ||
                  (!grammar.strict_mode && grammar.escape != '\0');
  result.empty_space = grammar.empty_space;
  result.quoted_spaces = grammar.quote != '\0' && grammar.trim_quoted_spaces;
  result.new_line = grammar.new_line;
  return result;
}

RowDialect RowDialect::PostgresCsv(char delimiter, char quote, char escape,
                                   char line_break) {
  RowDialect result;
  result.delimiter = delimiter;
  result.quote = quote;
  result.escape = escape;
  result.quoting = quote ? RowQuoting::ANYWHERE : RowQuoting::NONE;
  result.escape_in_quotes = escape != '\0' && escape != quote;
  result.physical_lines = true;
  result.line_break = line_break;
  result.strip_carriage = line_break == '\n';
  result.strict = true;
  return result;
}

RowDialect RowDialect::PostgresText(char delimiter, char line_break) {
  RowDialect result;
  result.delimiter = delimiter;
  result.escape = '\\';
  result.backslash = true;
  result.line_break = line_break;
  result.strip_carriage = line_break == '\n';
  result.strict = true;
  return result;
}

RowDialect RowDialect::Postgres(const CsvGrammar& grammar, bool text,
                                NewLineIdentifier line_ends) {
  const char line_break =
    line_ends == NewLineIdentifier::SINGLE_R ? '\r' : '\n';
  auto result = text ? PostgresText(grammar.delimiter[0], line_break)
                     : PostgresCsv(grammar.delimiter[0], grammar.quote,
                                   grammar.escape, line_break);
  result.SetDelimiter(grammar);
  result.comment = grammar.comment;
  result.empty_space = grammar.comment != '\0' && grammar.empty_space;
  result.strict = grammar.strict_mode;
  result.new_line = line_ends;
  return result;
}

bool RowFields::Fits(idx_t rows_used, idx_t ends_used, idx_t more) const {
  const idx_t row_head = NumericCast<idx_t>(rows - row_store.get());
  const idx_t end_head = NumericCast<idx_t>(ends - end_store.get());
  return std::max(row_head + rows_used, end_head + ends_used) + more +
           FIELD_SLACK <=
         capacity;
}

void RowFields::Reserve(idx_t more) {
  if (Fits(row_count, end_count, more)) {
    return;
  }
  const idx_t needed = std::max(row_count, end_count) + more + FIELD_SLACK;
  if (needed <= capacity) {
    memmove(row_store.get(), rows, row_count * sizeof(uint32_t));
    memmove(end_store.get(), ends, end_count * sizeof(uint32_t));
    rows = row_store.get();
    ends = end_store.get();
    return;
  }
  const idx_t grown = std::max(needed, capacity * 2);
  auto new_rows = std::make_unique_for_overwrite<uint32_t[]>(grown);
  auto new_ends = std::make_unique_for_overwrite<uint32_t[]>(grown);
  if (row_count) {
    memcpy(new_rows.get(), rows, row_count * sizeof(uint32_t));
  }
  if (end_count) {
    memcpy(new_ends.get(), ends, end_count * sizeof(uint32_t));
  }
  row_store = std::move(new_rows);
  end_store = std::move(new_ends);
  rows = row_store.get();
  ends = end_store.get();
  capacity = grown;
}

void RowFields::Truncate(idx_t rows_kept, idx_t ends_kept, idx_t columns) {
  D_ASSERT(rows_kept <= row_count && ends_kept <= end_count &&
           open_extras <= extras.size());
  row_count = rows_kept;
  end_count = ends_kept;
  extras.resize(extras.size() - open_extras);
  open_extras = 0;
  const auto limit = base + rows_kept;
  while (events.size() > event_head && events.back().row >= limit) {
    events.pop_back();
  }
  while (anomalies.size() > anomaly_head && anomalies.back().row >= limit) {
    if (anomalies.back().fields > columns) {
      extras.resize(anomalies.back().extras);
    }
    anomalies.pop_back();
  }
}

void RowFields::Drop(idx_t count, idx_t dropped_ends) {
  D_ASSERT(count <= row_count && dropped_ends <= end_count &&
           open_extras <= extras.size());
  rows += count;
  ends += dropped_ends;
  row_count -= count;
  end_count -= dropped_ends;
  base += count;
  while (event_head < events.size() && events[event_head].row < base) {
    event_head++;
  }
  while (anomaly_head < anomalies.size() &&
         anomalies[anomaly_head].row < base) {
    anomaly_head++;
  }
  if (event_head == events.size()) {
    events.clear();
    event_head = 0;
  }
  if (anomaly_head == anomalies.size() && !anomalies.empty()) {
    anomalies.clear();
    anomaly_head = 0;
    extras.erase(extras.begin(),
                 extras.end() - NumericCast<int64_t>(open_extras));
  }
  if (events.empty() && anomalies.empty()) {
    base = 0;
    return;
  }
  if (base < ROW_BASE_LIMIT) {
    return;
  }
  for (idx_t i = event_head; i < events.size(); i++) {
    events[i].row -= static_cast<uint32_t>(base);
  }
  for (idx_t i = anomaly_head; i < anomalies.size(); i++) {
    anomalies[i].row -= static_cast<uint32_t>(base);
  }
  base = 0;
}

void RowFields::Rebase(uint32_t delta) {
  for (idx_t i = 0; i < row_count; i++) {
    rows[i] -= delta;
  }
  for (idx_t i = 0; i < end_count; i++) {
    ends[i] = ((ends[i] & ROW_FIELD_MASK) - delta) | (ends[i] & ROW_FIELD_FLAG);
  }
  for (auto& extra : extras) {
    extra = ((extra & ROW_FIELD_MASK) - delta) | (extra & ROW_FIELD_FLAG);
  }
  for (idx_t i = anomaly_head; i < anomalies.size(); i++) {
    anomalies[i].end -= delta;
  }
  for (idx_t i = event_head; i < events.size(); i++) {
    events[i].position -= delta;
  }
}

const RowAnomaly* RowFields::Anomaly(idx_t row) const {
  const idx_t target = row + base;
  const auto pending = std::span{anomalies}.subspan(anomaly_head);
  const auto entry = absl::c_lower_bound(
    pending, target,
    [](const RowAnomaly& anomaly, idx_t value) { return anomaly.row < value; });
  return entry != pending.end() && entry->row == target ? &*entry : nullptr;
}

RowLexer::RowLexer(const RowDialect& dialect_p, idx_t columns_p,
                   idx_t max_line_size_p, bool error_mode, bool pad_rows_p,
                   bool irregular_rows_p)
  : dialect(dialect_p),
    columns(columns_p),
    max_line_size(max_line_size_p),
    pad_rows(pad_rows_p),
    irregular_rows(irregular_rows_p) {
  D_ASSERT(columns >= 1);
  settle_strict = error_mode && dialect.strict;
  settle_length = error_mode;
  lean_shapes = dialect.duckdb && dialect.delimiter_size == 1 &&
                !dialect.carry_on &&
                (dialect.new_line == NewLineIdentifier::NOT_SET ||
                 dialect.new_line == NewLineIdentifier::SINGLE_N) &&
                max_line_size >= CSV_BLOCK_BYTES;
  lean = lean_shapes && !dialect.comment && !dialect.escape_in_quotes &&
         !dialect.unquoted_escape;
  plain_lean = lean || (!dialect.duckdb && dialect.delimiter_size == 1 &&
                        !dialect.comment && !dialect.carry_on &&
                        !dialect.carriage_terms && dialect.line_break == '\n' &&
                        dialect.new_line != NewLineIdentifier::CARRY_ON &&
                        max_line_size >= CSV_BLOCK_BYTES);
  patterns.resize(columns);
  for (idx_t phase = 0; phase < columns; phase++) {
    patterns[phase] = ExpectedPattern(columns, phase);
  }
}

void RowLexer::Start(RowCursor& cursor, idx_t begin, bool settled,
                     bool check_arity) const {
  cursor = RowCursor();
  cursor.origin = begin;
  cursor.anchor = begin;
  cursor.pos = begin;
  cursor.field_start = begin;
  cursor.settled = settled || dialect.quoting == RowQuoting::NONE;
  cursor.check_arity = check_arity;
}

void RowLexer::RestartShapes(RowCursor& cursor, idx_t stop, bool quotes,
                             bool ever_quoted, idx_t empty_lines,
                             idx_t line_start, idx_t lines) const {
  const bool ever_escaped = cursor.ever_escaped;
  const bool unstrict = cursor.unstrict;
  Start(cursor, stop, true, false);
  cursor.quotes = quotes;
  cursor.ever_quoted = ever_quoted;
  cursor.ever_escaped = ever_escaped;
  cursor.unstrict = unstrict;
  cursor.empty_lines = empty_lines;
  cursor.line_start = line_start;
  cursor.lines = lines;
}

bool RowLexer::ScanQuotes(RowQuoteScan& scan, const char* data, idx_t base,
                          idx_t end, bool& end_quoted) const {
  D_ASSERT(ScansQuotes());
  const char quote = dialect.quote;
  const char delimiter = dialect.delimiter;
  D_ASSERT(!dialect.escape || dialect.escape == quote);
  auto state = scan;
  while (state.pos + CSV_BLOCK_BYTES <= end) {
    const char* block = data + (state.pos - base);
    const CsvVector vector(block);
    if (!state.after_closer && !vector.ContainsAny('\r', quote)) {
      if (!state.in_quotes) {
        state.after_delimiter = block[CSV_BLOCK_BYTES - 1] == delimiter;
        state.after_term = block[CSV_BLOCK_BYTES - 1] == '\n';
      }
      state.pos += CSV_BLOCK_BYTES;
      continue;
    }
    if (vector.ContainsAny('\r')) {
      return false;
    }
    const uint64_t line_feed = vector.Equal('\n');
    const uint64_t delimiters = vector.Equal(delimiter);
    const auto quoted =
      QuotedMasks(vector.Equal(quote), line_feed, delimiters, state.in_quotes,
                  state.after_delimiter, state.after_term);
    if (MisplacedQuotes(quoted, delimiters | line_feed, state.after_closer)) {
      return false;
    }
    state.in_quotes = (quoted.in >> (CSV_BLOCK_BYTES - 1)) & 1;
    state.after_delimiter = quoted.delims >> (CSV_BLOCK_BYTES - 1);
    state.after_term = quoted.terms >> (CSV_BLOCK_BYTES - 1);
    state.after_closer = quoted.closers >> (CSV_BLOCK_BYTES - 1);
    state.pos += CSV_BLOCK_BYTES;
  }
  scan = state;
  if (state.pos == end) {
    end_quoted = state.in_quotes;
    return true;
  }
  const idx_t size = end - state.pos;
  const uint64_t valid = irs::LowBits(size);
  const CsvVector vector = LoadBlock(data + (state.pos - base), size);
  if (vector.Equal('\r') & valid) {
    return false;
  }
  const uint64_t line_feed = vector.Equal('\n') & valid;
  const uint64_t delimiters = vector.Equal(delimiter) & valid;
  const auto quoted =
    QuotedMasks(vector.Equal(quote) & valid, line_feed, delimiters,
                state.in_quotes, state.after_delimiter, state.after_term);
  if (MisplacedQuotes(quoted, delimiters | line_feed, state.after_closer) &
      valid) {
    return false;
  }
  end_quoted = (quoted.in >> (size - 1)) & 1;
  return true;
}

bool RowLexer::Feed(RowCursor& cursor, const char* data, idx_t base, idx_t end,
                    bool last, RowFields* fields) const {
  if (fields) {
    return FeedBlocks<true>(cursor, data, base, end, last, fields);
  }
  return FeedBlocks<false>(cursor, data, base, end, last, nullptr);
}

template<bool EXTRACT, bool SHAPE>
bool RowLexer::LeanBlocks(RowCursor& cursor, const char* data, idx_t base,
                          idx_t end, uint32_t*& rows_out, uint32_t*& ends_out,
                          RowShapes* shapes) const {
  const auto& d = dialect;
  if (cursor.maybe || cursor.in_comment || cursor.escape_carry ||
      cursor.pos + CSV_BLOCK_BYTES > end ||
      (!d.duckdb && (cursor.after_cr | cursor.escaped_cr |
                     cursor.after_plain_cr | cursor.after_event))) {
    return false;
  }
  const char escape = d.escape != d.quote ? d.escape : '\0';
  const uint64_t quote_follow_bit = d.reopen ? ~uint64_t(0) : 0;
  const bool track_fields = d.strict;
  idx_t pos = cursor.pos;
  uint64_t in_quotes = cursor.in_quotes;
  uint64_t after_delimiter = cursor.after_delimiter;
  uint64_t after_term = cursor.after_term;
  uint64_t after_closer = cursor.after_closer;
  uint64_t after_opener = cursor.after_opener;
  uint64_t start_space = cursor.start_space;
  uint64_t non_ascii = cursor.non_ascii;
  uint64_t pending_flag = cursor.pending_flag;
  idx_t phase = cursor.phase;
  idx_t rows = cursor.rows;
  idx_t lines = cursor.lines;
  idx_t open_rows = cursor.open_rows;
  idx_t last_row_end = cursor.last_row_end;
  idx_t field_start = cursor.field_start;
  bool settled = cursor.settled;
  bool quotes = cursor.quotes;
  bool ever_quoted = cursor.ever_quoted;
  const bool check_arity = cursor.check_arity;
  const bool no_quoted_newline =
    cursor.quoted_newline == DConstants::INVALID_INDEX;
  const idx_t origin = cursor.origin;
  const idx_t anchor = cursor.anchor;
  const uint64_t* expected = patterns.data();
  idx_t delimiters = cursor.delimiters;
  idx_t empty_lines = cursor.empty_lines;
  idx_t line_start = cursor.line_start;
  bool trailing_empty = cursor.trailing_empty;
  const auto settles = [&](bool block_settled) {
    return block_settled || (settle_length && no_quoted_newline &&
                             pos + CSV_BLOCK_BYTES - origin > max_line_size);
  };
  const auto too_long = [&](idx_t reach, bool block_settled) {
    const idx_t prior =
      last_row_end == DConstants::INVALID_INDEX ? origin : last_row_end;
    const idx_t limit =
      last_row_end == DConstants::INVALID_INDEX && !block_settled
        ? max_line_size / 2
        : max_line_size;
    return reach - prior > limit;
  };
  while (pos + CSV_BLOCK_BYTES <= end) {
    if (SHAPE || !(in_quotes | after_closer | after_opener | pending_flag)) {
      D_ASSERT(SHAPE || (!d.comment && (!escape || !d.duckdb)));
      const bool distinct_escape =
        !d.duckdb && d.quote && d.escape && d.escape != d.quote;
      RowRunArgs args;
      args.data = data;
      args.base = base;
      args.end = end;
      args.expected = expected;
      args.columns = columns;
      args.max_line_size = max_line_size;
      args.origin = origin;
      args.anchor = anchor;
      args.delimiter = d.delimiter;
      args.quote = d.quote;
      args.stop = d.quote ? d.quote : d.backslash ? d.escape : '\r';
      args.escape = SHAPE ? (escape ? escape : '\r') : d.escape;
      args.comment = d.comment ? d.comment : '\r';
      args.duckdb = d.duckdb;
      args.settle_length = settle_length;
      args.no_quoted_newline = no_quoted_newline;
      args.check_arity = check_arity;
      args.track_fields = track_fields;
      args.merge_lines = d.merge_terms && !d.empty_lines;
      args.empty_lines = d.empty_lines;
      args.field_start_quotes = d.quoting == RowQuoting::FIELD_START;
      args.empty_space = d.empty_space;
      args.physical_lines = d.physical_lines;
      args.shapes = shapes;
      args.emit_shape = EmitShape;
      RowRunState run;
      run.pos = pos;
      run.phase = phase;
      run.rows = rows;
      run.lines = lines;
      run.open_rows = open_rows;
      run.last_row_end = last_row_end;
      run.first_row_end = cursor.first_row_end;
      run.last_term = DConstants::INVALID_INDEX;
      run.first_term = cursor.first_term;
      run.field_start = field_start;
      run.after_term = after_term;
      run.after_delimiter = after_delimiter;
      run.in_quotes = in_quotes;
      run.after_closer = after_closer;
      run.after_opener = after_opener;
      run.pending_flag = pending_flag;
      run.start_space = start_space;
      run.non_ascii = non_ascii;
      run.rows_out = rows_out;
      run.ends_out = ends_out;
      run.delimiters = delimiters;
      run.empty_lines = empty_lines;
      run.line_start = line_start;
      run.shape_stop = DConstants::INVALID_INDEX;
      run.trailing_empty = trailing_empty;
      run.settled = settled;
      run.quotes = quotes;
      run.ever_quoted = ever_quoted;
      if constexpr (SHAPE) {
        if (d.quote) {
          RunBlocks<false, false, true, false, true>(args, run);
        } else {
          RunBlocks<false, false, false, false, true>(args, run);
        }
      } else {
        const bool quotes_inline = d.quote && (d.duckdb || !distinct_escape);
        if (check_arity && track_fields && args.merge_lines &&
            !distinct_escape) {
          RunBlocks<EXTRACT, true>(quotes_inline, distinct_escape, args, run);
        } else {
          RunBlocks<EXTRACT, false>(quotes_inline, distinct_escape, args, run);
        }
      }
      pos = run.pos;
      phase = run.phase;
      rows = run.rows;
      lines = run.lines;
      open_rows = run.open_rows;
      last_row_end = run.last_row_end;
      field_start = run.field_start;
      after_term = run.after_term;
      after_delimiter = run.after_delimiter;
      in_quotes = run.in_quotes;
      after_closer = run.after_closer;
      after_opener = run.after_opener;
      pending_flag = run.pending_flag;
      start_space = run.start_space;
      non_ascii = run.non_ascii;
      rows_out = run.rows_out;
      ends_out = run.ends_out;
      delimiters = run.delimiters;
      empty_lines = run.empty_lines;
      line_start = run.line_start;
      trailing_empty = run.trailing_empty;
      settled = run.settled;
      quotes = run.quotes;
      ever_quoted = run.ever_quoted;
      if (run.shape_stop != DConstants::INVALID_INDEX) {
        RestartShapes(cursor, run.shape_stop, quotes, ever_quoted, empty_lines,
                      line_start, lines);
        return true;
      }
      cursor.first_row_end = run.first_row_end;
      if (run.first_term != cursor.first_term) {
        cursor.first_term = run.first_term;
        cursor.first_boundary = run.first_term + 1;
      }
      if (run.last_term != DConstants::INVALID_INDEX) {
        cursor.last_term = run.last_term;
        cursor.last_term_cr = false;
      }
      if (pos + CSV_BLOCK_BYTES > end) {
        break;
      }
    }
    if (!d.duckdb) {
      break;
    }
    const char* block = data + (pos - base);
    __builtin_prefetch(block + PREFETCH_BYTES);
    const CsvVector vector(block);
    if (vector.ContainsAny('\r') ||
        (d.comment && vector.ContainsAny(d.comment)) ||
        (escape && vector.ContainsAny(escape))) {
      break;
    }
    const uint64_t raw_quote = d.quote ? vector.Equal(d.quote) : 0;
    if (in_quotes && !(raw_quote | after_opener)) {
      const bool block_settled = settles(settled);
      if (too_long(pos + CSV_BLOCK_BYTES, block_settled)) {
        break;
      }
      non_ascii |= vector.HasNonAscii();
      settled = block_settled;
      ever_quoted = true;
      pos += CSV_BLOCK_BYTES;
      continue;
    }
    const uint64_t line_feed = vector.Equal('\n');
    const uint64_t delimiter = vector.Equal(d.delimiter);
    const auto quoted = QuotedMasks(raw_quote, line_feed, delimiter, in_quotes,
                                    after_delimiter, after_term);
    const uint64_t in = quoted.in;
    const uint64_t terms = quoted.terms;
    const uint64_t delims = quoted.delims;
    const uint64_t from_delims = quoted.from_delims;
    const uint64_t after_terms = quoted.after_terms;
    const uint64_t field_starts = quoted.field_starts;
    bool block_settled = settled;
    uint64_t next_closer = after_closer;
    uint64_t next_opener = after_opener;
    if (raw_quote | after_closer | after_opener) {
      const uint64_t openers = quoted.openers;
      const uint64_t closers = quoted.closers;
      const uint64_t follow = delimiter | line_feed;
      if (MisplacedQuotes(quoted, follow, after_closer)) {
        break;
      }
      if (!settled && no_quoted_newline) {
        if (line_feed & in) {
          break;
        }
        const uint64_t spaces = d.quoted_spaces ? vector.Equal(' ') : 0;
        const uint64_t broken = ((openers << 1) | after_opener) &
                                ~(follow | (raw_quote & quote_follow_bit)) &
                                ~spaces;
        block_settled = settle_strict && broken;
      }
      next_closer = closers >> (CSV_BLOCK_BYTES - 1);
      next_opener = openers >> (CSV_BLOCK_BYTES - 1);
    }
    block_settled = settles(block_settled);
    const uint64_t merged = d.merge_terms && !d.empty_lines ? after_terms : 0;
    const uint64_t row_ends = terms & ~merged;
    const uint64_t line_ends =
      d.empty_lines ? row_ends & ~after_terms : row_ends;
    const uint64_t row_starts = after_terms & ~(terms & merged);
    const uint64_t boundaries = delims | row_ends;
    idx_t next_phase = phase;
    if (check_arity && boundaries &&
        !NextPhase(expected, columns, phase, boundaries, row_ends,
                   next_phase)) {
      break;
    }
    const idx_t reach =
      line_ends ? pos + std::countr_zero(line_ends) : pos + CSV_BLOCK_BYTES;
    if (too_long(reach, block_settled)) {
      break;
    }
    uint64_t special_before = 0;
    if constexpr (SHAPE) {
      special_before = after_terms;
      if (d.quoting == RowQuoting::FIELD_START && (raw_quote | after_closer)) {
        special_before |= ((raw_quote & ~in) << 1) | after_closer;
      }
      if (d.empty_space) {
        special_before |=
          ((field_starts & vector.Equal(' ')) << 1) | start_space;
      }
    }
    non_ascii |= vector.HasNonAscii();
    settled = block_settled;
    after_closer = next_closer;
    after_opener = next_opener;
    phase = next_phase;
    start_space = (field_starts >> (CSV_BLOCK_BYTES - 1)) &
                  (block[CSV_BLOCK_BYTES - 1] == ' ');
    quotes = quotes || raw_quote;
    ever_quoted = ever_quoted || in;
    if constexpr (SHAPE) {
      if (ShapeBlockRows(
            terms, delims, after_terms, from_delims, pos, delimiters,
            empty_lines, line_start,
            [&](const RowCount& count) { return EmitShape(shapes, count); })) {
        RestartShapes(cursor, line_start, quotes, ever_quoted, empty_lines,
                      line_start, lines);
        return true;
      }
      const uint64_t last_bit = uint64_t(1) << (CSV_BLOCK_BYTES - 1);
      trailing_empty = (delims & last_bit) && ((from_delims & last_bit) ||
                                               !(special_before & last_bit));
    }
    if (track_fields) {
      const uint64_t field_bits = from_delims | row_starts;
      if (field_bits) {
        field_start = pos + 63 - std::countl_zero(field_bits);
      }
    }
    if (line_ends) {
      if (last_row_end == DConstants::INVALID_INDEX) {
        cursor.first_row_end = reach;
      }
      last_row_end = pos + 63 - std::countl_zero(line_ends);
    }
    rows += std::popcount(row_ends);
    if (terms) {
      cursor.last_term = pos + 63 - std::countl_zero(terms);
      cursor.last_term_cr = false;
      if (cursor.first_term == DConstants::INVALID_INDEX) {
        cursor.first_term = pos + std::countr_zero(terms);
        cursor.first_boundary = cursor.first_term + 1;
      }
    }
    if constexpr (!SHAPE) {
      lines += std::popcount(terms);
    }
    if constexpr (EXTRACT) {
      const uint32_t offset = static_cast<uint32_t>(pos - anchor);
      rows_out = WritePositions<4>(row_starts, offset, rows_out);
      uint32_t* block_ends = ends_out;
      ends_out = WritePositions<8>(boundaries, offset, ends_out);
      if (raw_quote | pending_flag) {
        FlagFields(raw_quote, boundaries, pending_flag, block_ends);
      }
      open_rows += std::popcount(row_starts);
      open_rows -= std::popcount(row_ends);
    }
    in_quotes = (in >> (CSV_BLOCK_BYTES - 1)) & 1;
    after_delimiter = delims >> (CSV_BLOCK_BYTES - 1);
    after_term = (terms >> (CSV_BLOCK_BYTES - 1)) & 1;
    if (track_fields && (after_term | after_delimiter)) {
      field_start = pos + CSV_BLOCK_BYTES;
    }
    pos += CSV_BLOCK_BYTES;
  }
  if (pos == cursor.pos) {
    return false;
  }
  if constexpr (SHAPE) {
    cursor.delimiters = delimiters;
    cursor.empty_lines = empty_lines;
    cursor.line_start = line_start;
    cursor.trailing_empty = trailing_empty;
    cursor.reopen_last = false;
  }
  cursor.pos = pos;
  cursor.in_quotes = in_quotes;
  cursor.after_delimiter = after_delimiter;
  cursor.after_term = after_term;
  cursor.after_closer = after_closer;
  cursor.after_opener = after_opener;
  cursor.start_space = start_space;
  cursor.non_ascii = non_ascii;
  cursor.pending_flag = pending_flag;
  cursor.phase = phase;
  cursor.rows = rows;
  cursor.lines = lines;
  cursor.open_rows = open_rows;
  cursor.last_row_end = last_row_end;
  cursor.field_start = field_start;
  cursor.settled = settled;
  cursor.quotes = quotes;
  cursor.ever_quoted = ever_quoted;
  cursor.after_cr = 0;
  cursor.delimiter_tail = 0;
  cursor.partial_tail = 0;
  cursor.partial_before_last = 0;
  cursor.after_partial = 0;
  cursor.after_event = 0;
  cursor.in_comment = 0;
  return false;
}

template<bool EXTRACT, bool SHAPE>
bool RowLexer::FeedBlocks(RowCursor& cursor, const char* data, idx_t base,
                          idx_t end, bool last, RowFields* fields,
                          RowShapes* shapes) const {
  const auto& d = dialect;
  if (!cursor.ok) {
    return false;
  }
  const bool field_start_quotes = d.quoting == RowQuoting::FIELD_START;
  const bool escapes = d.backslash || d.escape_in_quotes || d.unquoted_escape;
  const bool maybe_quotes = field_start_quotes && !d.strict && d.escape == '\0';
  const bool strict_quotes = field_start_quotes && d.strict;
  const bool strict_lines =
    d.duckdb && d.strict && d.new_line != NewLineIdentifier::NOT_SET;
  const bool alike_lines =
    EXTRACT && !d.duckdb && d.new_line != NewLineIdentifier::NOT_SET;
  const bool track_fields = d.comment || (d.duckdb && d.strict);
  const bool count_errors = !EXTRACT && cursor.check_arity;
  const uint64_t quote_follow_bit = d.reopen ? ~uint64_t(0) : 0;
  auto c = cursor;
  uint32_t* rows_out = nullptr;
  uint32_t* ends_out = nullptr;
  if constexpr (EXTRACT) {
    fields->Reserve(end - c.pos + CSV_BLOCK_BYTES + 1);
    rows_out = fields->rows + fields->row_count;
    ends_out = fields->ends + fields->end_count;
  }
  auto fail = [&] {
    c.ok = false;
    if constexpr (EXTRACT) {
      fields->row_count = static_cast<idx_t>(rows_out - fields->rows);
      fields->end_count = static_cast<idx_t>(ends_out - fields->ends);
    }
    cursor = c;
    return false;
  };
  const idx_t delimiter_size = d.delimiter_size;
  const char delimiter_byte = d.delimiter;
  const char escape_byte = escapes ? d.escape : '\n';
  const char quote_byte = d.quote ? d.quote : '\n';
  const char comment_byte = d.comment ? d.comment : '\n';
  const auto plain = [&](const CsvVector& vector) {
    if (c.escape_carry | c.maybe | c.in_comment | c.after_delimiter |
        c.after_term | c.after_cr | c.escaped_cr | c.after_plain_cr |
        c.after_closer | c.after_opener | c.start_space | c.delimiter_tail |
        c.partial_tail | c.after_partial | c.after_event) {
      return false;
    }
    return !(c.in_quotes
               ? vector.ContainsAny(quote_byte, escape_byte, '\n', '\r')
               : vector.ContainsAny(delimiter_byte, '\n', '\r', escape_byte,
                                    quote_byte, comment_byte));
  };
  char lookahead[CSV_BLOCK_BYTES];
  while (c.pos < end) {
    if (SHAPE ? lean_shapes && !shapes->skip : plain_lean) {
      if (LeanBlocks<EXTRACT, SHAPE>(c, data, base, end, rows_out, ends_out,
                                     shapes)) {
        cursor = c;
        return true;
      }
      if (c.pos >= end) {
        break;
      }
    }
    const idx_t size = std::min<idx_t>(CSV_BLOCK_BYTES, end - c.pos);
    if (size < CSV_BLOCK_BYTES && !last) {
      break;
    }
    if (delimiter_size > 1 && !last &&
        c.pos + CSV_BLOCK_BYTES + delimiter_size - 1 > end) {
      break;
    }
    const char* block = data + (c.pos - base);
    __builtin_prefetch(block + PREFETCH_BYTES);
    const uint64_t valid = irs::LowBits(size);
    const uint64_t last_bit = uint64_t(1) << (size - 1);
    const CsvVector vector = LoadBlock(block, size);
    c.non_ascii |= vector.NonAscii() & valid;
    if (size == CSV_BLOCK_BYTES && plain(vector)) {
      const bool settled =
        c.settled ||
        (settle_length && c.quoted_newline == DConstants::INVALID_INDEX &&
         c.pos + CSV_BLOCK_BYTES - c.origin > max_line_size);
      const idx_t prior =
        c.last_row_end == DConstants::INVALID_INDEX ? c.origin : c.last_row_end;
      const idx_t limit =
        c.last_row_end == DConstants::INVALID_INDEX && !settled
          ? max_line_size / 2
          : max_line_size;
      const bool too_long = c.pos + CSV_BLOCK_BYTES - prior > limit;
      if (!too_long || (settled && !count_errors)) {
        c.settled = settled;
        c.long_rows = c.long_rows || too_long;
        c.ever_quoted = c.ever_quoted || (d.duckdb && c.in_quotes);
        c.first_term_cr = false;
        c.partial_before_last = 0;
        if (track_fields && c.field_blank) {
          c.field_blank = vector.Equal(' ') == ~uint64_t(0);
        }
        if constexpr (SHAPE) {
          c.trailing_empty = false;
          c.reopen_last = false;
        }
        c.pos += CSV_BLOCK_BYTES;
        continue;
      }
    }
    const uint64_t escaped_cr_in = c.escaped_cr;
    const uint64_t delimiter_first = vector.Equal(d.delimiter) & valid;
    uint64_t delimiter = delimiter_first;
    uint64_t partial_starts[3] = {};
    if (delimiter_size > 1) {
      memset(lookahead, 0, sizeof(lookahead));
      idx_t ahead = 0;
      if (size == CSV_BLOCK_BYTES) {
        ahead =
          std::min<idx_t>(delimiter_size - 1, end - (c.pos + CSV_BLOCK_BYTES));
        memcpy(lookahead, block + CSV_BLOCK_BYTES, ahead);
      }
      const CsvVector next(lookahead);
      const auto match_tail = [&](uint64_t here_valid, uint64_t next_valid) {
        for (idx_t i = 1; i < delimiter_size; i++) {
          const char byte = d.delimiter_tail[i - 1];
          const uint64_t longer =
            delimiter &
            (((vector.Equal(byte) & here_valid) >> i) |
             ((next.Equal(byte) & next_valid) << (CSV_BLOCK_BYTES - i)));
          partial_starts[i - 1] = delimiter & ~longer & valid;
          delimiter = longer;
        }
      };
      if (ahead == delimiter_size - 1) {
        match_tail(~uint64_t(0), ~uint64_t(0));
      } else {
        match_tail(valid, irs::LowBits(ahead));
      }
      delimiter &= valid;
    }
    const uint64_t line_feed = vector.Equal('\n') & valid;
    const uint64_t carriage_return = vector.Equal('\r') & valid;
    const uint64_t newline_bits = line_feed | carriage_return;
    const uint64_t term_bits = d.carriage_terms       ? newline_bits
                               : d.line_break == '\n' ? line_feed
                                                      : carriage_return;
    const uint64_t escape_bits = escapes ? vector.Equal(d.escape) & valid : 0;
    const uint64_t raw_quote = d.quote ? vector.Equal(d.quote) & valid : 0;
    const uint64_t comment_bits =
      d.comment ? vector.Equal(d.comment) & valid : 0;
    const uint64_t raw_spaces =
      d.duckdb || d.comment ? vector.Equal(' ') & valid : 0;
    const uint64_t spaces = d.quoted_spaces ? raw_spaces : 0;
    uint64_t drop_q = 0;
    uint64_t drop_e = 0;
    uint64_t drop_d = 0;
    uint64_t drop_t = 0;
    uint64_t drop_c = 0;
    uint64_t opens = 0;
    uint64_t events = 0;
    uint64_t next_maybe = 0;
    uint64_t maybe_stops = 0;
    const auto resolve_maybe = [&](uint64_t at) {
      const uint64_t rest = valid & AtOrAbove(at);
      const uint64_t others = rest & ~raw_quote;
      if (!others) {
        drop_q |= raw_quote & rest;
        next_maybe = 1;
        return;
      }
      const uint64_t stop = Lowest(others);
      drop_q |= raw_quote & rest & (stop - 1);
      if (stop & (delimiter_first | newline_bits)) {
        maybe_stops |= stop;
      } else {
        opens |= stop;
      }
    };
    if (c.maybe) {
      resolve_maybe(1);
    }
    uint64_t escape_carry;
    uint64_t escaped;
    uint64_t quote;
    uint64_t in;
    uint64_t region;
    uint64_t comment_starts;
    uint64_t hidden;
    uint64_t terms;
    uint64_t delims;
    uint64_t delimiter_tail;
    uint64_t partial;
    uint64_t partial_tail;
    uint64_t from_delims;
    uint64_t field_starts;
    uint64_t space_starts;
    uint64_t openers;
    uint64_t closers;
    uint64_t uq_skip;
    uint64_t uq_before;
    uint64_t uq_landing;
    while (true) {
      escape_carry = c.escape_carry;
      const uint64_t active_escapes = escape_bits & ~drop_e;
      escaped = escapes ? CsvFindEscaped(active_escapes, escape_carry) : 0;
      if (escapes && size < CSV_BLOCK_BYTES) {
        escape_carry = ((active_escapes & ~escaped) >> (size - 1)) & 1;
      }
      if (d.carry_on && d.unquoted_escape) {
        escaped |=
          (((escaped & carriage_return) << 1) | c.escaped_cr) & line_feed;
      }
      quote = raw_quote & ~drop_q & ~escaped;
      const uint64_t toggles = quote ^ opens;
      in = ((toggles ? irs::simd::PrefixXor(toggles) : 0) ^
            CsvSpread(c.in_quotes)) &
           valid;
      region = 0;
      comment_starts = 0;
      if (comment_bits | c.in_comment) {
        if (c.in_comment) {
          const uint64_t stop = Lowest(term_bits);
          region = stop ? stop - 1 : valid;
        }
        for (uint64_t pending =
               comment_bits & ~drop_c & ~in & ~escaped & ~region;
             pending; pending &= ~region) {
          const uint64_t start = Lowest(pending);
          const uint64_t stop = Lowest(term_bits & Above(start));
          region |= stop ? stop - start : valid & AtOrAbove(start);
          comment_starts |= start;
        }
      }
      hidden = in | escaped | region;
      terms = term_bits & ~hidden & ~drop_t;
      delims = delimiter & ~hidden & ~drop_d;
      delimiter_tail = 0;
      if (delimiter_size > 1 && !d.distinct_delimiter) {
        uint64_t covered = c.delimiter_tail;
        for (idx_t i = 1; i < delimiter_size; i++) {
          covered |= delims << i;
        }
        if (delims & covered) {
          uint64_t kept = 0;
          covered = c.delimiter_tail;
          for (uint64_t rest = delims; rest; rest &= rest - 1) {
            const uint64_t bit = Lowest(rest);
            if (bit & covered) {
              continue;
            }
            kept |= bit;
            for (idx_t i = 1; i < delimiter_size; i++) {
              covered |= bit << i;
            }
          }
          delims = kept;
        }
        for (idx_t i = 1; i < delimiter_size; i++) {
          delimiter_tail |= delims >> (CSV_BLOCK_BYTES - i);
        }
      }
      const uint64_t lone_next =
        d.duckdb && d.carry_on
          ? (((carriage_return & terms) << 1) | c.after_cr) & ~line_feed & valid
          : 0;
      partial = 0;
      partial_tail = 0;
      if (delimiter_size > 1 && d.duckdb) {
        uint64_t covered = c.delimiter_tail;
        for (idx_t i = 0; i < delimiter_size; i++) {
          covered |= delims << i;
        }
        partial = c.partial_tail;
        const uint64_t start_ok =
          ~in & ~escaped & ~region & ~covered & ~lone_next;
        for (idx_t i = 1; i < delimiter_size; i++) {
          const uint64_t starts = partial_starts[i - 1] & start_ok;
          for (idx_t j = 0; j < i; j++) {
            partial |= starts << j;
            partial_tail |= j ? starts >> (CSV_BLOCK_BYTES - j) : 0;
          }
        }
        partial &= valid;
      }
      const uint64_t after_partial = (partial << 1) | c.after_partial;
      from_delims = ((delims << delimiter_size) | c.after_delimiter) & valid;
      field_starts = from_delims | (((terms << 1) | c.after_term) & valid);
      space_starts =
        d.empty_space
          ? (((field_starts & raw_spaces) << 1) | c.start_space) & valid
          : 0;
      openers = quote & in;
      closers = quote & ~in;
      uq_skip = 0;
      uq_before = 0;
      uq_landing = 0;
      if (field_start_quotes && (quote | c.after_closer)) {
        uq_skip = d.strict ? spaces
                           : valid & ~(delimiter_first | newline_bits |
                                       raw_quote | comment_bits);
        const uint64_t uq_starts = ((closers << 1) | c.after_closer) & valid;
        const uint64_t uq_runs = (uq_starts & uq_skip) + uq_skip;
        uq_landing = ((uq_starts & ~uq_skip) | (uq_runs & ~uq_skip)) & valid;
        uq_before = (uq_skip & ~uq_runs) | uq_landing;
      }
      uint64_t violation = 0;
      int kind = 0;
      const auto consider = [&](uint64_t bits, int candidate) {
        bits &= valid;
        if (bits && (!violation || Lowest(bits) < violation)) {
          violation = Lowest(bits);
          kind = candidate;
        }
      };
      if (escapes && (!d.backslash || region)) {
        const uint64_t escapers = active_escapes & ~escaped;
        consider(escapers & (d.backslash ? region
                             : d.escape_in_quotes
                               ? ~in
                               : (uq_before | region | (after_partial & ~in))),
                 1);
      }
      if (region) {
        consider(quote & region, 2);
        consider(comment_starts & after_partial, 8);
      }
      if (field_start_quotes) {
        consider(openers & ~(field_starts | space_starts | uq_landing), 2);
        if (strict_quotes) {
          const uint64_t follows = delimiter_first | newline_bits |
                                   comment_bits |
                                   (raw_quote & quote_follow_bit);
          consider(uq_landing & ~follows & ~events, 3);
        } else if (maybe_quotes) {
          consider(uq_landing & quote, 4);
        }
      }
      if (strict_lines) {
        uint64_t wrong = line_feed;
        if (d.carry_on) {
          wrong = line_feed & ~(((carriage_return & terms) << 1) | c.after_cr);
        } else if (d.new_line == NewLineIdentifier::SINGLE_N) {
          wrong = carriage_return;
        }
        const uint64_t before_ok = from_delims | space_starts | (region << 1) |
                                   c.in_comment | after_partial |
                                   (c.file_start && c.pos == c.origin ? 1 : 0);
        consider(wrong & ~hidden & ~drop_t & ~before_ok & ~events, 5);
      }
      if (lone_next) {
        if (d.strict) {
          const uint64_t fine =
            raw_quote | comment_bits | (d.empty_space ? raw_spaces : 0);
          consider(lone_next & ~fine & ~events, 6);
        } else {
          consider(lone_next & delims, 7);
        }
      }
      if (!violation) {
        break;
      }
      if (!c.settled ||
          (count_errors && (kind == 3 || kind == 5 || kind == 6))) {
        return fail();
      }
      switch (kind) {
        case 1:
          drop_e |= violation;
          break;
        case 2:
          drop_q |= violation;
          break;
        case 3: {
          events |= violation;
          const uint64_t stop = Lowest(
            (delimiter | newline_bits | comment_bits) & Above(violation));
          drop_q |= raw_quote &
                    (stop ? stop - violation : valid & AtOrAbove(violation));
          break;
        }
        case 4:
          resolve_maybe(violation);
          break;
        case 5:
          events |= violation;
          drop_t |= violation;
          break;
        case 6:
          events |= violation;
          drop_t |= violation & carriage_return;
          drop_d |= violation & delims;
          break;
        case 7:
          drop_d |= violation;
          break;
        default:
          drop_c |= violation;
          break;
      }
    }
    c.escape_carry = escape_carry;
    if (d.carry_on && d.unquoted_escape) {
      c.escaped_cr = ((escaped & carriage_return) >> (size - 1)) & 1;
    }
    c.maybe = next_maybe;
    const uint64_t comment_ends = terms & ((region << 1) | c.in_comment);
    c.in_comment = (region >> (size - 1)) & 1;
    const uint64_t carriage = carriage_return & terms;
    const uint64_t feeds = line_feed & terms;
    if (d.escape_in_quotes || d.unquoted_escape) {
      c.doubled = c.doubled || (escape_bits & ~drop_e & in) != 0;
    }
    if (field_start_quotes && (quote | c.after_closer | c.after_opener)) {
      const uint64_t ends_field = delimiter | line_feed | carriage_return;
      const uint64_t follow = ends_field | (quote & quote_follow_bit);
      c.doubled = c.doubled || (uq_landing & quote) != 0 ||
                  (d.escape != '\0' && (uq_before & uq_skip) != 0);
      if (!c.settled && c.quoted_newline == DConstants::INVALID_INDEX) {
        const uint64_t quoted_newlines =
          (line_feed | carriage_return) & in & valid;
        const idx_t limit = quoted_newlines
                              ? c.pos + std::countr_zero(quoted_newlines)
                              : std::numeric_limits<idx_t>::max();
        const uint64_t broken =
          ((openers << 1) | c.after_opener) & ~follow & ~spaces & valid;
        if (settle_strict && broken &&
            c.pos + std::countr_zero(broken) < limit) {
          c.settled = true;
        } else if (quoted_newlines) {
          if (settle_length && limit - c.origin >= max_line_size) {
            c.settled = true;
          } else {
            c.quoted_newline = limit;
          }
        }
      }
      c.after_closer = ((closers | (uq_before & uq_skip)) >> (size - 1)) & 1;
      c.after_opener = (openers >> (size - 1)) & 1;
    }
    c.start_space = ((field_starts & raw_spaces) >> (size - 1)) & 1;
    c.quotes = c.quotes || raw_quote != 0;
    if (!c.settled && settle_length &&
        c.quoted_newline == DConstants::INVALID_INDEX &&
        c.pos + size - c.origin > max_line_size) {
      c.settled = true;
    }
    const uint64_t after_terms = (terms << 1) | c.after_term;
    uint64_t merged = 0;
    if (d.merge_terms) {
      merged = !d.empty_lines ? after_terms
               : d.carry_on   ? (carriage << 1) | c.after_cr
                              : 0;
    }
    uint64_t row_ends = terms & ~merged & ~comment_ends;
    const uint64_t line_ends =
      (d.empty_lines ? row_ends & ~after_terms : row_ends) | comment_ends;
    uint64_t row_starts = after_terms & ~(terms & merged) & ~region & valid;
    const idx_t events_from = EXTRACT ? fields->events.size() : 0;
    const idx_t rows_before =
      EXTRACT ? static_cast<idx_t>(rows_out - fields->rows) : 0;
    uint64_t wrong_lines = 0;
    bool lone_cr_before = false;
    if (alike_lines) {
      const uint64_t plain_cr = carriage_return & ~hidden;
      const uint64_t plain_lf = line_feed & ~hidden & ~comment_ends;
      if (d.new_line == NewLineIdentifier::SINGLE_N) {
        wrong_lines = plain_cr;
      } else if (d.new_line == NewLineIdentifier::SINGLE_R) {
        wrong_lines = plain_lf;
      } else {
        lone_cr_before = c.after_plain_cr && !(plain_lf & 1);
        wrong_lines = (plain_lf & ~((plain_cr << 1) | c.after_plain_cr)) |
                      (plain_cr & ~(plain_lf >> 1) & ~last_bit) |
                      uint64_t(lone_cr_before);
      }
    }
    if (EXTRACT && (events | wrong_lines)) {
      for (uint64_t pending = events | wrong_lines; pending;
           pending &= pending - 1) {
        const uint64_t at = Lowest(pending);
        const uint64_t upto = (at - 1) | at;
        const uint64_t row_bits = row_starts & upto;
        const idx_t row = rows_before + std::popcount(row_bits);
        D_ASSERT(row > 0);
        const idx_t column =
          row_bits
            ? std::popcount(delims & (at - 1) & AtOrAbove(Highest(row_bits)))
            : c.phase + std::popcount(delims & (at - 1));
        idx_t position;
        char line_end = '\0';
        if (at & wrong_lines) {
          const bool before = at == 1 && lone_cr_before;
          position = before ? c.pos - 1 : c.pos + std::countr_zero(at);
          line_end = before || (carriage_return & at) ? '\r' : '\n';
        } else {
          const uint64_t field_bits = (from_delims | row_starts) & upto;
          position = field_bits ? c.pos + std::countr_zero(Highest(field_bits))
                                : c.field_start;
        }
        fields->events.push_back({static_cast<uint32_t>(row - 1 + fields->base),
                                  static_cast<uint32_t>(column),
                                  static_cast<uint32_t>(position - c.anchor),
                                  line_end});
      }
    }
    const uint64_t first_event = SHAPE && !shapes->skip ? Lowest(events) : 0;
    const uint64_t before_event = first_event ? first_event - 1 : valid;
    if constexpr (SHAPE) {
      if (d.quoting == RowQuoting::ANYWHERE) {
        c.ever_quoted = c.ever_quoted || (openers & field_starts) != 0;
        c.ever_escaped =
          c.ever_escaped ||
          (d.escape == d.quote &&
           (((closers << 1) | c.after_closer) & openers) != 0) ||
          (d.escape_in_quotes && (escaped & in & raw_quote) != 0);
        c.after_closer = (closers >> (size - 1)) & 1;
      }
    }
    if (d.duckdb) {
      c.ever_quoted = c.ever_quoted || (in & before_event) != 0;
      if (d.escape != '\0') {
        c.ever_escaped =
          c.ever_escaped || (uq_landing & quote & before_event) != 0 ||
          (escaped & in & before_event & (d.strict ? raw_quote : valid)) != 0;
      }
      if (d.unquoted_escape) {
        c.unstrict = c.unstrict || (escape_bits & ~drop_e & ~escaped & ~in &
                                    before_event) != 0;
      }
    }
    if constexpr (SHAPE) {
      const bool skip = shapes->skip;
      const uint64_t escaped_returns =
        d.carry_on ? ((escaped & carriage_return & ~in) << 1) | escaped_cr_in
                   : uint64_t(0);
      uint64_t line_comments =
        after_terms | space_starts | uq_before | escaped_returns;
      if (skip) {
        line_comments |=
          from_delims | (((events << 1) | c.after_event) & valid);
      }
      uint64_t from = valid;
      for (uint64_t todo = (terms | comment_starts) & before_event; todo;
           todo &= todo - 1) {
        const uint64_t bit = Lowest(todo);
        const idx_t at = std::countr_zero(bit);
        const uint64_t span = from & (bit - 1);
        if (bit & comment_starts) {
          c.delimiters += std::popcount(delims & span);
          from = AtOrAbove(bit);
          c.comment = true;
          c.comment_line = (line_comments & bit) != 0;
          continue;
        }
        from = Above(bit);
        const bool after_carriage =
          d.carry_on && (((carriage << 1) | c.after_cr) & bit);
        if (skip && !(after_carriage && (line_feed & bit))) {
          c.lines++;
        }
        if (after_terms & bit) {
          if (after_carriage) {
            continue;
          }
          c.empty_lines++;
          c.line_start = c.pos + at + 1;
          if (!skip) {
            continue;
          }
          ShapeRow(c, c.pos + at, 0, shapes->rows);
        } else {
          c.delimiters += std::popcount(delims & span);
          uint8_t flags = 0;
          if (c.comment) {
            flags = c.comment_line ? ROW_COUNT_COMMENT : ROW_COUNT_MID_COMMENT;
          } else if (from_delims & bit) {
            flags = ROW_COUNT_EMPTY_LAST;
          }
          if (skip && c.comment && c.comment_line) {
            c.comment = false;
            c.comment_line = false;
            c.delimiters = 0;
            c.line_start = c.pos + at + 1;
            continue;
          }
          ShapeRow(c, c.pos + at, flags, shapes->rows);
        }
        if (shapes->rows.size() >= shapes->limit) {
          const bool carriage_end = (carriage & bit) != 0;
          RestartShapes(c, c.pos + at + 1, c.quotes, c.ever_quoted,
                        c.empty_lines, c.line_start, c.lines);
          c.after_cr = carriage_end;
          cursor = c;
          return true;
        }
      }
      if (first_event) {
        c.invalid = true;
        cursor = c;
        return true;
      }
      c.delimiters += std::popcount(delims & from & valid);
      const uint64_t special_before =
        after_terms | uq_before | space_starts | maybe_stops | escaped_returns;
      c.trailing_empty =
        delimiter_size == 1 && (delims & last_bit) &&
        ((from_delims & last_bit) || !(special_before & last_bit));
      c.reopen_last = (uq_landing & quote & last_bit) != 0;
    }
    const uint64_t mid_comments = SHAPE ? 0 : comment_starts & ~after_terms;
    if (mid_comments) {
      uint64_t dropped = 0;
      const uint64_t all_starts = row_starts;
      idx_t dropped_rows = 0;
      for (uint64_t pending = mid_comments; pending; pending &= pending - 1) {
        const uint64_t start = Lowest(pending);
        const uint64_t below = start - 1;
        const uint64_t row_bits = row_starts & below;
        const uint64_t field_bits =
          (from_delims | row_starts) & (below | start);
        const idx_t phase =
          row_bits
            ? std::popcount(delims & below & AtOrAbove(Highest(row_bits)))
            : c.phase + std::popcount(delims & below);
        const bool empty = (field_bits & start) != 0;
        const uint64_t field =
          field_bits ? below & AtOrAbove(Highest(field_bits)) : below;
        const bool blank = !empty && (d.duckdb || phase == 0) &&
                           !(field & ~raw_spaces) &&
                           (field_bits || c.field_blank);
        if (!blank) {
          if (!empty || phase > 0) {
            row_ends |= start;
          }
          continue;
        }
        idx_t row_index =
          rows_before + std::popcount(all_starts & below) - dropped_rows;
        if (row_bits) {
          const uint64_t row_start = Highest(row_bits);
          dropped |= below & AtOrAbove(row_start);
          row_starts &= ~row_start;
        } else {
          dropped |= below;
          if constexpr (EXTRACT) {
            rows_out--;
            ends_out -= std::min(c.phase, columns);
            fields->extras.resize(fields->extras.size() - fields->open_extras);
            fields->open_extras = 0;
            c.open_rows--;
          }
          c.phase = 0;
        }
        row_index--;
        dropped_rows++;
        if constexpr (EXTRACT) {
          for (idx_t i = events_from; i < fields->events.size(); i++) {
            if (fields->events[i].row > row_index + fields->base) {
              fields->events[i].row--;
            }
          }
        }
      }
      delims &= ~dropped;
    }
    if (track_fields) {
      const uint64_t field_bits = (from_delims | row_starts) & valid;
      if (field_bits) {
        const uint64_t top = Highest(field_bits);
        c.field_start = c.pos + std::countr_zero(top);
        c.field_blank = !(valid & AtOrAbove(top) & ~raw_spaces);
      } else {
        c.field_blank = c.field_blank && !(valid & ~raw_spaces);
      }
    }
    const uint64_t boundaries = delims | row_ends;
    idx_t pad_count = 0;
    idx_t pad_total = 0;
    uint8_t pad_at[CSV_BLOCK_BYTES];
    uint32_t pad_size[CSV_BLOCK_BYTES];
    bool irregular = false;
    uint64_t row_pattern = 0;
    if (c.check_arity && boundaries) {
      const idx_t count = std::popcount(boundaries);
      const uint64_t pattern = irs::CompressBits(row_ends, boundaries);
      if (c.phase < columns &&
          !((pattern ^ patterns[c.phase]) & BitsBelow(count))) {
        c.phase =
          pattern ? count + std::countl_zero(pattern) - 64 : c.phase + count;
      } else if (EXTRACT && irregular_rows) {
        irregular = true;
        row_pattern = pattern;
      } else if (pad_rows) {
        idx_t index = 0;
        for (uint64_t rest = pattern; rest; rest &= rest - 1) {
          const idx_t at = std::countr_zero(rest);
          c.phase += at - index;
          if (c.phase >= columns) {
            return fail();
          }
          if (c.phase + 1 < columns) {
            pad_at[pad_count] = static_cast<uint8_t>(at);
            pad_size[pad_count] = static_cast<uint32_t>(columns - 1 - c.phase);
            pad_total += pad_size[pad_count++];
          }
          c.phase = 0;
          index = at + 1;
        }
        c.phase += count - index;
        c.padded = c.padded || pad_count;
      } else {
        return fail();
      }
      if (!irregular && c.phase >= columns) {
        return fail();
      }
    } else if (d.comment && boundaries) {
      c.phase = row_ends ? std::popcount(delims & Above(Highest(row_ends)))
                         : c.phase + std::popcount(delims);
    }
    const idx_t prior =
      c.last_row_end == DConstants::INVALID_INDEX ? c.origin : c.last_row_end;
    const idx_t limit =
      c.last_row_end == DConstants::INVALID_INDEX && !c.settled
        ? max_line_size / 2
        : max_line_size;
    const idx_t reach =
      line_ends ? c.pos + std::countr_zero(line_ends) : c.pos + size;
    if (reach - prior > limit || max_line_size < CSV_BLOCK_BYTES) {
      if (!c.settled || count_errors) {
        return fail();
      }
      c.long_rows = true;
    }
    if (line_ends) {
      if (c.last_row_end == DConstants::INVALID_INDEX) {
        c.first_row_end = reach;
      }
      c.last_row_end = c.pos + 63 - std::countl_zero(line_ends);
    }
    c.rows += std::popcount(row_ends);
    if (c.first_term_cr) {
      c.first_term_cr = false;
      c.first_boundary += line_feed & 1;
    }
    if (terms) {
      const idx_t last = 63 - std::countl_zero(terms);
      c.last_term = c.pos + last;
      c.last_term_cr = (carriage_return >> last) & 1;
      if (c.first_term == DConstants::INVALID_INDEX) {
        const idx_t first = std::countr_zero(terms);
        c.first_term = c.pos + first;
        c.first_boundary = c.first_term + 1;
        if (d.carry_on && ((carriage_return >> first) & 1)) {
          if (first + 1 < size) {
            c.first_boundary += (line_feed >> (first + 1)) & 1;
          } else {
            c.first_term_cr = true;
          }
        }
      }
    }
    if constexpr (!SHAPE) {
      c.lines += std::popcount(
        d.physical_lines ? (d.line_break == '\n' ? line_feed : carriage_return)
                         : terms);
      if (d.carry_on) {
        c.lines -= std::popcount(feeds & ((carriage << 1) | c.after_cr));
      }
    }
    if constexpr (EXTRACT) {
      const uint32_t offset = static_cast<uint32_t>(c.pos - c.anchor);
      rows_out = WritePositions<0>(row_starts, offset, rows_out);
      c.open_rows += std::popcount(row_starts);
      uint32_t* block_ends = ends_out;
      if (d.strip_carriage) {
        const uint64_t plain_carriage = carriage_return & ~hidden & valid;
        const uint64_t stripped =
          row_ends & ((plain_carriage << 1) | c.after_plain_cr);
        c.after_plain_cr = (plain_carriage >> (size - 1)) & 1;
        if (stripped & 1) {
          *ends_out++ = offset - 1;
        }
        ends_out = WritePositions<0>(
          (boundaries & ~stripped) | ((stripped & ~uint64_t(1)) >> 1), offset,
          ends_out);
      } else {
        ends_out = WritePositions<0>(boundaries, offset, ends_out);
      }
      const uint64_t specials = (raw_quote | escape_bits) & ~region;
      if (specials | c.pending_flag) {
        FlagFields(specials, boundaries, c.pending_flag, block_ends);
      }
      if (irregular) {
        const idx_t first_end = static_cast<idx_t>(block_ends - fields->ends);
        const idx_t written = static_cast<idx_t>(ends_out - block_ends);
        uint32_t raw[CSV_BLOCK_BYTES + 1];
        memcpy(raw, block_ends, written * sizeof(uint32_t));
        const idx_t rows_used = static_cast<idx_t>(rows_out - fields->rows);
        const idx_t more = written * columns + (end - c.pos) + CSV_BLOCK_BYTES;
        if (!fields->Fits(rows_used, first_end, more)) {
          fields->row_count = rows_used;
          fields->end_count = first_end;
          fields->Reserve(more);
          rows_out = fields->rows + rows_used;
        }
        uint32_t* out = fields->ends + first_end;
        for (idx_t i = 0; i < written; i++) {
          if ((row_pattern >> i) & 1) {
            EndRow(c, *fields, raw[i], rows_used, out);
            continue;
          }
          if (c.phase < columns) {
            *out++ = raw[i];
          } else if (d.strict) {
            fields->extras.push_back(raw[i]);
            fields->open_extras++;
          }
          c.phase++;
        }
        ends_out = out;
      } else if (pad_count) {
        const idx_t first_end = static_cast<idx_t>(block_ends - fields->ends);
        const idx_t written = static_cast<idx_t>(ends_out - block_ends);
        const idx_t rows_used = static_cast<idx_t>(rows_out - fields->rows);
        const idx_t more = pad_total + (end - c.pos) + CSV_BLOCK_BYTES;
        if (!fields->Fits(rows_used, first_end + written, more)) {
          fields->row_count = rows_used;
          fields->end_count = first_end + written;
          fields->Reserve(more);
          rows_out = fields->rows + rows_used;
        }
        uint32_t* const block_start = fields->ends + first_end;
        idx_t shift = pad_total;
        idx_t tail = written;
        for (idx_t k = pad_count; k-- > 0;) {
          const idx_t at = pad_at[k];
          memmove(block_start + at + 1 + shift, block_start + at + 1,
                  (tail - at - 1) * sizeof(uint32_t));
          shift -= pad_size[k];
          std::fill_n(block_start + at + 1 + shift, pad_size[k],
                      block_start[at] | ROW_FIELD_FLAG);
          tail = at + 1;
        }
        ends_out = block_start + written + pad_total;
      }
      if (!irregular) {
        c.open_rows -= std::popcount(row_ends);
      }
    }
    c.in_quotes = (in >> (size - 1)) & 1;
    c.after_delimiter =
      size < delimiter_size ? 0 : delims >> (size - delimiter_size);
    c.after_term = (terms >> (size - 1)) & 1;
    c.after_cr = (carriage >> (size - 1)) & 1;
    c.delimiter_tail = delimiter_tail;
    c.partial_tail = partial_tail;
    c.partial_before_last =
      size > 1 ? (partial >> (size - 2)) & 1 : c.after_partial;
    c.after_partial = (partial >> (size - 1)) & 1;
    c.after_event = (events >> (size - 1)) & 1;
    if (track_fields && (c.after_term | c.after_delimiter)) {
      c.field_start =
        c.pos + size + (c.after_term ? 0 : std::countr_zero(c.after_delimiter));
      c.field_blank = true;
    }
    c.pos += size;
  }
  if constexpr (EXTRACT) {
    fields->row_count = static_cast<idx_t>(rows_out - fields->rows);
    fields->end_count = static_cast<idx_t>(ends_out - fields->ends);
  }
  cursor = c;
  return true;
}

void RowLexer::EndRow(RowCursor& c, RowFields& fields, uint32_t entry,
                      idx_t rows_written, uint32_t*& out) const {
  const auto row =
    static_cast<uint32_t>(rows_written - c.open_rows + fields.base);
  c.open_rows--;
  const idx_t field_count = c.phase + 1;
  c.phase = 0;
  if (field_count == columns) {
    *out++ = entry;
    return;
  }
  if (field_count < columns) {
    *out++ = entry;
    std::fill_n(out, columns - field_count, entry | ROW_FIELD_FLAG);
    out += columns - field_count;
    c.padded = true;
    if (!pad_rows) {
      fields.anomalies.push_back(
        {row, static_cast<uint32_t>(field_count), entry & ROW_FIELD_MASK, 0});
    }
    return;
  }
  if (!dialect.strict) {
    c.extras_dropped = true;
    return;
  }
  const auto first_extra =
    static_cast<uint32_t>(fields.extras.size() - fields.open_extras);
  fields.extras.push_back(entry);
  fields.open_extras = 0;
  fields.anomalies.push_back({row, static_cast<uint32_t>(field_count),
                              entry & ROW_FIELD_MASK, first_extra});
}

bool RowLexer::Finish(RowCursor& cursor, const char* data, idx_t base,
                      idx_t end, bool eof, RowFields* fields,
                      CSVState origin_state, CsvRangeEntry& entry) const {
  auto& c = cursor;
  if (!c.ok || c.pos != end) {
    c.ok = false;
    return false;
  }
  const bool ends_with_term =
    end > c.origin && c.last_term == end - 1 && !c.in_quotes;
  entry = CsvRangeEntry();
  entry.computed = true;
  entry.end.states[0] = origin_state;
  entry.end.states[1] = origin_state;
  if (c.in_quotes) {
    entry.end.states[1] = CSVState::QUOTED;
  } else if (ends_with_term) {
    const bool carriage_end = dialect.carry_on && c.last_term_cr;
    entry.end.states[1] =
      carriage_end ? CSVState::CARRIAGE_RETURN : CSVState::RECORD_SEPARATOR;
  } else if (end != c.origin) {
    entry.end.states[1] = CSVState::STANDARD;
  }
  if (c.last_term != DConstants::INVALID_INDEX) {
    entry.end.last_position = c.last_term + 1;
  }
  entry.end.line_end = c.last_row_end;
  if (c.first_term != DConstants::INVALID_INDEX) {
    entry.first_boundary = c.first_boundary;
    entry.boundary.states[1] = CSVState::RECORD_SEPARATOR;
    entry.boundary.last_position = entry.first_boundary;
  }
  if (!eof) {
    return true;
  }
  bool unfinished = false;
  bool open_escape = false;
  if (!dialect.duckdb) {
    open_escape = dialect.backslash && c.escape_carry;
    c.escape_carry = 0;
    unfinished = c.in_quotes != 0;
  } else if (c.in_quotes && !c.escape_carry) {
    if (!dialect.strict) {
      c.unstrict = true;
      c.open_quote = true;
    } else if (fields || !c.check_arity) {
      unfinished = true;
    } else {
      c.ok = false;
      return false;
    }
  }
  if (!ends_with_term) {
    if (end != c.origin) {
      const idx_t limit =
        c.last_row_end == DConstants::INVALID_INDEX && !c.settled
          ? max_line_size / 2
          : max_line_size;
      const idx_t prior =
        c.last_row_end == DConstants::INVALID_INDEX ? c.origin : c.last_row_end;
      const bool row = !c.in_comment;
      const bool irregular = row && fields && c.check_arity && irregular_rows;
      if (row && c.check_arity && !pad_rows && !irregular &&
          c.phase != columns - 1 && !unfinished) {
        c.ok = false;
        return false;
      }
      if (end - prior > limit) {
        D_ASSERT(c.settled && (fields || !c.check_arity));
        c.long_rows = true;
      }
      bool event = unfinished;
      if (!unfinished && row && dialect.duckdb && dialect.strict &&
          dialect.quote && c.partial_before_last && c.field_start >= base &&
          c.field_start < end) {
        const char* field = data + (c.field_start - base);
        event = field[0] == dialect.quote ||
                (dialect.empty_space && field[0] == ' ' &&
                 c.field_start + 1 < end && field[1] == dialect.quote);
        if (event && !fields && c.check_arity) {
          c.ok = false;
          return false;
        }
      }
      if (event && fields) {
        const idx_t position = dialect.duckdb ? c.field_start : end;
        fields->events.push_back(
          {static_cast<uint32_t>(fields->row_count - c.open_rows +
                                 fields->base),
           static_cast<uint32_t>(c.phase),
           static_cast<uint32_t>(position - c.anchor)});
      }
      if (fields && !dialect.duckdb &&
          dialect.new_line == NewLineIdentifier::CARRY_ON && c.after_plain_cr) {
        fields->events.push_back(
          {static_cast<uint32_t>(fields->row_count - c.open_rows +
                                 fields->base),
           static_cast<uint32_t>(c.phase),
           static_cast<uint32_t>(end - 1 - c.anchor), '\r'});
      }
      c.unfinished = unfinished;
      c.lines += !unfinished;
      c.unterminated = true;
      c.rows += row;
      const idx_t pads = row && c.check_arity && pad_rows && !irregular
                           ? columns - 1 - c.phase
                           : 0;
      c.padded = c.padded || pads;
      if (row && fields) {
        fields->Reserve(columns + pads);
        auto position = static_cast<uint32_t>(end - c.anchor);
        if (open_escape || (dialect.strip_carriage && c.after_plain_cr)) {
          position--;
        }
        if (c.pending_flag) {
          position |= ROW_FIELD_FLAG;
        }
        if (irregular) {
          uint32_t* out = fields->ends + fields->end_count;
          EndRow(c, *fields, position, fields->row_count, out);
          fields->end_count = static_cast<idx_t>(out - fields->ends);
        } else {
          fields->ends[fields->end_count++] = position;
          for (idx_t i = 0; i < pads; i++) {
            fields->ends[fields->end_count++] = position | ROW_FIELD_FLAG;
          }
        }
      }
    }
  } else {
    D_ASSERT(!c.check_arity || c.phase == 0);
  }
  return true;
}

idx_t RowLexer::CountLines(const char* data, idx_t base, idx_t begin,
                           idx_t end) const {
  RowCursor counter;
  Start(counter, begin, true, false);
  counter.ok = true;
  FeedBlocks<false>(counter, data, base, end, true, nullptr);
  return counter.lines;
}

void RowLexer::ShapeRow(RowCursor& cursor, idx_t end, uint8_t flags,
                        std::vector<RowCount>& rows) const {
  const idx_t stop = end == DConstants::INVALID_INDEX ? end : end + 1;
  rows.push_back({cursor.delimiters + 1, cursor.empty_lines, cursor.line_start,
                  stop, flags});
  cursor.delimiters = 0;
  cursor.comment = false;
  cursor.comment_line = false;
  if (end != DConstants::INVALID_INDEX) {
    cursor.line_start = stop;
  }
}

RowDialect RowLineBreakSearch::CarriageTerms(RowDialect dialect) {
  dialect.carriage_terms = true;
  return dialect;
}

RowLineBreakSearch::RowLineBreakSearch(RowDialect dialect,
                                       bool merge_carriage_p)
  : lexer(CarriageTerms(dialect), 1, std::numeric_limits<idx_t>::max(), false),
    merge_carriage(merge_carriage_p) {
  lexer.Start(cursor, 0, true, false);
  cursor.file_start = true;
}

bool RowLineBreakSearch::Feed(const char* data, idx_t end, bool last) {
  lexer.Feed(cursor, data, 0, end, last, nullptr);
  idx_t first = cursor.first_term;
  if (first == DConstants::INVALID_INDEX) {
    if (last) {
      return true;
    }
    auto tail = cursor;
    lexer.Feed(tail, data, 0, end, true, nullptr);
    first = tail.first_term;
    if (first == DConstants::INVALID_INDEX) {
      return false;
    }
  }
  if (data[first] == '\n') {
    kind = NewLineIdentifier::SINGLE_N;
    return true;
  }
  idx_t next = first + 1;
  while (merge_carriage && next < end && data[next] == '\r') {
    next++;
  }
  if (next == end && !last) {
    return false;
  }
  kind = next < end && data[next] == '\n' ? NewLineIdentifier::CARRY_ON
                                          : NewLineIdentifier::SINGLE_R;
  return true;
}

RowSkip::RowSkip(const RowDialect& dialect, idx_t rows_p, idx_t start_p)
  : lexer(dialect, 1, std::numeric_limits<idx_t>::max(), false),
    window_start(start_p),
    rows(rows_p) {
  lexer.Start(cursor, start_p, true, false);
  cursor.ok = true;
  cursor.file_start = true;
  if (rows == 0) {
    start = start_p;
  }
}

bool RowSkip::Feed(const char* data, idx_t base, idx_t end, bool last) {
  if (start != DConstants::INVALID_INDEX) {
    return true;
  }
  const bool direct = window.empty() && base <= window_start;
  const char* view = data;
  idx_t view_start = base;
  if (!direct) {
    const idx_t window_end = window_start + window.size();
    if (end > window_end) {
      const idx_t from = std::max(base, window_end);
      window.insert(window.end(), data + (from - base), data + (end - base));
    }
    view = window.data();
    view_start = window_start;
  }
  const idx_t available = direct ? end : window_start + window.size();
  RowShapes shapes{skipped, rows, true};
  lexer.CountRows(cursor, view, view_start, available, last, shapes);
  const auto keep_rest = [&] {
    if (direct) {
      window.assign(data + (cursor.pos - base), data + (end - base));
    } else {
      window.erase(window.begin(),
                   window.begin() +
                     static_cast<std::ptrdiff_t>(cursor.pos - window_start));
    }
    window_start = cursor.pos;
  };
  if (skipped.size() < rows) {
    keep_rest();
    return false;
  }
  const bool pair = lexer.Dialect().carry_on && cursor.after_cr;
  if (pair && cursor.pos == available && !last) {
    keep_rest();
    return false;
  }
  start = cursor.pos;
  if (pair && start < available && view[start - view_start] == '\n') {
    start++;
  }
  return true;
}

void RowLexer::CountRows(RowCursor& cursor, const char* data, idx_t base,
                         idx_t end, bool last, RowShapes& shapes) const {
  if (!cursor.invalid && shapes.rows.size() < shapes.limit) {
    FeedBlocks<false, true>(cursor, data, base, end, last, nullptr, &shapes);
  }
}

void RowLexer::FinishCount(RowCursor& cursor,
                           std::vector<RowCount>& rows) const {
  auto& c = cursor;
  if (c.invalid) {
    return;
  }
  if (c.in_quotes && !c.reopen_last && !c.escape_carry) {
    c.unterminated = true;
    return;
  }
  if (c.pos == c.origin || c.after_term) {
    return;
  }
  uint8_t flags = 0;
  if (c.comment) {
    flags = c.comment_line ? ROW_COUNT_COMMENT : ROW_COUNT_MID_COMMENT;
  } else if (c.trailing_empty) {
    flags = ROW_COUNT_EMPTY_LAST;
  }
  ShapeRow(c, DConstants::INVALID_INDEX, flags, rows);
}

}  // namespace duckdb
