////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <memory>
#include <tuple>

#include "iresearch/parallel/task_executor.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"

namespace duckdb {
namespace {

constexpr idx_t NEW_LINE_PIECE = 1 << 16;
constexpr idx_t NEW_LINE_FIRST_PIECE = 1 << 10;

void CountAll(ClientContext& context,
              std::span<const std::shared_ptr<CsvColumnCounter>> counters,
              bool parallel) {
  std::atomic<idx_t> next{0};
  const auto run = [&] {
    for (idx_t index = next++; index < counters.size(); index = next++) {
      auto& counter = *counters[index];
      try {
        counter.ParseChunk();
      } catch (...) {
        counter.failure = std::current_exception();
      }
    }
  };
  const idx_t tasks =
    parallel
      ? std::min<idx_t>(counters.size(), TaskScheduler::QueryThreads(context))
      : 1;
  if (tasks <= 1) {
    run();
    return;
  }
  TaskExecutor executor(context);
  for (idx_t task = 0; task < tasks; task++) {
    executor.ScheduleTask(run, "CsvSniffCandidateTask");
  }
  executor.WorkOnTasks();
}

void CountCandidates(ClientContext& context,
                     std::span<CsvDialectCandidate> candidates,
                     CsvCandidateBytes& bytes) {
  std::vector<std::shared_ptr<CsvColumnCounter>> shared;
  std::vector<std::unique_ptr<CsvColumnCounter>> before;
  std::vector<idx_t> shared_of(candidates.size(), DConstants::INVALID_INDEX);
  for (idx_t i = 0; i < candidates.size(); i++) {
    const auto& dialect = candidates[i].dialect;
    const auto& counter = candidates[i].counter;
    if (counter->FinishedFile()) {
      continue;
    }
    const auto index =
      NumericCast<idx_t>(absl::c_find(shared, counter) - shared.begin());
    if (index == shared.size()) {
      counter->error_handler = std::make_shared<CSVErrorHandler>(true);
      shared.push_back(counter);
      before.emplace_back();
    }
    if (!before[index] && dialect != counter->Dialect()) {
      before[index] =
        std::make_unique<CsvColumnCounter>(*counter, counter->Dialect());
    }
    shared_of[i] = index;
  }
  const bool parallel = !bytes.SmallFile();
  CountAll(context, shared, parallel);
  std::vector<std::shared_ptr<CsvColumnCounter>> alone;
  for (idx_t i = 0; i < candidates.size(); i++) {
    const auto& dialect = candidates[i].dialect;
    auto& counter = candidates[i].counter;
    if (shared_of[i] != DConstants::INVALID_INDEX &&
        dialect != counter->Dialect() &&
        (counter->failure || counter->error_handler->AnyErrors() ||
         !bytes.Covers(counter->CountedTo()) ||
         bytes.Counting(dialect) != bytes.Counting(counter->Dialect()))) {
      counter = alone.emplace_back(
        std::make_shared<CsvColumnCounter>(*before[shared_of[i]], dialect));
    }
  }
  CountAll(context, alone, parallel);
}

void Rejoin(CsvColumnCounter& counter,
            const std::shared_ptr<CSVErrorHandler>& shared) {
  if (counter.error_handler != shared) {
    shared->Absorb(*counter.error_handler);
    counter.error_handler = shared;
  }
  if (counter.failure) {
    std::rethrow_exception(counter.failure);
  }
}

}  // namespace

std::vector<std::string> DialectCandidates::GetDefaultDelimiter() {
  return {",", "|", ";", "\t"};
}

std::vector<QuoteEscapeCombination>
DialectCandidates::GetDefaultQuoteEscapeCombination() {
  return {{'\0', '\0'}, {'\"', '\0'}, {'\"', '\"'}, {'\"', '\''}, {'\"', '\\'},
          {'\'', '\0'}, {'\'', '\''}, {'\'', '\"'}, {'\'', '\\'}};
}

std::vector<char> DialectCandidates::GetDefaultComment() { return {'\0', '#'}; }

std::string DialectCandidates::Print() {
  return absl::StrCat(
    "Delimiter Candidates: ",
    absl::StrJoin(delim_candidates, ", ",
                  [](std::string* out, std::string_view delimiter) {
                    absl::StrAppend(out, "'", delimiter, "'");
                  }),
    "\nQuote/Escape Candidates: ",
    absl::StrJoin(
      quote_escape_candidates, ",",
      [](std::string* out, const QuoteEscapeCombination& candidate) {
        absl::StrAppend(
          out, "['",
          candidate.quote == '\0' ? "(no quote)"
                                  : std::string_view(&candidate.quote, 1),
          "','",
          candidate.escape == '\0' ? "(no escape)"
                                   : std::string_view(&candidate.escape, 1),
          "']");
      }),
    "\nComment Candidates: ",
    absl::StrJoin(comment_candidates, ", ",
                  [](std::string* out, const char& comment) {
                    absl::StrAppend(
                      out, "'",
                      comment == '\0' ? "\\0" : std::string_view(&comment, 1),
                      "'");
                  }),
    "\n");
}

DialectCandidates::DialectCandidates(const CSVStateMachineOptions& options) {
  // assert that quotes escapes and rules have equal size
  const auto default_delimiter = GetDefaultDelimiter();
  const auto default_comment = GetDefaultComment();
  const auto default_quote_escape = GetDefaultQuoteEscapeCombination();

  if (options.delimiter.IsSetByUser()) {
    // user provided a delimiter: use that delimiter
    delim_candidates = {options.delimiter.GetValue()};
  } else {
    // no delimiter provided: try standard/common delimiters
    delim_candidates = default_delimiter;
  }

  if (options.comment.IsSetByUser()) {
    // user provided comment character: use that as a comment
    comment_candidates = {options.comment.GetValue()};
  } else {
    // no comment provided: try standard/common comments
    comment_candidates = default_comment;
  }

  if (options.quote.IsSetByUser() && options.escape.IsSetByUser()) {
    // User set quote and escape, that's our only candidate then
    quote_escape_candidates.emplace_back(options.quote.GetValue(),
                                         options.escape.GetValue());
  } else if (options.quote.IsSetByUser()) {
    // Only quote is set, look for escape matches.
    for (auto& candidate : default_quote_escape) {
      if (candidate.quote == options.quote.GetValue()) {
        quote_escape_candidates.push_back(candidate);
      }
    }
    if (quote_escape_candidates.empty()) {
      // This is an uncommon quote
      quote_escape_candidates.emplace_back(options.quote.GetValue(),
                                           options.quote.GetValue());
      quote_escape_candidates.emplace_back(options.quote.GetValue(), '\0');
      quote_escape_candidates.emplace_back(options.quote.GetValue(), '\\');
      quote_escape_candidates.emplace_back(options.quote.GetValue(), '\"');
      quote_escape_candidates.emplace_back(options.quote.GetValue(), '\'');
    }
  } else if (options.escape.IsSetByUser()) {
    // Only Escape is set, look for quote matches
    for (auto& candidate : default_quote_escape) {
      if (candidate.escape == options.escape.GetValue()) {
        quote_escape_candidates.push_back(candidate);
      }
    }
    if (quote_escape_candidates.empty()) {
      // This is an uncommon escape
      quote_escape_candidates.emplace_back(options.escape.GetValue(),
                                           options.escape.GetValue());
      quote_escape_candidates.emplace_back('\"', options.escape.GetValue());
      quote_escape_candidates.emplace_back('\'', options.escape.GetValue());
    }
  } else {
    // Nothing is set
    quote_escape_candidates = default_quote_escape;
  }
}

std::vector<CsvDialectCandidate> CSVSniffer::GenerateSearchSpace(
  const DialectCandidates& dialect_candidates) const {
  D_ASSERT(buffer_manager);
  const auto dialect =
    options.dialect_options.state_machine_options.SetByUser();
  const auto new_line =
    dialect.new_line.IsSetByUser()
      ? dialect.new_line.GetValue()
      : DetectNewLineDelimiter(*buffer_manager, options, dialect);
  std::vector<CsvDialectCandidate> search_space;
  search_space.reserve(dialect_candidates.comment_candidates.size() *
                       dialect_candidates.quote_escape_candidates.size() *
                       dialect_candidates.delim_candidates.size());
  for (const auto comment : dialect_candidates.comment_candidates) {
    for (const auto [quote, escape] :
         dialect_candidates.quote_escape_candidates) {
      if (options.postgres_quoting && quote != '\0' && escape == '\0' &&
          !options.Given(CopyOptionId::ESCAPE)) {
        continue;
      }
      for (const auto& delimiter : dialect_candidates.delim_candidates) {
        auto& candidate = search_space.emplace_back(
          CSVStateMachineOptions(delimiter, quote, escape, comment, new_line,
                                 dialect.strict_mode.GetValue()));
        candidate.dialect = RowDialect::For(options, candidate.options);
      }
    }
  }
  return search_space;
}

void CSVSniffer::ShareCounters(std::span<CsvDialectCandidate> search_space,
                               const CsvCandidateBytes& bytes) const {
  auto& skip_rows = options.dialect_options.skip_rows;
  const idx_t start = CsvColumnCounter::SkipRows(
    *buffer_manager, search_space.front().dialect,
    skip_rows.IsSetByUser() ? skip_rows.GetValue() : 0);
  std::vector<std::pair<RowDialect, std::shared_ptr<CsvColumnCounter>>> shared;
  for (auto& candidate : search_space) {
    const auto counting = bytes.Counting(candidate.dialect);
    auto known = absl::c_find_if(
      shared, [&](const auto& entry) { return entry.first == counting; });
    if (known == shared.end()) {
      known = shared.emplace(
        known, counting,
        std::make_shared<CsvColumnCounter>(
          *buffer_manager, options, candidate.dialect, detection_error_handler,
          CSVReaderOptions::sniff_size, start));
    }
    candidate.counter = known->second;
  }
}

static bool HasValidComments(const CsvColumnCounts& counts, idx_t num_cols,
                             bool null_padding) {
  // For a comment to be acceptable, we want 3/5th's the majority of unmatched
  // in the columns
  constexpr double min_majority = 0.6;
  // detected comments are all lines that started with a comment character.
  double detected_comments = 0;
  // If at least one comment is a full line comment
  bool has_full_line_comment = false;
  // valid comments are all lines where the number of columns does not fit our
  // expected number of columns.
  double valid_comments = 0;
  for (const auto& row : counts.rows) {
    if (row.IsComment() || row.IsMidComment()) {
      detected_comments++;
      if (row.columns != num_cols && row.IsComment()) {
        has_full_line_comment = true;
        valid_comments++;
      }
      if ((row.columns == num_cols ||
           (row.columns <= num_cols && null_padding)) &&
          row.IsMidComment()) {
        valid_comments++;
      }
    }
  }
  // If we do not encounter at least one full line comment, we do not consider
  // this comment option.
  return has_full_line_comment &&
         valid_comments / detected_comments >= min_majority;
}

CsvSampleShape CSVSniffer::SampleShape(const CsvColumnCounts& counts) {
  CsvSampleShape shape;
  const auto& rows = counts.rows;
  auto& num_cols = shape.num_cols;
  const bool ignore_errors = options.ignore_errors.GetValue();
  // If we are ignoring errors and not null_padding, we pick the most frequent
  // number of columns as the right one
  const bool use_most_frequent_columns = ignore_errors && !options.null_padding;
  if (use_most_frequent_columns) {
    num_cols = counts.MostFrequentColumns();
  } else if (const auto first = absl::c_find_if(rows,
                                                [&](const auto& row) {
                                                  return !set_columns.IsSet() ||
                                                         !row.IsComment();
                                                });
             first != rows.end()) {
    num_cols = first->columns;
  }
  const bool skips_rows = options.dialect_options.skip_rows.IsSetByUser();
  bool first_valid = false;
  const auto start_at = [&](idx_t row) {
    first_valid = true;
    num_cols = rows[row].columns;
    shape.empty_lines = rows[row].empty_lines;
    shape.dirty_notes = row + shape.empty_lines;
    shape.dirty_notes_minus_comments = shape.dirty_notes - shape.comment_rows;
  };
  idx_t header_idx = 0;
  for (idx_t row = 0; row < rows.size(); row++) {
    const idx_t columns = rows[row].columns;
    const bool last_value_always_empty = counts.LastValueAlwaysEmpty(row);
    if (!rows[row].IsComment() && set_columns.IsCandidateUnacceptable(
                                    columns, options.null_padding,
                                    ignore_errors, last_value_always_empty)) {
      max_columns_found_error = std::max(max_columns_found_error, columns);
      return shape;
    }
    if (rows[row].IsComment()) {
      shape.comment_rows++;
    } else if (last_value_always_empty &&
               columns == rows[header_idx].columns + 1) {
      // we allow for the first row to miss one column IF
      // last_value_always_empty is true This is so we can sniff files that have
      // an extra delimiter on the data part. e.g., C1|C2\n1|2|\n3|4|
      shape.consistent_rows++;
    } else if (num_cols < columns && (!skips_rows || shape.comment_rows > 0) &&
               (!set_columns.IsSet() || options.null_padding) &&
               (!first_valid || (!use_most_frequent_columns))) {
      // we use the maximum number of num_cols that we find, all rows up to this
      // point will need padding
      start_at(row);
      header_idx = row;
      shape.padding_count = 0;
      shape.consistent_rows = 1;
    } else if (columns == num_cols || use_most_frequent_columns) {
      if (!first_valid) {
        start_at(row);
      }
      if (columns != num_cols) {
        shape.ignored_rows++;
      }
      shape.consistent_rows++;
    } else if (num_cols >= columns) {
      // we are missing some columns, we can parse this as long as we add
      // padding
      shape.padding_count++;
    }
  }
  max_columns_found_error = std::max(max_columns_found_error, num_cols);
  // Calculate the total number of consistent rows after adding padding.
  shape.consistent_rows += shape.padding_count;
  // If the number of rows is consistent with the calculated value after
  // accounting for the start row.
  shape.rows_consistent = shape.consistent_rows +
                            shape.dirty_notes_minus_comments +
                            shape.comment_rows - shape.empty_lines ==
                          rows.size();
  shape.valid_comments =
    shape.comment_rows > 0 &&
    HasValidComments(counts, num_cols, options.null_padding);
  // For our columns to match, we either don't have them manually set, or they
  // match in value with the sniffed value
  const bool columns_match_set =
    !set_columns.IsSet() || num_cols == set_columns.Size() ||
    (num_cols == set_columns.Size() + 1 && counts.LastValueAlwaysEmpty(0));
  shape.acceptable =
    columns_match_set && (options.null_padding || shape.padding_count == 0);
  return shape;
}

void CSVSniffer::AnalyzeDialectCandidate(CsvDialectCandidate candidate,
                                         CandidateStats& stats) {
  auto& scanner = *candidate.counter;
  // The sniffed_column_counts variable keeps track of the number of columns
  // found for each row
  auto& sniffed_column_counts = scanner.GetResult();
  if (sniffed_column_counts.error) {
    if (!scanner.error_handler->HasError(MAXIMUM_LINE_SIZE)) {
      all_fail_max_line_size = false;
    } else {
      line_error = scanner.error_handler->GetFirstError(MAXIMUM_LINE_SIZE);
    }
    // This candidate has an error (i.e., over maximum line size or never
    // unquoting quoted values)
    return;
  }
  all_fail_max_line_size = false;
  if (!scanner.shape) {
    scanner.shape = SampleShape(sniffed_column_counts);
  }
  const auto& shape = *scanner.shape;
  const bool comments_are_acceptable =
    options.dialect_options.state_machine_options.comment.IsSetByUser() ||
    candidate.options.comment.GetValue() == '\0' || shape.valid_comments;
  if (!shape.acceptable || !comments_are_acceptable) {
    return;
  }
  const auto* best = candidates.empty() ? nullptr : candidates[0].counter.get();
  auto& skip_rows = options.dialect_options.skip_rows;
  const bool ignore_errors = options.ignore_errors.GetValue();
  const bool strict_mode = candidate.options.strict_mode.GetValue();
  // If skip rows are set by the user, and we found dirty notes, we only accept
  // a candidate if either null_padding or ignore_errors is set
  const bool refuse_dirty_notes =
    skip_rows.IsSetByUser() && !options.null_padding && !ignore_errors;
  const idx_t num_cols = shape.num_cols;
  const idx_t dirty_notes = shape.dirty_notes;
  const idx_t consistent_rows = shape.consistent_rows;
  const idx_t padding_count = shape.padding_count;
  const idx_t comment_rows = shape.comment_rows;
  const auto accept = [&](idx_t rows_to_skip) {
    auto state_machine =
      std::make_shared<CSVStateMachine>(options, candidate.options);
    auto& dialect = state_machine->dialect_options;
    dialect.num_cols = num_cols;
    if (skip_rows.IsSetByUser()) {
      dialect.skip_rows = skip_rows.GetValue();
    } else if (!options.null_padding) {
      dialect.skip_rows = rows_to_skip;
    }
    lines_sniffed = sniffed_column_counts.rows.size();
    candidate.state_machine = std::move(state_machine);
    candidates.push_back(std::move(candidate));
  };

  // Whether there are more values (rows) available that are consistent,
  // exceeding the current best.
  const bool more_values = consistent_rows > stats.best_consistent_rows &&
                           num_cols >= max_columns_found;

  const bool more_columns = consistent_rows == stats.best_consistent_rows &&
                            num_cols > max_columns_found;

  // If additional padding is required when compared to the previous padding
  // count.
  const bool require_more_padding = padding_count > stats.prev_padding_count;

  // If less padding is now required when compared to the previous padding
  // count.
  const bool require_less_padding = padding_count < stats.prev_padding_count;

  // If there was only a single column before, and the new number of columns
  // exceeds that.
  const bool single_column_before =
    max_columns_found < 2 && num_cols > max_columns_found * candidates.size();

  // If there are more than one consistent row.
  const bool more_than_one_row = consistent_rows > 1;

  // If there are more than one column.
  const bool more_than_one_column = num_cols > 1;

  // If the start position is valid.
  const bool start_good =
    best && dirty_notes <=
              candidates[0].state_machine->dialect_options.skip_rows.GetValue();

  const bool quoted =
    scanner.EverQuoted() && candidate.options.quote.GetValue() != '\0';

  const bool quoted_tie = quoted && best && !best->EverQuoted() &&
                          consistent_rows == stats.best_consistent_rows &&
                          num_cols == max_columns_found;

  // If rows are consistent and no invalid padding happens, this is the best
  // suitable candidate if one of the following is valid:
  // - There's a single column before.
  // - There are more values, and no additional padding is required.
  // - There's more than one column and less padding is required.
  if ((shape.rows_consistent || (set_columns.IsSet() && ignore_errors)) &&
      (single_column_before ||
       ((more_values || more_columns) && !require_more_padding) ||
       (more_than_one_column && require_less_padding) ||
       (quoted && comment_rows == 0) || quoted_tie)) {
    if (best && set_columns.IsSet() &&
        max_columns_found == set_columns.Size() &&
        consistent_rows <= stats.best_consistent_rows) {
      // We have a candidate that fits our requirements better
      if (best->EverQuoted() || !scanner.EverQuoted()) {
        return;
      }
    }
    if (best && best->EverQuoted()) {
      // Give preference to quoted boys.
      if (!scanner.EverQuoted()) {
        return;
      }
      // Give preference to one that got escaped
      if (!scanner.EverEscaped() && best->EverEscaped() && strict_mode) {
        return;
      }
      if (stats.best_consistent_rows == consistent_rows &&
          num_cols >= max_columns_found) {
        // If both have not been escaped, this might get solved later on.
        if (refuse_dirty_notes && dirty_notes != 0) {
          return;
        }
        accept(dirty_notes);
        max_columns_found = num_cols;
        return;
      }
    }
    if (max_columns_found == num_cols &&
        shape.ignored_rows > stats.min_ignored_rows) {
      return;
    }
    if (max_columns_found > 1 && num_cols > max_columns_found &&
        consistent_rows < stats.best_consistent_rows / 2 &&
        (options.null_padding || ignore_errors)) {
      // When null_padding is true, we only give preference to a max number of
      // columns if null padding is at least 50% as consistent as the best case
      // scenario
      return;
    }
    if (quoted && num_cols < max_columns_found) {
      const bool escaped = scanner.EverEscaped() && strict_mode;
      for (auto& other : candidates) {
        if (other.counter->EverQuoted() &&
            (!escaped || other.counter->EverEscaped())) {
          return;
        }
      }
    }
    stats.best_consistent_rows = consistent_rows;
    max_columns_found = num_cols;
    stats.prev_padding_count = padding_count;
    stats.min_ignored_rows = shape.ignored_rows;
    if (refuse_dirty_notes && dirty_notes != shape.empty_lines &&
        comment_rows == 0) {
      return;
    }
    candidates.clear();
    accept(shape.dirty_notes_minus_comments);
    return;
  }
  // If there's more than one row and column, the start is good, rows are
  // consistent, no additional padding is required, and there is no invalid
  // padding, and there is not yet a candidate with the same quote, we add this
  // state_machine as a suitable candidate.
  if (more_than_one_row && more_than_one_column && start_good &&
      shape.rows_consistent && !require_more_padding &&
      num_cols == max_columns_found &&
      !(refuse_dirty_notes && dirty_notes != 0)) {
    accept(dirty_notes);
  }
}

bool CSVSniffer::RefineCandidateNextChunk(const CsvColumnCounts& counts) const {
  const auto& rows = counts.rows;
  const bool ignore_errors = options.ignore_errors.GetValue();
  if (set_columns.IsSet()) {
    const auto first =
      absl::c_find_if(rows, [](const auto& row) { return !row.IsComment(); });
    return first == rows.end() ||
           !set_columns.IsCandidateUnacceptable(
             first->columns, options.null_padding, ignore_errors,
             counts.LastValueAlwaysEmpty(
               NumericCast<idx_t>(first - rows.begin())));
  }
  return options.null_padding || ignore_errors ||
         absl::c_all_of(rows, [&](const auto& row) {
           return row.columns == max_columns_found || row.IsComment();
         });
}

void CSVSniffer::RefineCandidates(CsvCandidateBytes& bytes) {
  // It's very frequent that more than one dialect can parse a csv file; hence
  // here we run one state machine fully on the whole sample dataset, when/if it
  // fails, we go to the next one.
  if (candidates.empty()) {
    // No candidates to refine
    return;
  }
  if (candidates.size() == 1 || candidates[0].counter->FinishedFile()) {
    // Only one candidate nothing to refine, or all candidates already checked
    return;
  }

  for (idx_t i = 1; i <= options.sample_size_chunks; i++) {
    const bool last = i == options.sample_size_chunks;
    bool done = candidates.empty();
    std::vector<idx_t> sniffed_rows;
    std::vector<bool> finished;
    for (const auto& candidate : candidates) {
      sniffed_rows.push_back(candidate.counter->GetResult().rows.size());
      finished.push_back(last || candidate.counter->FinishedFile());
    }
    if (!last) {
      CountCandidates(buffer_manager->context, candidates, bytes);
    }
    std::vector<CsvDialectCandidate> successful_candidates;
    for (idx_t index = 0; index < candidates.size(); index++) {
      auto& counter = candidates[index].counter;
      if (successful_candidates.empty()) {
        lines_sniffed += sniffed_rows[index];
      }
      if (finished[index]) {
        // we finished the file or our chunk sample successfully
        done = true;
      } else {
        Rejoin(*counter, detection_error_handler);
      }
      const auto& result = counter->GetResult();
      const bool known_to_fit =
        finished[index] || (!successful_candidates.empty() &&
                            successful_candidates.back().counter == counter);
      if (!result.error && (known_to_fit || RefineCandidateNextChunk(result))) {
        successful_candidates.push_back(std::move(candidates[index]));
      }
    }
    candidates = std::move(successful_candidates);
    if (done) {
      break;
    }
  }
  // If we have multiple candidates with quotes set, we will give the preference
  // to ones that have actually quoted values, otherwise we will choose quotes =
  // \0
  if (candidates.size() > 1) {
    const auto rank = [](const CsvDialectCandidate& candidate) {
      const auto& counter = *candidate.counter;
      const bool escaped = counter.EverQuoted() && counter.EverEscaped();
      return std::tuple(
        escaped, counter.EverQuoted(),
        !escaped && candidate.options.quote == candidate.options.escape);
    };
    auto best = std::move(*absl::c_max_element(
      candidates,
      [&](const auto& a, const auto& b) { return rank(a) < rank(b); }));
    candidates.clear();
    candidates.push_back(std::move(best));
  }
}

NewLineIdentifier CSVSniffer::DetectNewLineDelimiter(
  CSVBufferManager& buffer_manager, const CSVReaderOptions& options,
  CSVStateMachineOptions dialect) {
  dialect.new_line = NewLineIdentifier::CARRY_ON;
  dialect.strict_mode = false;
  RowLineBreakSearch search(RowDialect::For(options, dialect), true);
  const bool sniffing = buffer_manager.sniffing;
  buffer_manager.sniffing = true;
  auto buffer = buffer_manager.GetBuffer(0);
  buffer_manager.sniffing = sniffing;
  const char* data = buffer->Ptr();
  const idx_t size = buffer->actual_size;
  for (idx_t end = 0, piece = NEW_LINE_FIRST_PIECE; end < size;
       piece = std::min(piece * 2, NEW_LINE_PIECE)) {
    end = std::min<idx_t>(size, end + piece);
    if (search.Feed(data, end, end == size)) {
      break;
    }
  }
  return search.Kind() == NewLineIdentifier::NOT_SET
           ? NewLineIdentifier::SINGLE_N
           : search.Kind();
}

// Dialect Detection consists of three steps:
// 1. Generate a search space of all possible dialects
// 2. Analyze the first chunk of the file and find the best dialect candidates
// 3. Analyze the remaining chunks of the file and find the best dialect
// candidate
std::optional<CSVError> CSVSniffer::DetectDialect() {
  // Variables for Dialect Detection
  DialectCandidates dialect_candidates(
    options.dialect_options.state_machine_options);
  CandidateStats stats;
  // Step 1: Generate the search space
  auto search_space = GenerateSearchSpace(dialect_candidates);
  // Step 2: Analyze all candidates on the first chunk
  CsvCandidateBytes bytes(*buffer_manager, search_space);
  ShareCounters(search_space, bytes);
  CountCandidates(buffer_manager->context, search_space, bytes);
  for (auto& candidate : search_space) {
    Rejoin(*candidate.counter, detection_error_handler);
    AnalyzeDialectCandidate(std::move(candidate), stats);
  }
  // Step 3: Loop over candidates and find if they can still produce good
  // results for the remaining chunks
  RefineCandidates(bytes);

  if (!candidates.empty()) {
    return std::nullopt;
  }
  if (all_fail_max_line_size) {
    return line_error;
  }
  return CSVError::SniffingError(options, dialect_candidates.Print(),
                                 max_columns_found_error, set_columns, false);
}

}  // namespace duckdb
