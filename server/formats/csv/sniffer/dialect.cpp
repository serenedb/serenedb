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

#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <memory>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"

namespace duckdb {
namespace {

constexpr idx_t NEW_LINE_PIECE = 1 << 16;
constexpr idx_t NEW_LINE_FIRST_PIECE = 1 << 10;

std::vector<std::exception_ptr> ForEachCandidate(
  ClientContext& context, idx_t count, absl::FunctionRef<void(idx_t)> work) {
  std::vector<std::exception_ptr> errors(count);
  std::atomic<idx_t> next{0};
  const auto run = [&] {
    for (idx_t index = next++; index < count; index = next++) {
      try {
        work(index);
      } catch (...) {
        errors[index] = std::current_exception();
      }
    }
  };
  const idx_t tasks =
    std::min<idx_t>(count, TaskScheduler::QueryThreads(context));
  if (tasks <= 1) {
    run();
    return errors;
  }
  TaskExecutor executor(context);
  for (idx_t task = 0; task < tasks; task++) {
    executor.ScheduleTask(run, "CsvSniffCandidateTask");
  }
  executor.WorkOnTasks();
  return errors;
}

std::vector<std::exception_ptr> CountCandidates(
  ClientContext& context,
  std::span<const std::unique_ptr<CsvColumnCounter>> counters,
  std::span<const idx_t> indices, CsvCandidateBytes& bytes) {
  std::vector<idx_t> leaders;
  std::vector<idx_t> leader_of(indices.size());
  for (idx_t task = 0; task < indices.size(); task++) {
    leader_of[task] = task;
    for (auto leader : leaders) {
      if (counters[indices[leader]]->group == counters[indices[task]]->group) {
        leader_of[task] = leader;
        break;
      }
    }
    if (leader_of[task] == task) {
      leaders.push_back(task);
    }
  }
  std::vector<std::exception_ptr> errors(indices.size());
  auto leader_errors = ForEachCandidate(
    context, leaders.size(),
    [&](idx_t index) { counters[indices[leaders[index]]]->ParseChunk(); });
  for (idx_t index = 0; index < leaders.size(); index++) {
    errors[leaders[index]] = std::move(leader_errors[index]);
  }
  std::vector<idx_t> alone;
  for (idx_t task = 0; task < indices.size(); task++) {
    const idx_t leader_task = leader_of[task];
    if (leader_task == task) {
      continue;
    }
    auto& leader = *counters[indices[leader_task]];
    auto& member = *counters[indices[task]];
    if (!errors[leader_task] && !leader.error_handler->AnyErrors() &&
        bytes.Covers(leader.CountedTo()) &&
        bytes.Counting(member.Dialect()) == bytes.Counting(leader.Dialect())) {
      member.CountLike(leader);
      continue;
    }
    member.group = bytes.NewGroup();
    alone.push_back(task);
  }
  auto alone_errors = ForEachCandidate(context, alone.size(), [&](idx_t index) {
    counters[indices[alone[index]]]->ParseChunk();
  });
  for (idx_t index = 0; index < alone.size(); index++) {
    errors[alone[index]] = std::move(alone_errors[index]);
  }
  return errors;
}

void Rejoin(CsvColumnCounter& candidate, const std::exception_ptr& error,
            const std::shared_ptr<CSVErrorHandler>& shared) {
  shared->Absorb(*candidate.error_handler);
  candidate.error_handler = shared;
  if (error) {
    std::rethrow_exception(error);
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

void CSVSniffer::GenerateStateMachineSearchSpace(
  std::vector<std::unique_ptr<CsvColumnCounter>>& column_count_scanners,
  const DialectCandidates& dialect_candidates) {
  // Generate state machines for all option combinations
  NewLineIdentifier new_line_id;
  if (options.dialect_options.state_machine_options.new_line.IsSetByUser()) {
    new_line_id =
      options.dialect_options.state_machine_options.new_line.GetValue();
  } else {
    new_line_id = DetectNewLineDelimiter(*buffer_manager, options);
  }
  idx_t first_start = 0;
  bool iterator_set = false;
  for (const auto& comment : dialect_candidates.comment_candidates) {
    for (const auto quote_escape_candidate :
         dialect_candidates.quote_escape_candidates) {
      if (options.postgres_quoting && quote_escape_candidate.quote != '\0' &&
          quote_escape_candidate.escape == '\0' &&
          !options.Given(CopyOptionId::ESCAPE)) {
        continue;
      }
      for (const auto& delimiter : dialect_candidates.delim_candidates) {
        D_ASSERT(buffer_manager);
        CSVStateMachineOptions state_machine_options(
          delimiter, quote_escape_candidate.quote,
          quote_escape_candidate.escape, comment, new_line_id,
          options.dialect_options.state_machine_options.strict_mode.GetValue());
        auto sniffing_state_machine =
          std::make_shared<CSVStateMachine>(options, state_machine_options);
        if (options.dialect_options.skip_rows.IsSetByUser()) {
          if (!iterator_set) {
            first_start = CsvColumnCounter::SkipRows(
              *buffer_manager, *sniffing_state_machine,
              options.dialect_options.skip_rows.GetValue());
            iterator_set = true;
          }
          column_count_scanners.emplace_back(std::make_unique<CsvColumnCounter>(
            buffer_manager, std::move(sniffing_state_machine),
            std::make_shared<CSVErrorHandler>(true),
            CSVReaderOptions::sniff_size, first_start));
          continue;
        }
        column_count_scanners.emplace_back(std::make_unique<CsvColumnCounter>(
          buffer_manager, std::move(sniffing_state_machine),
          std::make_shared<CSVErrorHandler>(true),
          CSVReaderOptions::sniff_size));
      }
    }
  }
}

// Returns true if a comment is acceptable
bool AreCommentsAcceptable(const CsvColumnCounts& result, idx_t num_cols,
                           const CSVReaderOptions& options) {
  if (options.dialect_options.state_machine_options.comment.IsSetByUser()) {
    return true;
  }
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
  for (idx_t i = 0; i < result.result_position; i++) {
    if (result.column_counts[i].is_comment ||
        result.column_counts[i].is_mid_comment) {
      detected_comments++;
      if (result.column_counts[i].number_of_columns != num_cols &&
          result.column_counts[i].is_comment) {
        has_full_line_comment = true;
        valid_comments++;
      }
      if ((result.column_counts[i].number_of_columns == num_cols ||
           (result.column_counts[i].number_of_columns <= num_cols &&
            options.null_padding)) &&
          result.column_counts[i].is_mid_comment) {
        valid_comments++;
      }
    }
  }
  // If we do not encounter at least one full line comment, we do not consider
  // this comment option.
  if (valid_comments == 0 || !has_full_line_comment) {
    // this is only valid if our comment character is \0
    if (result.state_machine.state_machine_options.comment.GetValue() == '\0') {
      return true;
    }
    return false;
  }
  if (result.state_machine.state_machine_options.comment.GetValue() != '\0' &&
      valid_comments / detected_comments >= min_majority) {
    return true;
  }
  return valid_comments / detected_comments >= min_majority;
}

void CSVSniffer::AnalyzeDialectCandidate(
  std::unique_ptr<CsvColumnCounter> scanner, CandidateStats& stats,
  std::vector<std::unique_ptr<CsvColumnCounter>>& successful_candidates) {
  // The sniffed_column_counts variable keeps track of the number of columns
  // found for each row
  auto& sniffed_column_counts = scanner->GetResult();
  idx_t dirty_notes = 0;
  idx_t dirty_notes_minus_comments = 0;
  idx_t empty_lines = 0;
  if (sniffed_column_counts.error) {
    if (!scanner->error_handler->HasError(MAXIMUM_LINE_SIZE)) {
      all_fail_max_line_size = false;
    } else {
      line_error = scanner->error_handler->GetFirstError(MAXIMUM_LINE_SIZE);
    }
    // This candidate has an error (i.e., over maximum line size or never
    // unquoting quoted values)
    return;
  }
  all_fail_max_line_size = false;
  idx_t consistent_rows = 0;
  idx_t first_row = 0;
  while (set_columns.IsSet() &&
         first_row < sniffed_column_counts.result_position &&
         sniffed_column_counts[first_row].is_comment) {
    first_row++;
  }
  const bool no_rows = first_row == sniffed_column_counts.result_position;
  idx_t num_cols =
    no_rows ? 1 : sniffed_column_counts[first_row].number_of_columns;
  const bool ignore_errors = options.ignore_errors.GetValue();
  // If we are ignoring errors and not null_padding, we pick the most frequent
  // number of columns as the right one
  const bool use_most_frequent_columns = ignore_errors && !options.null_padding;
  if (use_most_frequent_columns) {
    num_cols = sniffed_column_counts.GetMostFrequentColumnCount();
  }
  idx_t padding_count = 0;
  idx_t comment_rows = 0;
  idx_t ignored_rows = 0;
  const bool allow_padding = options.null_padding;
  bool first_valid = false;
  stats.rows_read =
    std::max(stats.rows_read, sniffed_column_counts.result_position);
  const bool first_last_value_empty =
    no_rows || sniffed_column_counts[first_row].last_value_always_empty;
  if (set_columns.IsCandidateUnacceptable(num_cols, options.null_padding,
                                          ignore_errors,
                                          first_last_value_empty)) {
    max_columns_found_error =
      num_cols > max_columns_found_error ? num_cols : max_columns_found_error;
    // Not acceptable
    return;
  }
  idx_t header_idx = 0;
  for (idx_t row = 0; row < sniffed_column_counts.result_position; row++) {
    if (!sniffed_column_counts[row].is_comment &&
        set_columns.IsCandidateUnacceptable(
          sniffed_column_counts[row].number_of_columns, options.null_padding,
          ignore_errors, sniffed_column_counts[row].last_value_always_empty)) {
      max_columns_found_error =
        sniffed_column_counts[row].number_of_columns > max_columns_found_error
          ? sniffed_column_counts[row].number_of_columns
          : max_columns_found_error;
      // Not acceptable
      return;
    }
    if (sniffed_column_counts[row].is_comment) {
      comment_rows++;
    } else if (sniffed_column_counts[row].last_value_always_empty &&
               sniffed_column_counts[row].number_of_columns ==
                 sniffed_column_counts[header_idx].number_of_columns + 1) {
      // we allow for the first row to miss one column IF
      // last_value_always_empty is true This is so we can sniff files that have
      // an extra delimiter on the data part. e.g., C1|C2\n1|2|\n3|4|
      consistent_rows++;
    } else if (num_cols < sniffed_column_counts[row].number_of_columns &&
               (!options.dialect_options.skip_rows.IsSetByUser() ||
                comment_rows > 0) &&
               (!set_columns.IsSet() || options.null_padding) &&
               (!first_valid || (!use_most_frequent_columns))) {
      // all rows up to this point will need padding
      if (!first_valid) {
        first_valid = true;
        sniffed_column_counts.state_machine.dialect_options.rows_until_header =
          row;
      }
      padding_count = 0;
      // we use the maximum number of num_cols that we find
      num_cols = sniffed_column_counts[row].number_of_columns;
      dirty_notes = row + sniffed_column_counts[row].empty_lines;
      empty_lines = sniffed_column_counts[row].empty_lines;
      dirty_notes_minus_comments = dirty_notes - comment_rows;
      header_idx = row;
      consistent_rows = 1;
    } else if (sniffed_column_counts[row].number_of_columns == num_cols ||
               (use_most_frequent_columns)) {
      if (!first_valid) {
        first_valid = true;
        sniffed_column_counts.state_machine.dialect_options.rows_until_header =
          row;
        dirty_notes = row + sniffed_column_counts[row].empty_lines;
        empty_lines = sniffed_column_counts[row].empty_lines;
        dirty_notes_minus_comments = dirty_notes - comment_rows;
        num_cols = sniffed_column_counts[row].number_of_columns;
      }
      if (sniffed_column_counts[row].number_of_columns != num_cols) {
        ignored_rows++;
      }
      consistent_rows++;
    } else if (num_cols >= sniffed_column_counts[row].number_of_columns) {
      // we are missing some columns, we can parse this as long as we add
      // padding
      padding_count++;
    }
  }

  if (sniffed_column_counts.state_machine.options.dialect_options.skip_rows
        .IsSetByUser()) {
    sniffed_column_counts.state_machine.dialect_options.rows_until_header +=
      sniffed_column_counts.state_machine.options.dialect_options.skip_rows
        .GetValue();
  }
  // Calculate the total number of consistent rows after adding padding.
  consistent_rows += padding_count;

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
    max_columns_found < 2 &&
    num_cols > max_columns_found * successful_candidates.size();

  // If the number of rows is consistent with the calculated value after
  // accounting for skipped rows and the start row.
  const bool rows_consistent =
    consistent_rows +
      (dirty_notes_minus_comments -
       options.dialect_options.skip_rows.GetValue()) +
      comment_rows - empty_lines ==
    sniffed_column_counts.result_position -
      options.dialect_options.skip_rows.GetValue();
  // If there are more than one consistent row.
  const bool more_than_one_row = consistent_rows > 1;

  // If there are more than one column.
  const bool more_than_one_column = num_cols > 1;

  // If the start position is valid.
  const bool start_good =
    !successful_candidates.empty() &&
    dirty_notes <= successful_candidates.front()
                     ->GetStateMachine()
                     .dialect_options.skip_rows.GetValue();

  // If padding happened but it is not allowed.
  const bool invalid_padding = !allow_padding && padding_count > 0;

  const bool comments_are_acceptable =
    AreCommentsAcceptable(sniffed_column_counts, num_cols, options);

  const bool quoted =
    scanner->ever_quoted && sniffed_column_counts.state_machine.dialect_options
                                .state_machine_options.quote.GetValue() != '\0';

  const bool quoted_tie = quoted && !successful_candidates.empty() &&
                          !successful_candidates.front()->ever_quoted &&
                          consistent_rows == stats.best_consistent_rows &&
                          num_cols == max_columns_found;

  // For our columns to match, we either don't have them manually set, or they
  // match in value with the sniffed value
  const bool columns_match_set =
    num_cols == set_columns.Size() ||
    (num_cols == set_columns.Size() + 1 && first_last_value_empty) ||
    !set_columns.IsSet();

  max_columns_found_error =
    num_cols > max_columns_found_error ? num_cols : max_columns_found_error;

  // If rows are consistent and no invalid padding happens, this is the best
  // suitable candidate if one of the following is valid:
  // - There's a single column before.
  // - There are more values, and no additional padding is required.
  // - There's more than one column and less padding is required.
  if (columns_match_set &&
      (rows_consistent || (set_columns.IsSet() && ignore_errors)) &&
      (single_column_before ||
       ((more_values || more_columns) && !require_more_padding) ||
       (more_than_one_column && require_less_padding) ||
       (quoted && comment_rows == 0) || quoted_tie) &&
      !invalid_padding && comments_are_acceptable) {
    if (!successful_candidates.empty() && set_columns.IsSet() &&
        max_columns_found == set_columns.Size() &&
        consistent_rows <= stats.best_consistent_rows) {
      // We have a candidate that fits our requirements better
      if (successful_candidates.front()->ever_quoted || !scanner->ever_quoted) {
        return;
      }
    }
    auto& sniffing_state_machine = scanner->GetStateMachine();

    if (!successful_candidates.empty() &&
        successful_candidates.front()->ever_quoted) {
      // Give preference to quoted boys.
      if (!scanner->ever_quoted) {
        return;
      } else {
        // Give preference to one that got escaped
        if (!scanner->ever_escaped &&
            successful_candidates.front()->ever_escaped &&
            sniffing_state_machine.dialect_options.state_machine_options
              .strict_mode.GetValue()) {
          return;
        }
        if (stats.best_consistent_rows == consistent_rows &&
            num_cols >= max_columns_found) {
          // If both have not been escaped, this might get solved later on.
          sniffing_state_machine.dialect_options.num_cols = num_cols;
          if (options.dialect_options.skip_rows.IsSetByUser()) {
            // If skip rows are set by the user, and we found dirty notes, we
            // only accept it if either null_padding or ignore_errors is set
            if (dirty_notes != 0 && !options.null_padding &&
                !options.ignore_errors.GetValue()) {
              return;
            }
            sniffing_state_machine.dialect_options.skip_rows =
              options.dialect_options.skip_rows.GetValue();
          } else if (!options.null_padding) {
            sniffing_state_machine.dialect_options.skip_rows = dirty_notes;
          }
          sniffing_state_machine.dialect_options.num_cols = num_cols;
          lines_sniffed = sniffed_column_counts.result_position;
          successful_candidates.emplace_back(std::move(scanner));
          max_columns_found = num_cols;
          return;
        }
      }
    }
    if (max_columns_found == num_cols &&
        (ignored_rows > stats.min_ignored_rows)) {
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
      if (scanner->ever_escaped &&
          sniffing_state_machine.dialect_options.state_machine_options
            .strict_mode.GetValue()) {
        for (auto& candidate : successful_candidates) {
          if (candidate->ever_quoted && candidate->ever_escaped) {
            return;
          }
        }

      } else {
        for (auto& candidate : successful_candidates) {
          if (candidate->ever_quoted) {
            return;
          }
        }
      }
    }
    stats.best_consistent_rows = consistent_rows;
    max_columns_found = num_cols;
    stats.prev_padding_count = padding_count;
    stats.min_ignored_rows = ignored_rows;

    if (options.dialect_options.skip_rows.IsSetByUser()) {
      // If skip rows are set by the user, and we found dirty notes, we only
      // accept it if either null_padding or ignore_errors is set we have
      // comments
      if (dirty_notes - empty_lines != 0 && !options.null_padding &&
          !options.ignore_errors.GetValue() && comment_rows == 0) {
        return;
      }
      sniffing_state_machine.dialect_options.skip_rows =
        options.dialect_options.skip_rows.GetValue();
    } else if (!options.null_padding) {
      sniffing_state_machine.dialect_options.skip_rows =
        dirty_notes_minus_comments;
    }
    successful_candidates.clear();
    sniffing_state_machine.dialect_options.num_cols = num_cols;
    lines_sniffed = sniffed_column_counts.result_position;
    successful_candidates.emplace_back(std::move(scanner));
    return;
  }
  // If there's more than one row and column, the start is good, rows are
  // consistent, no additional padding is required, and there is no invalid
  // padding, and there is not yet a candidate with the same quote, we add this
  // state_machine as a suitable candidate.
  if (columns_match_set && more_than_one_row && more_than_one_column &&
      start_good && rows_consistent && !require_more_padding &&
      !invalid_padding && num_cols == max_columns_found &&
      comments_are_acceptable) {
    auto& sniffing_state_machine = scanner->GetStateMachine();

    if (options.dialect_options.skip_rows.IsSetByUser()) {
      // If skip rows are set by the user, and we found dirty notes, we only
      // accept it if either null_padding or ignore_errors is set
      if (dirty_notes != 0 && !options.null_padding &&
          !options.ignore_errors.GetValue()) {
        return;
      }
      sniffing_state_machine.dialect_options.skip_rows =
        options.dialect_options.skip_rows.GetValue();
    } else if (!options.null_padding) {
      sniffing_state_machine.dialect_options.skip_rows = dirty_notes;
    }
    sniffing_state_machine.dialect_options.num_cols = num_cols;
    lines_sniffed = sniffed_column_counts.result_position;
    successful_candidates.emplace_back(std::move(scanner));
  }
}

bool CSVSniffer::RefineCandidateNextChunk(CsvColumnCounter& candidate) const {
  auto& sniffed_column_counts = candidate.GetResult();
  for (idx_t i = 0; i < sniffed_column_counts.result_position; i++) {
    if (sniffed_column_counts[i].is_comment) {
      continue;
    }
    if (set_columns.IsSet()) {
      return !set_columns.IsCandidateUnacceptable(
        sniffed_column_counts[i].number_of_columns, options.null_padding,
        options.ignore_errors.GetValue(),
        sniffed_column_counts[i].last_value_always_empty);
    }
    if (max_columns_found != sniffed_column_counts[i].number_of_columns &&
        !options.null_padding && !options.ignore_errors.GetValue()) {
      return false;
    }
  }
  return true;
}

void CSVSniffer::RefineCandidates(CsvCandidateBytes& bytes) {
  // It's very frequent that more than one dialect can parse a csv file; hence
  // here we run one state machine fully on the whole sample dataset, when/if it
  // fails, we go to the next one.
  if (candidates.empty()) {
    // No candidates to refine
    return;
  }
  if (candidates.size() == 1 || candidates[0]->FinishedFile()) {
    // Only one candidate nothing to refine, or all candidates already checked
    return;
  }

  for (idx_t i = 1; i <= options.sample_size_chunks; i++) {
    std::vector<std::unique_ptr<CsvColumnCounter>> successful_candidates;
    bool done = candidates.empty();
    std::vector<idx_t> sniffed_rows;
    std::vector<idx_t> refined;
    for (idx_t index = 0; index < candidates.size(); index++) {
      auto& candidate = *candidates[index];
      sniffed_rows.push_back(candidate.GetResult().result_position);
      if (!candidate.FinishedFile() && i != options.sample_size_chunks) {
        candidate.error_handler = std::make_shared<CSVErrorHandler>(true);
        refined.push_back(index);
      }
    }
    const auto errors =
      CountCandidates(buffer_manager->context, candidates, refined, bytes);
    std::vector<uint8_t> passed(refined.size());
    for (idx_t task = 0; task < refined.size(); task++) {
      passed[task] =
        !errors[task] && RefineCandidateNextChunk(*candidates[refined[task]]);
    }
    idx_t task = 0;
    for (idx_t index = 0; index < candidates.size(); index++) {
      auto& cur_candidate = candidates[index];
      if (successful_candidates.empty()) {
        lines_sniffed += sniffed_rows[index];
      }
      if (task == refined.size() || refined[task] != index) {
        // we finished the file or our chunk sample successfully
        if (!cur_candidate->GetResult().error) {
          successful_candidates.push_back(std::move(cur_candidate));
        }
        done = true;
        continue;
      }
      Rejoin(*cur_candidate, errors[task], detection_error_handler);
      if (passed[task++] && !cur_candidate->GetResult().error) {
        successful_candidates.push_back(std::move(cur_candidate));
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
  std::vector<std::unique_ptr<CsvColumnCounter>> successful_candidates =
    std::move(candidates);
  if (!successful_candidates.empty()) {
    bool ever_quoted = false;
    for (auto& successful_candidate : successful_candidates) {
      std::unique_ptr<CsvColumnCounter> cc_best_candidate =
        std::move(successful_candidate);
      if (cc_best_candidate->ever_quoted) {
        if (cc_best_candidate->ever_escaped) {
          // It can't be better than this
          candidates.clear();
          candidates.push_back(std::move(cc_best_candidate));
          return;
        }
        if (!ever_quoted) {
          ever_quoted = true;
          candidates.clear();
        }
        candidates.push_back(std::move(cc_best_candidate));
      } else if (!ever_quoted) {
        candidates.push_back(std::move(cc_best_candidate));
      }
    }
  }
  if (candidates.size() > 1) {
    successful_candidates = std::move(candidates);
    for (auto& successful_candidate : successful_candidates) {
      if (successful_candidate->state_machine->state_machine_options.quote ==
          successful_candidate->state_machine->state_machine_options.escape) {
        candidates.push_back(std::move(std::move(successful_candidate)));
        return;
      }
    }
    candidates.push_back(std::move(std::move(successful_candidates[0])));
  }
}

NewLineIdentifier CSVSniffer::DetectNewLineDelimiter(
  CSVBufferManager& buffer_manager, const CSVReaderOptions& options) {
  auto& dialect = options.dialect_options.state_machine_options;
  const CSVStateMachine state_machine(
    options, CSVStateMachineOptions(
               dialect.delimiter.GetValue(), dialect.quote.GetValue(),
               dialect.escape.GetValue(), dialect.comment.GetValue(),
               NewLineIdentifier::CARRY_ON, false));
  RowLineBreakSearch search(RowDialect::For(state_machine), true);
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

// Dialect Detection consists of five steps:
// 1. Generate a search space of all possible dialects
// 2. Generate a state machine for each dialect
// 3. Analyze the first chunk of the file and find the best dialect candidates
// 4. Analyze the remaining chunks of the file and find the best dialect
// candidate
void CSVSniffer::DetectDialect() {
  // Variables for Dialect Detection
  DialectCandidates dialect_candidates(
    options.dialect_options.state_machine_options);
  CandidateStats stats;
  // Vector of CSV State Machines
  std::vector<std::unique_ptr<CsvColumnCounter>> csv_state_machines;
  // Step 1: Generate state machines
  GenerateStateMachineSearchSpace(csv_state_machines, dialect_candidates);
  // Step 2: Analyze all candidates on the first chunk
  CsvCandidateBytes bytes(*buffer_manager, csv_state_machines);
  auto all = irs::Indexes<idx_t>(csv_state_machines.size());
  const auto errors =
    CountCandidates(buffer_manager->context, csv_state_machines, all, bytes);
  for (idx_t index = 0; index < csv_state_machines.size(); index++) {
    Rejoin(*csv_state_machines[index], errors[index], detection_error_handler);
    AnalyzeDialectCandidate(std::move(csv_state_machines[index]), stats,
                            candidates);
  }
  // Step 3: Loop over candidates and find if they can still produce good
  // results for the remaining chunks
  RefineCandidates(bytes);

  // if no dialect candidate was found, we throw an exception
  if (candidates.empty()) {
    CSVError error;
    if (all_fail_max_line_size) {
      error = line_error;
    } else {
      error =
        CSVError::SniffingError(options, dialect_candidates.Print(),
                                max_columns_found_error, set_columns, false);
    }
    error_handler->Error(error, true);
  }
}

}  // namespace duckdb
