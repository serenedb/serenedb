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

#include "server/formats/csv/sniffer/sniffer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

CSVSniffer::CSVSniffer(CSVReaderOptions& options_p,
                       const MultiFileOptions& file_options,
                       std::shared_ptr<CSVBufferManager> buffer_manager_p,
                       bool default_null_to_varchar_p)
  : default_null_to_varchar(default_null_to_varchar_p),
    options(options_p),
    file_options(file_options),
    buffer_manager(std::move(buffer_manager_p)) {
  // Initialize max columns found to either 0, or however many were set
  max_columns_found = set_columns.Size();
  error_handler =
    std::make_shared<CSVErrorHandler>(options.ignore_errors.GetValue());
  detection_error_handler = std::make_shared<CSVErrorHandler>(true);
  if (options.columns_set) {
    set_columns = SetColumns(&options.sql_type_list, &options.name_list);
  }
}

template<typename T>
void MatchAndReplace(CSVOption<T>& original, CSVOption<T>& sniffed,
                     std::string_view name, std::string& error) {
  if (original.IsSetByUser()) {
    // We verify that the user input matches the sniffed value
    if (original != sniffed) {
      absl::StrAppend(&error,
                      "CSV Sniffer: Sniffer detected value different than the "
                      "user input for the ",
                      name, " options \n Set: ", original.FormatValue(),
                      ", Sniffed: ", sniffed.FormatValue(), "\n");
    }
  } else {
    // We replace the value of original with the sniffed value
    original.Set(sniffed.GetValue(), false);
  }
}

void MatchAndReplaceUserSetVariables(DialectOptions& original,
                                     DialectOptions& sniffed,
                                     std::string& error, bool found_date,
                                     bool found_timestamp) {
  MatchAndReplace(original.header, sniffed.header, "Header", error);
  if (sniffed.state_machine_options.new_line.GetValue() !=
      NewLineIdentifier::NOT_SET) {
    // Is sniffed line is not set (e.g., single-line file) , we don't try to
    // replace and match.
    MatchAndReplace(original.state_machine_options.new_line,
                    sniffed.state_machine_options.new_line, "New Line", error);
  }
  MatchAndReplace(original.skip_rows, sniffed.skip_rows, "Skip Rows", error);
  MatchAndReplace(original.state_machine_options.delimiter,
                  sniffed.state_machine_options.delimiter, "Delimiter", error);
  MatchAndReplace(original.state_machine_options.quote,
                  sniffed.state_machine_options.quote, "Quote", error);
  MatchAndReplace(original.state_machine_options.escape,
                  sniffed.state_machine_options.escape, "Escape", error);
  MatchAndReplace(original.state_machine_options.comment,
                  sniffed.state_machine_options.comment, "Comment", error);
  if (found_date) {
    MatchAndReplace(original.date_format[LogicalTypeId::DATE],
                    sniffed.date_format[LogicalTypeId::DATE], "Date Format",
                    error);
  }
  if (found_timestamp) {
    MatchAndReplace(original.date_format[LogicalTypeId::TIMESTAMP],
                    sniffed.date_format[LogicalTypeId::TIMESTAMP],
                    "Timestamp Format", error);
  }
}

HasType CSVSniffer::DetectedDates() const {
  HasType found;
  for (const auto& type : detected_types) {
    found.date |= type.id() == LogicalTypeId::DATE;
    found.timestamp |= type.id() == LogicalTypeId::TIMESTAMP;
  }
  return found;
}

// Set the CSV Options in the reference
void CSVSniffer::SetResultOptions() const {
  const auto found = DetectedDates();
  MatchAndReplaceUserSetVariables(
    options.dialect_options, best_candidate->GetStateMachine().dialect_options,
    options.sniffer_user_mismatch_error, found.date, found.timestamp);
  options.dialect_options.num_cols =
    best_candidate->GetStateMachine().dialect_options.num_cols;
}

void CSVSniffer::SetFileOptions(const DialectOptions& sniffed) const {
  auto& dialect = options.dialect_options;
  const auto take_format = [&](LogicalTypeId type) {
    auto& kept = dialect.date_format.at(type);
    const auto& format = sniffed.date_format.at(type).GetValue();
    if (kept.GetValue().format_specifier != format.format_specifier) {
      kept.Set(format, false);
    }
  };
  const auto found = DetectedDates();
  if (found.date) {
    take_format(LogicalTypeId::DATE);
  }
  if (found.timestamp) {
    take_format(LogicalTypeId::TIMESTAMP);
  }
  if (!sniffed.header.GetValue()) {
    dialect.header.Set(false, false);
  }
  dialect.skip_rows.Set(sniffed.skip_rows.GetValue(), false);
}

idx_t CSVSniffer::RowsPerFile() const {
  return std::clamp<idx_t>(
    Settings::Get<CsvSniffRowsPerFileSetting>(buffer_manager->context), 1,
    STANDARD_VECTOR_SIZE);
}

std::unique_ptr<CsvSniffScanner> CSVSniffer::FileScanner(
  idx_t columns, idx_t skip_rows, CsvSniffMode mode) const {
  auto state_machine = std::make_shared<CSVStateMachine>(
    options, options.dialect_options.state_machine_options);
  state_machine->dialect_options.num_cols = columns;
  state_machine->dialect_options.skip_rows = skip_rows;
  return std::make_unique<CsvSniffScanner>(
    buffer_manager, std::move(state_machine), error_handler, mode);
}

idx_t CSVSniffer::LinesAboveRows(idx_t columns) const {
  CsvColumnCounter counter(
    *buffer_manager, options,
    RowDialect::For(options, options.dialect_options.state_machine_options),
    std::make_shared<CSVErrorHandler>(true), RowsPerFile());
  const auto& rows = counter.ParseChunk().rows;
  const auto first = absl::c_find_if(
    rows, [&](const auto& row) { return row.columns == columns; });
  return first == rows.end()
           ? 0
           : NumericCast<idx_t>(first - rows.begin()) + first->empty_lines;
}

CsvSniffColumn CSVSniffer::SniffColumnOf(const LogicalType& type) const {
  if (type == LogicalType::VARCHAR) {
    return {.decode = CsvSniffDecode::SKIP};
  }
  if (type.id() == LogicalTypeId::SQLNULL ||
      ParsesTextDirectly(type, options.thousands_separator, true)) {
    return {.decode = CsvSniffDecode::CHECK, .type = type};
  }
  return {};
}

bool CSVSniffer::TypesMatch(CsvSniffScanner& scanner,
                            std::span<const CSVColumnInfo> columns,
                            idx_t rows) const {
  const auto& dialect = options.dialect_options;
  std::vector<CsvSniffColumn> checks;
  checks.reserve(columns.size());
  for (const auto& column : columns) {
    checks.push_back(SniffColumnOf(column.type));
    checks.back().long_years = true;
  }
  scanner.SniffColumns(
    std::move(checks),
    StrictParseContext(dialect, options.decimal_separator[0]));
  auto& chunk = scanner.ParseChunk(rows).ToChunk();
  if (!scanner.PlainRows()) {
    return false;
  }
  for (idx_t col = 0; col < columns.size(); col++) {
    const auto& type = columns[col].type;
    if (type == LogicalType::VARCHAR || scanner.SniffPassed(col)) {
      continue;
    }
    const auto casts_to = [&](const LogicalType& target) {
      return TryCastVector(chunk.data[col], chunk.size(), target, dialect);
    };
    if (!casts_to(type) || (type == LogicalType::TIMESTAMP_TZ &&
                            casts_to(LogicalType::TIMESTAMP))) {
      return false;
    }
  }
  return true;
}

bool CSVSniffer::MatchesColumns(std::span<const CSVColumnInfo> columns) const {
  const auto& header = options.dialect_options.header;
  const bool has_header = header.GetValue();
  const bool knows_header = has_header || header.IsSetByUser() ||
                            absl::c_any_of(columns, [](const auto& column) {
                              return column.type != LogicalType::VARCHAR;
                            });
  if (!knows_header || !options.name_list.empty() || options.null_padding) {
    return false;
  }
  buffer_manager->sniffing = true;
  auto& skip_rows = options.dialect_options.skip_rows;
  idx_t skipped = skip_rows.IsSetByUser() ? skip_rows.GetValue() : 0;
  auto scanner =
    FileScanner(columns.size(), skipped, CsvSniffMode::MATCH_PLAIN_ROWS);
  if (has_header && !HeaderMatches(*scanner, columns)) {
    if (scanner->PlainRows() || skip_rows.IsSetByUser()) {
      return false;
    }
    skipped = LinesAboveRows(columns.size());
    if (skipped == 0) {
      return false;
    }
    scanner =
      FileScanner(columns.size(), skipped, CsvSniffMode::MATCH_PLAIN_ROWS);
    if (!HeaderMatches(*scanner, columns)) {
      return false;
    }
  }
  const idx_t rows = RowsPerFile() - has_header;
  if (scanner->HintsAtOtherDialect() ||
      (rows > 0 && !TypesMatch(*scanner, columns, rows)) ||
      scanner->HintsAtOtherDialect()) {
    return false;
  }
  skip_rows.Set(skipped, false);
  return true;
}

AdaptiveSnifferResult CSVSniffer::MinimalSniff(const optional_idx skip) {
  buffer_manager->sniffing = true;
  const idx_t max_rows = RowsPerFile();
  const auto& dialect = options.dialect_options.state_machine_options;
  CsvColumnCounter counter(*buffer_manager, options,
                           RowDialect::For(options, dialect), error_handler,
                           max_rows);
  const auto& rows = counter.ParseChunk().rows;
  if (rows.empty()) {
    // The file is an empty file, we just return
    return {{{}, {}}};
  }

  // First figure out the number of columns on this configuration
  const idx_t skipped =
    skip.IsValid() ? skip.GetIndex() : idx_t{rows[0].empty_lines};
  const auto scanner =
    FileScanner(rows[0].columns, skipped, CsvSniffMode::COMPARE);
  auto& state_machine = scanner->state_machine;
  error_handler->SetIgnoreErrors(true);
  // Parse chunk and read csv with info candidate
  auto& data_chunk = scanner->ParseChunk(max_rows).ToChunk();
  idx_t start_row = 0;
  const bool should_skip_header =
    !options.dialect_options.header.IsSetByUser() ||
    options.dialect_options.header.GetValue();
  if (rows.size() > 1 && should_skip_header) {
    // Skip the potential header when detecting types
    start_row = 1;
  }

  // Gather Types
  best_sql_types_candidates_per_column_idx.assign(rows[0].columns,
                                                  options.auto_type_candidates);
  SniffTypes(data_chunk, *state_machine,
             best_sql_types_candidates_per_column_idx, start_row);

  // Possibly Gather Header
  auto potential_header = FirstRow(data_chunk);
  auto names = DetectHeaderInternal(buffer_manager->context, potential_header,
                                    *state_machine, set_columns,
                                    best_sql_types_candidates_per_column_idx,
                                    options, file_options, *error_handler);

  for (idx_t column_idx = 0;
       column_idx < best_sql_types_candidates_per_column_idx.size();
       column_idx++) {
    const auto& column_candidates =
      best_sql_types_candidates_per_column_idx[column_idx];
    LogicalType d_type = column_candidates.back();
    if (column_candidates.size() == options.auto_type_candidates.size()) {
      d_type = LogicalType::VARCHAR;
    }
    detected_types.push_back(d_type);
  }
  state_machine->dialect_options.skip_rows = skipped;
  const bool cuts_text =
    !dialect.comment.IsSetByUser() &&
    absl::c_any_of(rows, [](const auto& row) { return row.IsMidComment(); });
  return {{detected_types, std::move(names)},
          rows.size() > 1,
          cuts_text || scanner->HintsAtOtherDialect(),
          state_machine};
}

SnifferResult CSVSniffer::AdaptiveSniff(const CSVSchema& file_schema) {
  auto& dialect = options.dialect_options.state_machine_options;
  if (dialect.strict_mode.GetValue() && dialect.escape.GetValue() == '\0' &&
      !dialect.escape.IsSetByUser()) {
    dialect.escape.Set(dialect.quote.GetValue(), false);
  }
  if (set_columns.IsSet()) {
    // Nothing to see here
    return {*set_columns.types, *set_columns.names};
  }
  if (MatchesColumns(file_schema.Columns())) {
    return {file_schema.GetTypes(), file_schema.GetNames()};
  }
  auto quick = MinimalSniff();
  std::string error;
  const bool fits =
    !error_handler->AnyErrors() &&
    file_schema.SchemasMatch(error, quick, options.file_path, true);
  if (fits && quick.other_dialect) {
    auto own_options = options;
    own_options.sample_size_chunks = 1;
    auto& own_delimiter =
      own_options.dialect_options.state_machine_options.delimiter;
    own_delimiter.ChangeSetByUserTrue();
    CSVSniffer own(own_options, file_options, buffer_manager,
                   default_null_to_varchar);
    own.error_handler->SetIgnoreErrors(true);
    if (!own.Detect() && own.names.size() == quick.names.size()) {
      own.SetResultOptions();
      SnifferResult full(own.detected_types, own.names);
      if (file_schema.SchemasMatch(error, full, options.file_path, false)) {
        own_delimiter = dialect.delimiter;
        options.dialect_options = std::move(own_options.dialect_options);
        return full;
      }
    }
  }
  if (fits) {
    SetFileOptions(quick.state_machine->dialect_options);
    return std::move(quick);
  }
  const idx_t scan_start = options.dialect_options.skip_rows.GetValue();
  if (quick.state_machine &&
      quick.state_machine->dialect_options.skip_rows.GetValue() > scan_start) {
    CSVSniffer from_scan_start(options, file_options, buffer_manager,
                               default_null_to_varchar);
    auto same_start = from_scan_start.MinimalSniff(scan_start);
    if (!from_scan_start.error_handler->AnyErrors() &&
        file_schema.SchemasMatch(error, same_start, options.file_path, true)) {
      from_scan_start.SetFileOptions(same_start.state_machine->dialect_options);
      return std::move(same_start);
    }
  }
  auto full = SniffCSV();
  if (!file_options.AnySet() &&
      !file_schema.SchemasMatch(error, full, options.file_path, false) &&
      !options.ignore_errors.GetValue()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG(error));
  }
  return full;
}

std::optional<CSVError> CSVSniffer::Detect() {
  buffer_manager->sniffing = true;
  const auto reset_unpinned_compressed = [&] {
    if (buffer_manager->file_handle->compression_type !=
          FileCompressionType::UNCOMPRESSED &&
        buffer_manager->AnyBufferUnpinned()) {
      buffer_manager->ResetBufferManager();
    }
  };
  // 1. Dialect Detection
  if (auto error = DetectDialect()) {
    return error;
  }
  reset_unpinned_compressed();
  // 2. Type Detection
  if (auto error = DetectTypes()) {
    return error;
  }
  // 3. Type Refinement
  RefineTypes();
  // 4. Header Detection
  DetectHeader();
  // 5. Type Replacement
  ReplaceTypes();

  reset_unpinned_compressed();
  buffer_manager->sniffing = false;
  return std::nullopt;
}

SnifferResult CSVSniffer::SniffCSV(const bool force_match) {
  if (const auto undetected = Detect()) {
    error_handler->Error(*undetected, true);
  }
  if (best_candidate->error_handler->AnyErrors() &&
      !options.ignore_errors.GetValue() &&
      best_candidate->state_machine->dialect_options.state_machine_options
        .strict_mode.GetValue()) {
    best_candidate->error_handler->ErrorIfTypeExists(MAXIMUM_LINE_SIZE);
  }
  D_ASSERT(best_sql_types_candidates_per_column_idx.size() == names.size());
  // We are done, Set the CSV Options in the reference. Construct and return the
  // result.
  SetResultOptions();
  options.auto_detect = true;
  // Check if everything matches
  auto& error = options.sniffer_user_mismatch_error;
  if (set_columns.IsSet()) {
    // Columns and their types were set, let's validate they match
    if (options.dialect_options.header.GetValue()) {
      // If the header exists it should match
      auto& set_names = *set_columns.names;
      if (set_names.size() == names.size()) {
        bool match = true;
        for (idx_t i = 0; i < set_columns.Size(); i++) {
          if (!absl::EqualsIgnoreCase(set_names[i], names[i])) {
            absl::StrAppend(&error,
                            match ? "The Column names set by the user do not "
                                    "match the ones found by the sniffer. \n"
                                  : "",
                            "Column at position: ", i,
                            ", Set name: ", set_names[i].GetIdentifierName(),
                            ", Sniffed Name: ", names[i].GetIdentifierName(),
                            "\n");
            match = false;
          }
        }
      }
    }
    auto& set_types = *set_columns.types;
    if (detected_types.size() == set_columns.Size()) {
      bool match = true;
      for (idx_t i = 0; i < set_columns.Size(); i++) {
        if (set_types[i] != detected_types[i]) {
          absl::StrAppend(
            &error,
            match ? "The Column types set by the user do not match the ones "
                    "found by the sniffer. \n"
                  : "",
            "Column at position: ", i, " Set type: ", set_types[i].ToString(),
            " Sniffed type: ", detected_types[i].ToString(), "\n");
          detected_types[i] = set_types[i];
          manually_set[i] = true;
          match = false;
        }
      }
    }
  }
  if (!error.empty() && force_match) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG(error));
  }
  options.was_type_manually_set = manually_set;
  if (set_columns.IsSet()) {
    return SnifferResult(*set_columns.types, *set_columns.names);
  }
  return SnifferResult(detected_types, names);
}

}  // namespace duckdb
