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

#include "server/formats/csv/reader/error.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/csv/read_csv.hpp"
#include "server/formats/csv/reader/file_scanner.hpp"
#include "server/formats/csv/rejects_table.hpp"

namespace duckdb {
namespace {

std::string_view StrictModeFix(const CSVReaderOptions& options) {
  return options.dialect_options.state_machine_options.strict_mode.GetValue()
           ? "* Disable the parser's strict mode (strict_mode=false) to allow "
             "reading rows that do not comply with the CSV standard.\n"
           : "";
}

template<typename T>
std::string SettingFix(std::string_view name, const CSVOption<T>& option,
                       std::string_view how_to_set) {
  return option.IsSetByUser()
           ? absl::StrCat("* ", name, " is set to '", option.FormatValue(),
                          "'. Consider unsetting it.\n")
           : absl::StrCat("* Set ", how_to_set, "\n");
}

std::string IgnoreErrorsFix(const CSVReaderOptions& options,
                            std::string_view purpose) {
  return options.ignore_errors.GetValue()
           ? std::string{}
           : absl::StrCat("* Enable ignore errors (ignore_errors=true) to ",
                          purpose, "\n");
}

std::string NullPaddingFix(const CSVReaderOptions& options,
                           std::string_view purpose) {
  return options.null_padding
           ? std::string{}
           : absl::StrCat("* Enable null padding (null_padding=true) to ",
                          purpose, "\n");
}

constexpr std::string_view kHowToSkip =
  "skip (skip=${n}) to skip ${n} lines at the top of the file";

int ErrcodeOf(CSVErrorType type) {
  switch (type) {
    case CAST_ERROR:
      return ERRCODE_INVALID_TEXT_REPRESENTATION;
    case COLUMN_NAME_TYPE_MISMATCH:
      return ERRCODE_UNDEFINED_COLUMN;
    case NULLPADDED_QUOTED_NEW_VALUE:
      return ERRCODE_FEATURE_NOT_SUPPORTED;
    case MAXIMUM_LINE_SIZE:
      return ERRCODE_PROGRAM_LIMIT_EXCEEDED;
    case INVALID_ENCODING:
      return ERRCODE_CHARACTER_NOT_IN_REPERTOIRE;
    case TOO_FEW_COLUMNS:
    case TOO_MANY_COLUMNS:
    case UNTERMINATED_QUOTES:
    case SNIFFING:
    case INVALID_STATE:
      return ERRCODE_BAD_COPY_FILE_FORMAT;
  }
}

}  // namespace

void CSVErrorHandler::ThrowCopyError(const CSVError& csv_error) {
  const auto context =
    CopyContext(absl::StrCat("COPY ", csv_error.copy_table),
                GetLineInternal(csv_error.error_info), csv_error.copy_column,
                csv_error.copy_has_value, csv_error.copy_value);
  duckdb::ThrowCopyError(csv_error.errcode, csv_error.error_message, context,
                         csv_error.detail, csv_error.hint);
}

void CSVErrorHandler::ThrowOverRejectLimit() {
  if (reject_tolerance == 0 || skipped_rows <= reject_tolerance) {
    return;
  }
  const auto& last = errors.back();
  const auto [line_end, reason] =
    last.errcode
      ? std::pair<std::string_view, std::string_view>{}
      : std::pair<std::string_view, std::string_view>{"\n", last.error_message};
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("skipped more than REJECT_LIMIT (", reject_tolerance,
                          ") rows due to ", SkipReason(), line_end, reason));
}

static idx_t EarliestOf(std::span<const CSVError> list) {
  RangeFailure first;
  idx_t earliest = 0;
  for (idx_t i = 0; i < list.size(); i++) {
    if (first.Fail(list[i].error_info.boundary_idx,
                   list[i].error_info.lines_in_batch)) {
      earliest = i;
    }
  }
  return earliest;
}

void CSVErrorHandler::ThrowEarliestFailure(bool any) {
  if (failures.empty()) {
    return;
  }
  const idx_t earliest = EarliestOf(failures);
  if (any || CanGetLine(failures[earliest].GetBoundaryIndex())) {
    Throw(failures[earliest]);
  }
}

irs::TrackedVector<std::string> CSVErrorHandler::Skipped() {
  absl::MutexLock parallel_lock(main_mutex);
  irs::TrackedVector<std::pair<idx_t, std::string>> rows;
  rows.reserve(errors.size());
  for (const auto& error : errors) {
    if (!error.first_of_row) {
      continue;
    }
    const auto line = GetLineInternal(error.error_info);
    rows.emplace_back(
      line,
      error.type == CSVErrorType::CAST_ERROR && error.copy_has_value
        ? absl::StrCat("skipping row due to data type incompatibility at line ",
                       line, " for column \"", error.copy_column, "\": \"",
                       error.copy_value, "\"")
        : absl::StrCat(
            "skipping row at line ", line, ": ",
            absl::StripTrailingAsciiWhitespace(error.error_message)));
  }
  absl::c_stable_sort(rows, [](const std::pair<idx_t, std::string>& a,
                               const std::pair<idx_t, std::string>& b) {
    return a.first < b.first;
  });
  irs::TrackedVector<std::string> result;
  result.reserve(rows.size());
  for (auto& row : rows) {
    result.push_back(std::move(row.second));
  }
  return result;
}

void CSVErrorHandler::ThrowError(const CSVError& csv_error) {
  const auto* earliest = &csv_error;
  if (PrintLineNumber(csv_error)) {
    // We stored a previous error here, we pick the one that happens the
    // earliest to throw
    auto line = GetLineInternal(csv_error.error_info);
    for (const auto& error : errors) {
      if (!CanGetLine(error.GetBoundaryIndex())) {
        continue;
      }
      const auto other = GetLineInternal(error.error_info);
      if (other < line) {
        earliest = &error;
        line = other;
      }
    }
  }
  Throw(*earliest);
}

void CSVErrorHandler::Throw(const CSVError& csv_error) {
  if (csv_error.errcode) {
    ThrowCopyError(csv_error);
  }
  std::string error;
  if (PrintLineNumber(csv_error)) {
    absl::StrAppend(&error, "CSV Error on Line: ",
                    GetLineInternal(csv_error.error_info), "\n");
    if (!csv_error.csv_row.empty()) {
      absl::StrAppend(&error, "Original Line: ", csv_error.csv_row, "\n");
    }
  }
  absl::StrAppend(&error, csv_error.full_error_message.empty()
                            ? csv_error.error_message
                            : csv_error.full_error_message);
  THROW_SQL_ERROR(ERR_CODE(ErrcodeOf(csv_error.type)), ERR_MSG(error));
}

idx_t CSVErrorHandler::EarliestError() const { return EarliestOf(errors); }

void CSVErrorHandler::Absorb(CSVErrorHandler& other) {
  irs::TrackedVector<CSVError> taken;
  {
    absl::MutexLock other_lock(other.main_mutex);
    std::swap(taken, other.errors);
  }
  for (auto& error : taken) {
    Error(error);
  }
}

void CSVErrorHandler::Error(const CSVError& csv_error, bool force_error) {
  absl::MutexLock parallel_lock(main_mutex);
  if (ignore_errors && !ignore_malformed &&
      csv_error.type != CSVErrorType::CAST_ERROR) {
    failures.push_back(csv_error);
    ThrowEarliestFailure(false);
    return;
  }
  if (!force_error &&
      (ignore_errors || (PrintLineNumber(csv_error) &&
                         !CanGetLine(csv_error.GetBoundaryIndex())))) {
    // We store this error, we can't throw it now, or we are ignoring it
    errors.push_back(csv_error);
    if (ignore_errors) {
      skipped_rows += csv_error.first_of_row;
      skipped_malformed |= csv_error.type != CSVErrorType::CAST_ERROR;
      ThrowOverRejectLimit();
    }
    return;
  }
  if (!force_error && !errors.empty()) {
    errors.push_back(csv_error);
    ThrowError(errors[EarliestError()]);
  }
  ThrowError(csv_error);
}

void CSVErrorHandler::ErrorIfNeeded() {
  absl::MutexLock parallel_lock(main_mutex);
  ThrowEarliestFailure(false);
  ThrowOverRejectLimit();
  if (ignore_errors || errors.empty()) {
    // Nothing to error
    return;
  }
  auto& earliest = errors[EarliestError()];
  if (CanGetLine(earliest.error_info.boundary_idx)) {
    ThrowError(earliest);
  }
}

void CSVErrorHandler::ErrorIfAny() {
  absl::MutexLock parallel_lock(main_mutex);
  ThrowEarliestFailure(true);
  if (ignore_errors || errors.empty()) {
    // Nothing to error
    return;
  }
  auto& earliest = errors[EarliestError()];
  if (!CanGetLine(earliest.error_info.boundary_idx)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Failed to get error information for boundary index"));
  }
  ThrowError(earliest);
}

void CSVErrorHandler::ErrorIfTypeExists(CSVErrorType error_type) {
  absl::MutexLock parallel_lock(main_mutex);
  for (auto& error : errors) {
    if (error.type == error_type) {
      // If it's a maximum line size error, we can do it now.
      ThrowError(error);
    }
  }
}

void CSVErrorHandler::Insert(idx_t boundary_idx, idx_t rows) {
  absl::MutexLock parallel_lock(main_mutex);
  lines.Add(boundary_idx, rows);
}

bool CSVErrorHandler::AnyErrors() {
  absl::MutexLock parallel_lock(main_mutex);
  return !errors.empty();
}

bool CSVErrorHandler::HasError(const CSVErrorType error_type) {
  absl::MutexLock parallel_lock(main_mutex);
  for (const auto& er : errors) {
    if (er.type == error_type) {
      return true;
    }
  }
  return false;
}

CSVError CSVErrorHandler::GetFirstError(CSVErrorType error_type) {
  absl::MutexLock parallel_lock(main_mutex);
  for (const auto& er : errors) {
    if (er.type == error_type) {
      return er;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("CSVErrorHandler::GetFirstError was called without "
                          "having an appropriate error type"));
}

idx_t CSVErrorHandler::GetSize() {
  absl::MutexLock parallel_lock(main_mutex);
  return errors.size();
}

irs::TrackedVector<RejectedRow> CSVErrorHandler::Rejected(idx_t limit) {
  absl::MutexLock lock{&main_mutex};
  irs::TrackedVector<RejectedRow> rows;
  for (const auto& error : errors) {
    const auto kind = RejectedErrorName(error.type);
    if (kind.empty()) {
      continue;
    }
    if (limit != 0 && rows.size() == limit) {
      break;
    }
    rows.emplace_back(&error, kind, GetLineInternal(error.error_info));
  }
  return rows;
}

void CSVErrorHandler::SetIgnoreErrors(bool ignore_errors_p) {
  absl::MutexLock parallel_lock(main_mutex);
  ignore_errors = ignore_errors_p;
}

CSVError::CSVError(std::string error_message_p, CSVErrorType type_p,
                   idx_t column_idx_p, std::string csv_row_p,
                   LinesPerBoundary error_info_p, idx_t row_byte_position,
                   optional_idx byte_position_p,
                   const CSVReaderOptions& reader_options,
                   std::string_view fixes, std::string_view current_path)
  : error_message(std::move(error_message_p)),
    type(type_p),
    column_idx(column_idx_p),
    csv_row(std::move(csv_row_p)),
    error_info(error_info_p),
    row_byte_position(row_byte_position),
    byte_position(byte_position_p) {
  // What were the options
  if (reader_options.ignore_errors.GetValue()) {
    RemoveNewLine(error_message);
  }
  // Cap the csv row for performance reasons.
  if (reader_options.rejects_line_size_limit > 0 &&
      csv_row.size() > reader_options.rejects_line_size_limit) {
    csv_row.erase(csv_row.begin() + NumericCast<int64_t>(
                                      reader_options.rejects_line_size_limit),
                  csv_row.end());
    // truncating might add invalid UTF8 at the tail end - make it valid again
    csv_row.resize(
      irs::utf8_utils::MakeValid(csv_row.data(), csv_row.size(), '.'));
  }
  full_error_message =
    absl::StrCat(error_message, "\n", fixes, "\n",
                 reader_options.ToString(current_path), "\n");
}

CSVError CSVError::ColumnTypesError(
  const identifier_map_t<idx_t>& sql_types_per_column,
  std::span<const Identifier> names) {
  const NameIndex known{names};
  std::string missing;
  for (const auto& [written, _] : sql_types_per_column) {
    if (!known.FindListed(written)) {
      absl::StrAppend(&missing, missing.empty() ? "\"" : ",\"", written, "\"");
    }
  }
  if (!missing.empty()) {
    missing = absl::StrCat("COLUMN_TYPES error: Columns with names: ", missing,
                           " do not exist in the CSV File");
  }
  return CSVError(std::move(missing), COLUMN_NAME_TYPE_MISMATCH, {});
}

void CSVError::RemoveNewLine(std::string& error) {
  const auto begin = error.find_first_not_of('\n');
  if (begin == std::string::npos) {
    return;
  }
  error.resize(std::min(error.find('\n', begin), error.size()));
  error.erase(0, begin);
}

CSVError CSVError::CastError(const CSVReaderOptions& options,
                             std::string_view column_name,
                             std::string& cast_error, idx_t column_idx,
                             std::string& csv_row, LinesPerBoundary error_info,
                             idx_t row_byte_position,
                             optional_idx byte_position, LogicalTypeId type,
                             std::string_view current_path) {
  auto error = absl::StrCat("Error when converting column \"", column_name,
                            "\". ", cast_error, "\n");
  const auto type_name = magic_enum::enum_name(type);
  const auto how_to_fix_it =
    options.WasTypeManuallySet(column_idx)
      ? absl::StrCat("Column ", column_name, " is being converted as type ",
                     type_name,
                     "\nThis type was either manually set or derived from an "
                     "existing table. Select a different "
                     "type to correctly parse this column.\n"
                     "* Check whether the null string value is set correctly "
                     "(e.g., nullstr = 'N/A')\n")
      : absl::StrCat("Column ", column_name, " is being converted as type ",
                     type_name,
                     "\nThis type was auto-detected from the CSV "
                     "file.\nPossible solutions:\n"
                     "* Override the type for this column manually by setting "
                     "the type explicitly, e.g., "
                     "types={'",
                     column_name,
                     "': 'VARCHAR'}\n"
                     "* Set the sample size to a larger value to enable the "
                     "auto-detection to scan more "
                     "values, e.g., sample_size=-1\n"
                     "* Use a COPY statement to automatically derive types "
                     "from an existing table.\n"
                     "* Check whether the null string value is set correctly "
                     "(e.g., nullstr = 'N/A')\n");
  return CSVError(std::move(error), CAST_ERROR, column_idx, csv_row, error_info,
                  row_byte_position, byte_position, options, how_to_fix_it,
                  current_path);
}

CSVError CSVError::LineSizeError(const CSVReaderOptions& options,
                                 LinesPerBoundary error_info,
                                 std::string& csv_row, idx_t byte_position,
                                 std::string_view current_path) {
  auto error =
    absl::StrCat("Maximum line size of ", options.maximum_line_size.GetValue(),
                 " bytes exceeded. Actual Size:", csv_row.size(), " bytes.\n");
  const auto how_to_fix_it = absl::StrCat(
    "Possible Solution: Change the maximum length size, e.g., max_line_size=",
    csv_row.size() + 2, "\n");

  return CSVError(std::move(error), MAXIMUM_LINE_SIZE, 0, csv_row, error_info,
                  byte_position, byte_position, options, how_to_fix_it,
                  current_path);
}

CSVError CSVError::InvalidState(const CSVReaderOptions& options,
                                idx_t current_column,
                                LinesPerBoundary error_info,
                                std::string& csv_row, idx_t row_byte_position,
                                optional_idx byte_position,
                                std::string_view current_path) {
  const auto strict_mode = StrictModeFix(options);
  const auto how_to_fix_it =
    absl::StrCat(strict_mode.empty() ? "" : "Possible fixes:\n", strict_mode);
  return CSVError(
    "The CSV Parser state machine reached an invalid state.\nThis can happen "
    "when is not possible to "
    "parse your CSV File with the given options, or the CSV File is not RFC "
    "4180 compliant ",
    INVALID_STATE, current_column, csv_row, error_info, row_byte_position,
    byte_position, options, how_to_fix_it, current_path);
}
CSVError CSVError::HeaderSniffingError(
  const CSVReaderOptions& options, std::span<const HeaderValue> best_header_row,
  const idx_t column_count, std::string_view delimiter) {
  return CSVError(
    absl::StrCat(
      "Error when sniffing file \"", options.file_path,
      "\".\nIt was not possible to detect the CSV Header, due to the header "
      "having less columns than expected\n"
      "Number of expected columns: ",
      column_count, ". Actual number of columns ", best_header_row.size(),
      "\nDetected row as Header:\n",
      absl::StrJoin(best_header_row, absl::StrCat(delimiter, " "),
                    [](std::string* out, const HeaderValue& value) {
                      out->append(value.is_null ? std::string_view{"NULL"}
                                                : value.value);
                    }),
      "\nPossible fixes:\n", StrictModeFix(options),
      SettingFix("Header", options.dialect_options.header,
                 "header (header = true) if your CSV has a header, or "
                 "(header = false) if it doesn't"),
      SettingFix("Skip", options.dialect_options.skip_rows, kHowToSkip),
      IgnoreErrorsFix(options, "ignore potential errors"),
      NullPaddingFix(options, "pad missing columns with NULL values")),
    SNIFFING, {});
}

CSVError CSVError::SniffingError(const CSVReaderOptions& options,
                                 std::string_view search_space,
                                 idx_t max_columns_found,
                                 SetColumns& set_columns, bool type_detection) {
  const auto& marks = options.dialect_options.state_machine_options;
  auto error = absl::StrCat(
    "Error when sniffing file \"", options.file_path,
    "\".\nIt was not possible to automatically detect the CSV parsing ",
    type_detection ? "types" : "dialect", "\nThe search space used was:\n",
    search_space, "Encoding: ", options.encoding, "\nPossible fixes:\n",
    StrictModeFix(options),
    options.columns_set
      ? absl::StrCat("* Columns are set as: \"", set_columns.ToString(),
                     "\", and they contain: ", set_columns.Size(),
                     " columns. It does not match the number of columns found "
                     "by the sniffer: ",
                     max_columns_found,
                     ". Verify the columns parameter is correctly set.\n")
      : std::string{},
    "* Make sure you are using the correct file encoding. If not, set it "
    "(e.g., encoding = 'utf-16').\n",
    SettingFix("Delimiter", marks.delimiter, "delimiter (e.g., delim=',')"),
    SettingFix("Quote", marks.quote, "quote (e.g., quote='\"')"),
    SettingFix("Escape", marks.escape, "escape (e.g., escape='\"')"),
    SettingFix("Comment", marks.comment, "comment (e.g., comment='#')"),
    SettingFix("Skip", options.dialect_options.skip_rows, kHowToSkip),
    IgnoreErrorsFix(options, "ignore potential errors"),
    NullPaddingFix(options, "pad missing columns with NULL values"),
    "* Check you are using the correct file compression, otherwise set it "
    "(e.g., compression = 'zstd')\n"
    "* Be sure that the maximum line size is set to an appropriate value, "
    "otherwise set it (e.g., "
    "max_line_size=10000000)\n");
  return CSVError(std::move(error), SNIFFING, {});
}

CSVError CSVError::UnterminatedQuotesError(
  const CSVReaderOptions& options, idx_t current_column,
  LinesPerBoundary error_info, std::string& csv_row, idx_t row_byte_position,
  optional_idx byte_position, std::string_view current_path) {
  const auto how_to_fix_it = absl::StrCat(
    "Possible fixes:\n", StrictModeFix(options),
    "* Enable ignore errors (ignore_errors=true) to skip this row\n"
    "* Set quote to empty or to a different value (e.g., quote='')\n");
  return CSVError("Value with unterminated quote found.\n", UNTERMINATED_QUOTES,
                  current_column, csv_row, error_info, row_byte_position,
                  byte_position, options, how_to_fix_it, current_path);
}

CSVError CSVError::IncorrectColumnAmountError(
  const CSVReaderOptions& options, idx_t actual_columns,
  LinesPerBoundary error_info, std::string& csv_row, idx_t row_byte_position,
  optional_idx byte_position, std::string_view current_path) {
  // We don't have a fix for this
  const auto how_to_fix_it =
    absl::StrCat("Possible fixes:\n", StrictModeFix(options),
                 NullPaddingFix(options, "replace missing values with NULL"),
                 IgnoreErrorsFix(options, "skip this row"));
  // How many columns were expected and how many were found
  auto error = absl::StrCat(
    "Expected Number of Columns: ", options.dialect_options.num_cols,
    " Found: ", actual_columns + 1);
  idx_t byte_pos =
    byte_position.GetIndex() == 0 ? 0 : byte_position.GetIndex() - 1;
  if (actual_columns >= options.dialect_options.num_cols) {
    return CSVError(std::move(error), TOO_MANY_COLUMNS, actual_columns, csv_row,
                    error_info, row_byte_position, byte_pos, options,
                    how_to_fix_it, current_path);
  } else {
    return CSVError(std::move(error), TOO_FEW_COLUMNS, actual_columns, csv_row,
                    error_info, row_byte_position, byte_pos, options,
                    how_to_fix_it, current_path);
  }
}

CSVError CSVError::InvalidUTF8(const CSVReaderOptions& options,
                               idx_t current_column,
                               LinesPerBoundary error_info,
                               std::string& csv_row, idx_t row_byte_position,
                               optional_idx byte_position,
                               std::string_view current_path) {
  return CSVError(
    absl::StrCat(
      "Invalid unicode (byte sequence mismatch) detected. This file is not ",
      options.encoding, " encoded.\n"),
    INVALID_ENCODING, current_column, csv_row, error_info, row_byte_position,
    byte_position, options,
    "Possible Solution: Set the correct encoding, if available, to read this "
    "CSV File (e.g., encoding='UTF-16')\n"
    "Possible Solution: Enable ignore errors (ignore_errors=true) to skip this "
    "row\n",
    current_path);
}

bool CSVErrorHandler::PrintLineNumber(const CSVError& error) const {
  if (!print_line) {
    return false;
  }
  if (error.errcode) {
    return true;
  }
  switch (error.type) {
    case CAST_ERROR:
    case UNTERMINATED_QUOTES:
    case TOO_FEW_COLUMNS:
    case TOO_MANY_COLUMNS:
    case MAXIMUM_LINE_SIZE:
    case NULLPADDED_QUOTED_NEW_VALUE:
    case INVALID_ENCODING:
      return true;
    default:
      return false;
  }
}

}  // namespace duckdb
