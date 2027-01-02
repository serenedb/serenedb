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

#pragma once

#include <absl/synchronization/mutex.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/reader/set_columns.hpp"
#include "server/formats/csv/sniffer/header_value.hpp"
#include "server/formats/rows/range_lines.hpp"

namespace duckdb {

//! Object that holds information on how many lines each csv batch read.
class LinesPerBoundary {
 public:
  LinesPerBoundary() {}
  LinesPerBoundary(idx_t boundary_idx_p, idx_t lines_in_batch_p)
    : boundary_idx(boundary_idx_p), lines_in_batch(lines_in_batch_p) {}

  idx_t boundary_idx = 0;
  idx_t lines_in_batch = 0;
};

enum CSVErrorType : uint8_t {
  CAST_ERROR =
    0,  //! If when casting a value from string to the column type fails
  COLUMN_NAME_TYPE_MISMATCH =
    1,  //! If there is a mismatch between Column Names and Types
  TOO_FEW_COLUMNS = 2,      //! If the CSV has too few columns
  TOO_MANY_COLUMNS = 3,     //! If the CSV has too many  column
  UNTERMINATED_QUOTES = 4,  //! If a quote is not terminated
  SNIFFING = 5,  //! If something went wrong during sniffing and was not
                 //! possible to find suitable candidates
  MAXIMUM_LINE_SIZE =
    6,  //! Maximum line size was exceeded by a line in the CSV File
  NULLPADDED_QUOTED_NEW_VALUE = 7,  //! If the null_padding option is set, and
                                    //! we have quoted new values in parallel
  INVALID_ENCODING = 8,             //! If we have invalid UTF-8 encoded values
  INVALID_STATE = 9,  //! If our CSV Scanner ended up in an invalid state
};

class CSVError {
 public:
  CSVError() {}
  CSVError(std::string error_message, CSVErrorType type, idx_t column_idx,
           std::string csv_row, LinesPerBoundary error_info,
           idx_t row_byte_position, optional_idx byte_position,
           const CSVReaderOptions& reader_options, std::string_view fixes,
           std::string_view current_path);
  CSVError(std::string error_message_p, CSVErrorType type_p,
           LinesPerBoundary error_info_p)
    : error_message(std::move(error_message_p)),
      type(type_p),
      error_info(error_info_p) {}
  //! Produces error messages for column name -> type mismatch.
  static CSVError ColumnTypesError(
    const identifier_map_t<idx_t>& sql_types_per_column,
    std::span<const Identifier> names);
  //! Produces error messages for casting errors
  static CSVError CastError(const CSVReaderOptions& options,
                            std::string_view column_name,
                            std::string& cast_error, idx_t column_idx,
                            std::string& csv_row, LinesPerBoundary error_info,
                            idx_t row_byte_position, optional_idx byte_position,
                            LogicalTypeId type, std::string_view current_path);
  //! Produces error for when the line size exceeds the maximum line size option
  static CSVError LineSizeError(const CSVReaderOptions& options,
                                LinesPerBoundary error_info,
                                std::string& csv_row, idx_t byte_position,
                                std::string_view current_path);
  //! Produces error for when the state machine reaches an invalid state
  static CSVError InvalidState(const CSVReaderOptions& options,
                               idx_t current_column,
                               LinesPerBoundary error_info,
                               std::string& csv_row, idx_t row_byte_position,
                               optional_idx byte_position,
                               std::string_view current_path);
  //! Produces an error message for a dialect sniffing error.
  static CSVError SniffingError(const CSVReaderOptions& options,
                                std::string_view search_space,
                                idx_t max_columns_found,
                                SetColumns& set_columns, bool type_detection);
  //! Produces an error message for a header sniffing error.
  static CSVError HeaderSniffingError(
    const CSVReaderOptions& options,
    std::span<const HeaderValue> best_header_row, idx_t column_count,
    std::string_view delimiter);
  //! Produces error messages for unterminated quoted values
  static CSVError UnterminatedQuotesError(
    const CSVReaderOptions& options, idx_t current_column,
    LinesPerBoundary error_info, std::string& csv_row, idx_t row_byte_position,
    optional_idx byte_position, std::string_view current_path);
  //! Produces error for incorrect (e.g., smaller and lower than the predefined)
  //! number of columns in a CSV Line
  static CSVError IncorrectColumnAmountError(
    const CSVReaderOptions& state_machine, idx_t actual_columns,
    LinesPerBoundary error_info, std::string& csv_row, idx_t row_byte_position,
    optional_idx byte_position, std::string_view current_path);
  static CSVError InvalidUTF8(const CSVReaderOptions& options,
                              idx_t current_column, LinesPerBoundary error_info,
                              std::string& csv_row, idx_t row_byte_position,
                              optional_idx byte_position,
                              std::string_view current_path);

  idx_t GetBoundaryIndex() const { return error_info.boundary_idx; }

  //! We might want to remove newline in errors if we are doing them for the
  //! rejects tables
  static void RemoveNewLine(std::string& error);

  //! Actual error message
  std::string error_message;
  //! Full error message used in throws
  //! 1. The Actual error
  //! 2. How to fix it
  //! 3. Options that generated the error
  std::string full_error_message;
  //! Error Type
  CSVErrorType type{};
  bool copy_has_value = false;
  bool first_of_row = true;
  int errcode = 0;
  //! Column Index where error happened
  idx_t column_idx{};
  //! Original CSV row where error happened
  std::string csv_row;
  //! Line information regarding this error
  LinesPerBoundary error_info;
  //! Byte position of where the row starts
  idx_t row_byte_position{};
  //! Byte Position where error occurred.
  optional_idx byte_position;
  std::string detail;
  std::string hint;
  std::string copy_table;
  std::string copy_column;
  std::string copy_value;
};

struct RejectedRow {
  const CSVError* error = nullptr;
  std::string_view kind;
  idx_t line = 0;
};

class CSVErrorHandler {
 public:
  explicit CSVErrorHandler(bool ignore_errors_p = false,
                           idx_t reject_tolerance_p = 0,
                           bool ignore_malformed_p = true)
    : ignore_errors(ignore_errors_p),
      ignore_malformed(ignore_malformed_p),
      reject_tolerance(reject_tolerance_p) {}
  //! Throws the error
  void Error(const CSVError& csv_error, bool force_error = false);
  void Absorb(CSVErrorHandler& other);
  //! If we have a cached error, and we can now error, we error.
  void ErrorIfNeeded();
  //! Throw an error if there are any
  void ErrorIfAny();
  //! Throws an error if a given type exists
  void ErrorIfTypeExists(CSVErrorType error_type);
  //! Inserts a finished error info
  void Insert(idx_t boundary_idx, idx_t rows);
  //! Returns true if there are any errors
  bool AnyErrors();
  bool HasError(CSVErrorType error_type);
  CSVError GetFirstError(CSVErrorType error_type);

  void SetIgnoreErrors(bool ignore_errors);
  idx_t GetSize();

  irs::TrackedVector<RejectedRow> Rejected(idx_t limit);
  irs::TrackedVector<std::string> Skipped();
  std::string_view SkipReason() const {
    return skipped_malformed ? "errors" : "data type incompatibility";
  }

 private:
  //! Private methods should always be locked by parent method.
  //! If we should print the line of an error
  bool PrintLineNumber(const CSVError& error) const;
  //! Method that actually throws the error
  void ThrowError(const CSVError& csv_error);
  [[noreturn]] void Throw(const CSVError& csv_error);
  //! If we processed all boundaries before the one that error-ed
  bool CanGetLine(idx_t boundary_index) { return lines.Known(boundary_index); }
  idx_t EarliestError() const;
  //! Return the 1-indexed line number
  idx_t GetLineInternal(const LinesPerBoundary& error_info) {
    return lines.Line(error_info.boundary_idx, error_info.lines_in_batch);
  }
  void ThrowEarliestFailure(bool any);
  void ThrowOverRejectLimit();
  [[noreturn]] void ThrowCopyError(const CSVError& csv_error);
  //! CSV Error Handler Mutex
  absl::Mutex main_mutex;
  RangeLines lines;
  bool ignore_errors = false;
  bool ignore_malformed = true;
  bool print_line = true;
  bool skipped_malformed = false;
  idx_t reject_tolerance = 0;
  idx_t skipped_rows = 0;
  //! Set of errors
  irs::TrackedVector<CSVError> errors;
  irs::TrackedVector<CSVError> failures;
};

}  // namespace duckdb
