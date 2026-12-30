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

#include <map>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/formats/csv/reader/schema.hpp"
#include "server/formats/csv/reader/state_machine.hpp"
#include "server/formats/csv/sniffer/header_value.hpp"
#include "server/formats/csv/sniffer/result.hpp"
#include "server/formats/csv/sniffer/scanner.hpp"

namespace duckdb {

struct DateTimestampSniffing {
  bool initialized = false;
  bool had_match = false;
  std::vector<std::string> format;
  std::string generated_separator;
  std::vector<std::string> generated;
  std::vector<const StrpTimeFormat*> generated_formats;
};

struct QuoteEscapeCombination {
  QuoteEscapeCombination(char quote, char escape)
    : quote(quote), escape(escape) {}
  char quote;
  char escape;
};

//! Current stats of candidate analysis
struct CandidateStats {
  //! Best Number of consistent rows (i.e., presenting all columns)
  idx_t best_consistent_rows = 0;
  //! If padding was necessary (i.e., rows are missing some columns, how many)
  idx_t prev_padding_count = 0;
  //! Min number of ignored rows
  idx_t min_ignored_rows = 0;
};

//! All the options that will be used to sniff the dialect of the CSV file
struct DialectCandidates {
  //! The constructor populates all of our the options that will be used in our
  //! sniffer search space
  explicit DialectCandidates(const CSVStateMachineOptions& options);

  //! Static functions to get defaults of the search space
  static std::vector<std::string> GetDefaultDelimiter();
  //! Default Quote/Escape combinations in priority order
  static std::vector<QuoteEscapeCombination> GetDefaultQuoteEscapeCombination();

  static std::vector<char> GetDefaultComment();

  std::string Print();

  //! Candidates for the delimiter
  std::vector<std::string> delim_candidates;
  //! Candidates for the comment
  std::vector<char> comment_candidates;
  //! Candidates for combinations of quotes and escapes
  std::vector<QuoteEscapeCombination> quote_escape_candidates;
};

//! Struct used to know if we have a date or timestamp type already identified
//! in this CSV File
struct HasType {
  bool date = false;
  bool timestamp = false;
};

//! Sniffer that detects Header, Dialect and Types of CSV Files
class CSVSniffer {
 public:
  explicit CSVSniffer(CSVReaderOptions& options_p,
                      const MultiFileOptions& file_options,
                      std::shared_ptr<CSVBufferManager> buffer_manager_p,
                      bool default_null_to_varchar = true);

  //! Main method that sniffs the CSV file, returns the types, names and options
  //! as a result CSV Sniffing consists of five steps:
  //! 1. Dialect Detection: Generate the CSV Options (delimiter, quote, escape,
  //! etc.)
  //! 2. Type Detection: Figures out the types of the columns (For one chunk)
  //! 3. Type Refinement: Refines the types of the columns for the remaining
  //! chunks
  //! 4. Header Detection: Figures out if  the CSV file has a header and
  //! produces the names of the columns
  //! 5. Type Replacement: Replaces the types of the columns if the user
  //! specified them
  SnifferResult SniffCSV(bool force_match = false);

  //! I call it adaptive, since that's a sexier term.
  //! In practice this function sniffs up to STANDARD_VECTOR_SIZE rows to verify
  //! if a header exists and determine the data types. It does this considering
  //! a priorly set CSV schema. If there is a mismatch of the schema it runs the
  //! full on blazing all guns sniffer, if that still fails it tells the user to
  //! union_by_name. It returns the projection order.
  SnifferResult AdaptiveSniff(const CSVSchema& file_schema);

  //! Function that sniffs up to STANDARD_VECTOR_SIZE rows to detect a header
  //! and data types
  AdaptiveSnifferResult MinimalSniff(optional_idx skip = optional_idx());

  static NewLineIdentifier DetectNewLineDelimiter(
    CSVBufferManager& buffer_manager, CSVStateMachineOptions dialect);

  //! If a string_t value can be cast to a type
  static bool CanYouCastIt(ClientContext& context, const string_t value,
                           const LogicalType& type,
                           const DialectOptions& dialect_options,
                           const bool is_null, const char decimal_separator,
                           const char thousands_separator,
                           std::string& number_buffer);
  static bool CanYouCastBignum(const char* value_ptr, idx_t value_size);
  static ValueParseContext StrictParseContext(
    const DialectOptions& dialect_options, char decimal_separator);

  idx_t LinesSniffed() const { return lines_sniffed; }

  bool EmptyOrOnlyHeader() const;

 private:
  //! If all our candidates failed due to lines being bigger than the max line
  //! size.
  bool all_fail_max_line_size = true;
  bool best_candidate_is_strict = false;
  //! If when finding a SQLNULL type in type detection we default it to varchar
  const bool default_null_to_varchar;
  //! If the file only has a header
  bool single_row_file = false;
  CSVError line_error;
  //! Highest number of columns found
  idx_t max_columns_found = 0;
  idx_t max_columns_found_error = 0;
  //! Current Candidates being considered
  std::vector<CsvDialectCandidate> candidates;
  //! Reference to original CSV Options, it will be modified as a result of the
  //! sniffer.
  CSVReaderOptions& options;
  //! The multi-file reader options
  const MultiFileOptions& file_options;
  //! Buffer being used on sniffer
  std::shared_ptr<CSVBufferManager> buffer_manager;
  //! Information regarding columns that were set by user/query
  SetColumns set_columns;
  std::shared_ptr<CSVErrorHandler> error_handler;
  std::shared_ptr<CSVErrorHandler> detection_error_handler;
  //! Number of lines sniffed in this sniffer
  idx_t lines_sniffed{0};
  std::optional<CSVError> Detect();
  HasType DetectedDates() const;
  //! Sets the result options
  void SetResultOptions() const;
  void SetFileOptions(const DialectOptions& sniffed) const;
  idx_t RowsPerFile() const;
  std::unique_ptr<CsvSniffScanner> FileScanner(idx_t columns, idx_t skip_rows,
                                               CsvSniffMode mode) const;
  idx_t LinesAboveRows(idx_t columns) const;
  bool MatchesColumns(std::span<const CSVColumnInfo> columns) const;
  bool TypesMatch(CsvSniffScanner& scanner,
                  std::span<const CSVColumnInfo> columns, idx_t rows) const;
  CsvSniffColumn SniffColumnOf(const LogicalType& type) const;

  //! ------------------------------------------------------//
  //! ----------------- Dialect Detection ----------------- //
  //! ------------------------------------------------------//
  //! First phase of auto detection: detect CSV dialect (i.e. delimiter, quote
  //! rules, etc)
  std::optional<CSVError> DetectDialect();
  //! Functions called in the main DetectDialect(); function
  //! 1. Generates the search space candidates for the dialects
  std::vector<CsvDialectCandidate> GenerateSearchSpace(
    const DialectCandidates& dialect_candidates) const;
  void ShareCounters(std::span<CsvDialectCandidate> search_space,
                     const CsvCandidateBytes& bytes) const;

  //! 2. Analyzes if a dialect candidate is a good candidate to be considered,
  //! if so, it adds it to the candidates
  void AnalyzeDialectCandidate(CsvDialectCandidate candidate,
                               CandidateStats& stats);
  CsvSampleShape SampleShape(const CsvColumnCounts& counts);
  //! 3. Refine Candidates over remaining chunks
  void RefineCandidates(CsvCandidateBytes& bytes);

  //! Checks if candidate still produces good values for the next chunk
  bool RefineCandidateNextChunk(const CsvColumnCounts& counts) const;

  //! ------------------------------------------------------//
  //! ------------------- Type Detection ------------------ //
  //! ------------------------------------------------------//
  //! Second phase of auto-detection: detect types, format template candidates
  //! ordered by descending specificity (~ from high to low)
  std::optional<CSVError> DetectTypes();
  //! Change the date format for the type to the string
  //! Try to cast a string value to the specified sql type
  void SetDateFormat(CSVStateMachine& candidate,
                     const std::string& format_specifier,
                     const LogicalTypeId& sql_type);
  const StrpTimeFormat& ParsedDateFormat(const std::string& format_specifier);
  void GenerateDateFormats(DateTimestampSniffing& format_candidate,
                           const std::string& separator,
                           LogicalTypeId sql_type);

  //! Function that initialized the necessary variables used for date and
  //! timestamp detection
  void InitializeDateAndTimeStampDetection(const std::string& separator,
                                           const LogicalType& sql_type);
  //! Sets user defined date and time formats (if any)
  void SetUserDefinedDateTimeFormat(CSVStateMachine& candidate);
  //! Functions that performs detection for date and timestamp formats
  void DetectDateAndTimeStampFormats(CSVStateMachine& candidate,
                                     const LogicalType& sql_type,
                                     const std::string& separator,
                                     const string_t& dummy_val);
  idx_t FirstUnsettledValue(const LogicalType& type,
                            const CSVStateMachine& state_machine,
                            const string_t* values,
                            const ValidityMask& validity, idx_t row,
                            idx_t end) const;
  void FollowKnownDateOrder(
    const DataChunk& data_chunk,
    const irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
      info_sql_types_candidates,
    idx_t start_idx_detection, CSVStateMachine& state_machine);
  //! Sniffs the types from a data chunk
  void SniffTypes(DataChunk& data_chunk, CSVStateMachine& state_machine,
                  irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
                    info_sql_types_candidates,
                  idx_t start_idx_detection);

  //! Variables for Type Detection
  irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>
    best_sql_types_candidates_per_column_idx;
  std::unique_ptr<CsvSniffScanner> best_candidate;
  std::vector<HeaderValue> best_header_row;
  //! Variable used for sniffing date and timestamp
  std::map<LogicalTypeId, DateTimestampSniffing> format_candidates;
  irs::containers::NodeHashMap<std::string, StrpTimeFormat> parsed_date_formats;

  //! ------------------------------------------------------//
  //! ------------------ Type Refinement ------------------ //
  //! ------------------------------------------------------//
  void RefineTypes();
  bool TryCastVector(const Vector& vector, idx_t size, const LogicalType& type,
                     const DialectOptions& dialect) const;
  std::vector<LogicalType> detected_types;
  //! ------------------------------------------------------//
  //! ------------------ Header Detection ----------------- //
  //! ------------------------------------------------------//
  void DetectHeader();
  static std::vector<HeaderValue> FirstRow(const DataChunk& chunk);
  bool HeaderMatches(CsvSniffScanner& scanner,
                     std::span<const CSVColumnInfo> columns) const;
  static bool DetectHeaderWithSetColumn(ClientContext& context,
                                        std::span<HeaderValue> best_header_row,
                                        const SetColumns& set_columns,
                                        CSVReaderOptions& options);
  static std::vector<Identifier> DetectHeaderInternal(
    ClientContext& context, std::span<HeaderValue> best_header_row,
    CSVStateMachine& state_machine, const SetColumns& set_columns,
    irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
      best_sql_types_candidates_per_column_idx,
    CSVReaderOptions& options, const MultiFileOptions& file_options,
    CSVErrorHandler& error_handler);
  std::vector<Identifier> names;

  //! ------------------------------------------------------//
  //! ------------------ Type Replacement ----------------- //
  //! ------------------------------------------------------//
  void ReplaceTypes();
  std::vector<bool> manually_set;
};

}  // namespace duckdb
