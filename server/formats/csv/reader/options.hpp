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

#include <magic_enum/magic_enum.hpp>
#include <map>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "server/formats/copy/from.hpp"
#include "server/formats/csv/reader/buffer.hpp"
#include "server/formats/csv/reader/option.hpp"
#include "server/formats/csv/reader/set_columns.hpp"
#include "server/formats/csv/reader/state_machine_options.hpp"
#include "server/formats/multi_file/options.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/function/scalar/date/strftime_format.hpp"

namespace duckdb {

struct DialectOptions {
  CSVStateMachineOptions state_machine_options;
  //! Expected number of columns
  idx_t num_cols = 0;
  //! Whether the file has a header line
  CSVOption<bool> header = false;
  //! The date format to use (if any is specified)
  std::map<LogicalTypeId, CSVOption<StrpTimeFormat>> date_format = {
    {LogicalTypeId::DATE, {}}, {LogicalTypeId::TIMESTAMP, {}}};
  //! How many leading rows to skip
  CSVOption<idx_t> skip_rows = 0;
  idx_t rows_until_header = 0;
};

struct CSVReaderOptions {
  //===--------------------------------------------------------------------===//
  // CommonCSVOptions
  //===--------------------------------------------------------------------===//
  //! See struct above.
  DialectOptions dialect_options;
  //! Whether we should ignore InvalidInput errors
  CSVOption<bool> ignore_errors = false;
  //! Whether we store CSV Errors in the rejects table or not
  CSVOption<bool> store_rejects = false;
  ValueRendering rendering = ValueRendering::NATIVE;
  //! Option to convert quoted values to NULL values
  bool allow_quoted_nulls = true;
  bool postgres_quoting = false;
  bool header_match = false;
  bool has_default = false;
  bool skip_bad_values = false;
  //! If the names and types were set by the columns parameter
  bool columns_set = false;
  //! Whether header names shall be normalized
  bool normalize_names = false;
  bool escape_sequences = false;
  //! Consider all columns to be of type varchar
  bool all_varchar = false;
  //! Whether to automatically detect dialect and datatypes
  bool auto_detect = true;
  //! Whether  to pad rows that do not have enough columns with NULL values
  bool null_padding = false;
  //! If we should attempt to run parallel scanning over one file
  bool parallel = true;
  //! If this reader is a multifile reader
  bool multi_file_reader = false;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
  //! Thousands separator option (to be able to accept "100,000.220" as a double
  //! or decimal.
  char thousands_separator = '\0';
  CopyLogVerbosity log_verbosity = CopyLogVerbosity::SILENT;
  std::string default_str;
  idx_t reject_limit = 0;
  static_assert(magic_enum::enum_count<CopyOptionId>() <= 64);
  uint64_t given = 0;

  //! Rejects table name (Name of the table the store rejects errors)
  CSVOption<std::string> rejects_table_name = {"reject_errors"};
  //! Rejects Scan name  (Name of the table the store rejects scans)
  CSVOption<std::string> rejects_scan_name = {"reject_scans"};
  //! Rejects table entry limit (0 = no limit)
  idx_t rejects_limit = 0;
  //! Rejects line size limit (0 = no limit)
  idx_t rejects_line_size_limit = 10000;
  std::shared_ptr<const CopyFromRules> copy;
  //! Number of samples to buffer
  idx_t buffer_sample_size = static_cast<idx_t>(STANDARD_VECTOR_SIZE * 50);
  //! Specifies the strings that represents a null value
  std::vector<std::string> null_str = {""};
  //! Whether file is compressed or not, and if so which compression type
  //! AUTO_DETECT (default; infer from file extension)
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;

  //===--------------------------------------------------------------------===//
  // CSVAutoOptions
  //===--------------------------------------------------------------------===//
  //! SQL Type list mapping of name to SQL type index in sql_type_list
  identifier_map_t<idx_t> sql_types_per_column;
  //! User-defined SQL type list
  std::vector<LogicalType> sql_type_list;
  //! User-defined name list
  std::vector<Identifier> name_list;
  //! Types considered as candidates for auto-detection ordered by ascending
  //! specificity (~ from low to high)
  std::vector<LogicalType> auto_type_candidates = {
    LogicalType::VARCHAR,   LogicalType::DOUBLE, LogicalType::BIGNUM,
    LogicalType::HUGEINT,   LogicalType::BIGINT, LogicalType::TIMESTAMP_TZ,
    LogicalType::TIMESTAMP, LogicalType::DATE,   LogicalType::TIME,
    LogicalType::BOOLEAN,   LogicalType::SQLNULL};
  //! In case the sniffer found a mismatch error from user defined types or
  //! dialect
  std::string sniffer_user_mismatch_error;
  //! In case the sniffer found a mismatch error from user defined types or
  //! dialect
  std::vector<bool> was_type_manually_set;
  //===--------------------------------------------------------------------===//
  // ReadCSVOptions
  //===--------------------------------------------------------------------===//
  //! Maximum CSV line size: specified because if we reach this amount, we
  //! likely have wrong delimiters (default: 2MB) note that this is the
  //! guaranteed line length that will succeed, longer lines may be accepted if
  //! slightly above
  static constexpr idx_t max_line_size_default = 2000000;
  CSVOption<idx_t> maximum_line_size = max_line_size_default;
  //! True, if column with that index must skip null check
  CopyColumns force_not_null_columns;
  //! True, if column with that index must skip null check
  std::vector<bool> force_not_null;
  CopyColumns force_null_columns;
  std::vector<bool> force_null;
  //! Result size of sniffing phases
  static constexpr idx_t sniff_size = 2048;

  //! In case this is a glob or list of multiple files, how many shall be used
  //! to sniff. -1 means all
  int64_t files_to_sniff = 10;

  //! Number of sample chunks used in auto-detection
  idx_t sample_size_chunks = 20480 / sniff_size;
  //! The file path of the CSV file to read
  std::string file_path;
  //! Buffer Size (Parallel Scan)
  CSVOption<idx_t> buffer_size_option =
    CSVBuffer::ROWS_PER_BUFFER * max_line_size_default;
  //! Decimal separator when reading as numeric
  std::string decimal_separator = ".";

  //! By default, our encoding is always UTF-8
  std::string encoding = "utf-8";
  //! User defined parameters
  identifier_tree_t<std::string> user_defined_parameters;

  //! Returns a list of user-defined parameters in string format
  std::string GetUserDefinedParameters() const;

  void SetHeader(bool input) { this->dialect_options.header.Set(input); }

  idx_t GetSkipRows() const {
    return NumericCast<idx_t>(this->dialect_options.skip_rows.GetValue());
  }

  bool Given(CopyOptionId id) const {
    return (given >> std::to_underlying(id) & 1) != 0;
  }

  bool PostgresRows() const { return escape_sequences || postgres_quoting; }

  bool SkipsRows() const { return ignore_errors.GetValue() || skip_bad_values; }

  bool SkipsSilently() const;

  //! How many skipped rows we tolerate before failing the scan (0 = no limit)
  idx_t RejectTolerance() const;

  void ApplyOption(const CsvOptionValue& option,
                   std::span<const Identifier> expected_names);
  void SetDateFormat(LogicalTypeId type, std::string_view format);
  void CheckMarks() const;
  void FromNamedParameters(const named_argument_map_t& in,
                           ClientContext& context,
                           MultiFileOptions& file_options);
  void ParseOption(ClientContext& context, const Identifier& key,
                   const Value& val);
  //! Verify options are not conflicting
  void Verify(MultiFileOptions& file_options);

  std::string ToString(std::string_view current_file_path) const;
  //! If the type for column with idx i was manually set
  bool WasTypeManuallySet(idx_t i) const;
  std::vector<optional_idx> TypesByName(
    const std::vector<Identifier>& names) const;
  bool DeclaresType(const std::vector<Identifier>& names, idx_t column) const;

  std::string NewLineIdentifierToString() const {
    switch (dialect_options.state_machine_options.new_line.GetValue()) {
      case NewLineIdentifier::SINGLE_N:
        return "\\n";
      case NewLineIdentifier::SINGLE_R:
        return "\\r";
      case NewLineIdentifier::CARRY_ON:
        return "\\r\\n";
      default:
        return "";
    }
  }
};

}  // namespace duckdb
