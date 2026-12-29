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
#include <absl/base/attributes.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/parser/keyword_helper.hpp"
#include "server/parser/simplified_token.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

// Helper function to generate column names
static std::string GenerateColumnName(const idx_t total_cols,
                                      const idx_t col_number,
                                      std::string_view prefix = "column") {
  auto max_digits = NumericHelper::UnsignedLength(total_cols - 1);
  auto digits = NumericHelper::UnsignedLength(col_number);
  return absl::StrCat(prefix,
                      std::string(NumericCast<idx_t>(max_digits - digits), '0'),
                      col_number);
}

static std::string_view TrimWhitespace(
  std::string_view col_name ABSL_ATTRIBUTE_LIFETIME_BOUND) {
  idx_t begin = 0;
  idx_t end = 0;
  for (idx_t next = 0; next < col_name.size();) {
    uint32_t codepoint;
    const auto bytes = irs::utf8_utils::DecodeWellFormed(
      col_name.data() + next, col_name.size() - next, codepoint);
    const bool space =
      bytes != 0 && irs::utf8_utils::CharGeneralCategory(codepoint) ==
                      irs::utf8_utils::GeneralCategory('Z', 's');
    next += bytes != 0 ? bytes : 1;
    if (!space) {
      end = next;
    } else if (end == 0) {
      begin = next;
    }
  }
  return col_name.substr(begin, end > begin ? end - begin : 0);
}

bool NormalizeThis(const KeywordCategory category,
                   const std::string& col_name) {
  return category == KeywordCategory::KEYWORD_UNRESERVED ||
         category == KeywordCategory::KEYWORD_TYPE_FUNC ||
         category == KeywordCategory::KEYWORD_RESERVED;
}

static std::string NormalizeColumnName(const std::string& col_name) {
  constexpr auto FORM = text::NormalizationForm::NFKD;
  std::string col_name_nfkd;
  col_name_nfkd.resize_and_overwrite(
    text::Normalizer::Utf8Bound(FORM, col_name.size()),
    [&](char* data, size_t) {
      return text::Normalizer::Normalize(FORM, col_name, data);
    });

  // only keep ASCII characters 0-9 a-z A-Z and replace spaces with regular
  // whitespace
  std::string col_name_ascii;
  for (idx_t i = 0; i < col_name_nfkd.size(); i++) {
    if (col_name_nfkd[i] == '_' ||
        (col_name_nfkd[i] >= '0' && col_name_nfkd[i] <= '9') ||
        (col_name_nfkd[i] >= 'A' && col_name_nfkd[i] <= 'Z') ||
        (col_name_nfkd[i] >= 'a' && col_name_nfkd[i] <= 'z')) {
      col_name_ascii += col_name_nfkd[i];
    } else if (absl::ascii_isspace(col_name_nfkd[i])) {
      col_name_ascii += " ";
    }
  }

  // trim whitespace and replace remaining whitespace by _
  const auto col_name_trimmed = absl::StripAsciiWhitespace(col_name_ascii);
  std::string col_name_cleaned;
  bool in_whitespace = false;
  for (idx_t i = 0; i < col_name_trimmed.size(); i++) {
    if (col_name_trimmed[i] == ' ') {
      if (!in_whitespace) {
        col_name_cleaned += "_";
        in_whitespace = true;
      }
    } else {
      col_name_cleaned += col_name_trimmed[i];
      in_whitespace = false;
    }
  }

  // don't leave string empty; if not empty, make lowercase
  if (col_name_cleaned.empty()) {
    col_name_cleaned = "_";
  } else {
    absl::AsciiStrToLower(&col_name_cleaned);
  }

  // prepend _ if name starts with a digit or is a reserved keyword
  auto keyword = KeywordHelper::KeywordCategoryType(col_name_cleaned);

  if (NormalizeThis(keyword, col_name_cleaned) ||
      (col_name_cleaned[0] >= '0' && col_name_cleaned[0] <= '9')) {
    col_name_cleaned.insert(0, "_");
  }
  return col_name_cleaned;
}

static void ReplaceNames(
  std::vector<Identifier>& detected_names, CSVStateMachine& state_machine,
  irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
    best_sql_types_candidates_per_column_idx,
  CSVReaderOptions& options, const MultiFileOptions& file_options,
  std::span<const HeaderValue> best_header_row,
  CSVErrorHandler& error_handler) {
  auto& dialect_options = state_machine.dialect_options;
  if (!options.columns_set) {
    if (file_options.hive_partitioning || file_options.union_by_name ||
        options.multi_file_reader) {
      // Just do the replacement
      for (idx_t i = 0;
           i < std::min<idx_t>(detected_names.size(), options.name_list.size());
           i++) {
        detected_names[i] = options.name_list[i];
      }
      return;
    }
    if (options.name_list.size() > dialect_options.num_cols) {
      if (options.null_padding) {
        // we increase our types
        idx_t col = 0;
        for (idx_t i = dialect_options.num_cols; i < options.name_list.size();
             i++) {
          detected_names.emplace_back(
            GenerateColumnName(options.name_list.size(), col++));
          best_sql_types_candidates_per_column_idx[i] = {LogicalType::VARCHAR};
        }
        dialect_options.num_cols = options.name_list.size();
      } else {
        // we throw an error
        const auto error = CSVError::HeaderSniffingError(
          options, best_header_row, options.name_list.size(),
          state_machine.dialect_options.state_machine_options.delimiter
            .GetValue());
        error_handler.Error(error);
      }
    }
    if (options.name_list.size() > detected_names.size()) {
      // we throw an error
      const auto error = CSVError::HeaderSniffingError(
        options, best_header_row, options.name_list.size(),
        state_machine.dialect_options.state_machine_options.delimiter
          .GetValue());
      error_handler.Error(error);
    } else {
      for (idx_t i = 0; i < options.name_list.size(); i++) {
        detected_names[i] = options.name_list[i];
      }
    }
  }
}

// If our columns were set by the user, we verify if their names match with the
// first row
bool CSVSniffer::DetectHeaderWithSetColumn(
  ClientContext& context, std::span<HeaderValue> best_header_row,
  const SetColumns& set_columns, CSVReaderOptions& options) {
  bool has_header = true;
  idx_t mismatch = 0;

  // User set the names, we must check if they match the first row
  // We do a +1 to check for situations where the csv file has an extra all null
  // column
  if (set_columns.Size() != best_header_row.size() &&
      set_columns.Size() + 1 != best_header_row.size()) {
    return false;
  }

  // Let's do a match-aroo
  for (idx_t i = 0; i < set_columns.Size(); i++) {
    if (best_header_row[i].IsNull()) {
      return false;
    }
    if (!absl::EqualsIgnoreCase(best_header_row[i].value,
                                (*set_columns.names)[i])) {
      mismatch = i;
      has_header = false;
      break;
    }
  }

  if (!has_header) {
    // The first row does not match the declared column names. With a known
    // schema we only call it a header when it cannot be data: some non-VARCHAR
    // column fails to cast. An all-VARCHAR schema is ambiguous (any string is
    // valid data), so we keep the row instead of dropping it -- matching PG's
    // COPY FROM, which never auto-skips a header.
    bool first_row_consistent = true;
    std::string number_buffer;
    for (idx_t col = 0; col < set_columns.Size(); col++) {
      // try cast to sql_type of column
      const auto& sql_type = (*set_columns.types)[col];
      if (sql_type != LogicalType::VARCHAR &&
          !CSVSniffer::CanYouCastIt(
            context, best_header_row[col].value, sql_type,
            options.dialect_options, best_header_row[col].IsNull(),
            options.decimal_separator[0], options.thousands_separator,
            number_buffer)) {
        first_row_consistent = false;
      }
    }
    if (!first_row_consistent) {
      absl::StrAppend(
        &options.sniffer_user_mismatch_error,
        "Header mismatch at position: ", mismatch, "\nExpected name: \"",
        (*set_columns.names)[mismatch].GetIdentifierName(),
        "\", Actual name: \"", best_header_row[mismatch].value, "\".\n");
    }
    return !first_row_consistent;
  }
  return has_header;
}

bool EmptyHeader(const std::string& col_name, bool is_null, bool normalize) {
  if (col_name.empty() || is_null) {
    return true;
  }
  if (normalize) {
    // normalize has special logic to trim white spaces and generate names
    return false;
  }
  // check if it's all white spaces
  for (auto& c : col_name) {
    if (!absl::ascii_isspace(c)) {
      return false;
    }
  }
  // if we are not normalizing the name and is all white spaces, then we
  // generate a name
  return true;
}

static void NameColumns(std::span<HeaderValue> header_row, idx_t num_cols,
                        const CSVReaderOptions& options) {
  for (idx_t col = 0; col < header_row.size(); col++) {
    std::string& col_name = header_row[col].value;

    // generate name if field is empty
    if (EmptyHeader(col_name, header_row[col].is_null,
                    options.normalize_names)) {
      col_name = GenerateColumnName(num_cols, col);
    }

    // normalize names or at least trim whitespace
    if (options.normalize_names) {
      col_name = NormalizeColumnName(col_name);
    } else {
      col_name = TrimWhitespace(col_name);
    }
  }
  QueryResult::DeduplicateNames(
    header_row.size(),
    [&](idx_t col) -> const std::string& { return header_row[col].value; },
    [&](idx_t col, std::string&& name) {
      header_row[col].value = std::move(name);
    },
    [](idx_t) { return true; }, "_");
}

std::vector<HeaderValue> CSVSniffer::FirstRow(const DataChunk& chunk) {
  std::vector<HeaderValue> row(chunk.ColumnCount());
  for (idx_t col = 0; col < row.size(); col++) {
    const auto& vector = chunk.data[col];
    if (chunk.size() > 0 && FlatVector::Validity(vector).RowIsValid(0)) {
      row[col] = HeaderValue(FlatVector::GetData<string_t>(vector)[0]);
    }
  }
  return row;
}

bool CSVSniffer::HeaderMatches(CsvSniffScanner& scanner,
                               std::span<const CSVColumnInfo> columns) const {
  auto& chunk = scanner.ParseChunk(1).ToChunk();
  if (chunk.size() == 0) {
    return false;
  }
  auto header_row = FirstRow(chunk);
  const auto same_names = [&] {
    return absl::c_equal(header_row, columns,
                         [](const auto& header, const auto& column) {
                           return column.name == header.value;
                         });
  };
  if (same_names()) {
    return true;
  }
  NameColumns(header_row, columns.size(), options);
  return same_names();
}

std::vector<Identifier> CSVSniffer::DetectHeaderInternal(
  ClientContext& context, std::span<HeaderValue> best_header_row,
  CSVStateMachine& state_machine, const SetColumns& set_columns,
  irs::containers::FlatHashMap<idx_t, std::vector<LogicalType>>&
    best_sql_types_candidates_per_column_idx,
  CSVReaderOptions& options, const MultiFileOptions& file_options,
  CSVErrorHandler& error_handler) {
  std::vector<Identifier> detected_names;
  auto& dialect_options = state_machine.dialect_options;
  dialect_options.num_cols = best_sql_types_candidates_per_column_idx.size();
  if (best_header_row.empty()) {
    dialect_options.header = false;
    for (idx_t col = 0; col < dialect_options.num_cols; col++) {
      detected_names.emplace_back(
        GenerateColumnName(dialect_options.num_cols, col));
    }
    // If the user provided names, we must replace our header with the user
    // provided names
    ReplaceNames(detected_names, state_machine,
                 best_sql_types_candidates_per_column_idx, options,
                 file_options, best_header_row, error_handler);
    return detected_names;
  }
  // information for header detection
  // check if header row is all null and/or consistent with detected column data
  // types If null-padding is not allowed and there is a mismatch between our
  // header candidate and the number of columns We can't detect the dialect/type
  // options properly
  if (!options.null_padding &&
      best_sql_types_candidates_per_column_idx.size() !=
        best_header_row.size()) {
    if (options.ignore_errors.GetValue()) {
      dialect_options.header = false;
      for (idx_t col = 0; col < dialect_options.num_cols; col++) {
        detected_names.emplace_back(
          GenerateColumnName(dialect_options.num_cols, col));
      }
      ReplaceNames(detected_names, state_machine,
                   best_sql_types_candidates_per_column_idx, options,
                   file_options, best_header_row, error_handler);
      return detected_names;
    }
    auto error = CSVError::HeaderSniffingError(
      options, best_header_row, best_sql_types_candidates_per_column_idx.size(),
      state_machine.dialect_options.state_machine_options.delimiter.GetValue());
    error_handler.Error(error);
  }
  bool has_header;

  if (set_columns.IsSet()) {
    has_header =
      DetectHeaderWithSetColumn(context, best_header_row, set_columns, options);
  } else {
    bool first_row_consistent = true;
    bool all_varchar = true;
    bool first_row_nulls = true;
    std::string number_buffer;
    for (idx_t col = 0; col < best_header_row.size(); col++) {
      if (!best_header_row[col].IsNull()) {
        first_row_nulls = false;
      }
      // try cast to sql_type of column
      const auto& sql_type =
        best_sql_types_candidates_per_column_idx[col].back();
      if (sql_type != LogicalType::VARCHAR) {
        all_varchar = false;
        if (!CanYouCastIt(context, best_header_row[col].value, sql_type,
                          dialect_options, best_header_row[col].IsNull(),
                          options.decimal_separator[0],
                          options.thousands_separator, number_buffer)) {
          first_row_consistent = false;
        }
      }
    }
    // Our header is only false if types are not all varchar, and rows are
    // consistent
    if (all_varchar || first_row_nulls) {
      has_header = true;
    } else {
      has_header = !first_row_consistent;
    }
  }

  if (options.dialect_options.header.IsSetByUser()) {
    // Header is defined by user, use that.
    has_header = options.dialect_options.header.GetValue();
  }
  // update parser info, and read, generate & set col_names based on previous
  // findings
  if (has_header) {
    dialect_options.header = true;
    if (options.null_padding &&
        !options.dialect_options.skip_rows.IsSetByUser()) {
      if (dialect_options.skip_rows.GetValue() > 0) {
        dialect_options.skip_rows = dialect_options.skip_rows.GetValue() - 1;
      }
    }
    // get header names from CSV
    NameColumns(best_header_row, dialect_options.num_cols, options);
    detected_names.reserve(
      std::max<idx_t>(best_header_row.size(), dialect_options.num_cols));
    for (auto& header : best_header_row) {
      detected_names.emplace_back(header.value);
    }
    for (idx_t col = best_header_row.size(); col < dialect_options.num_cols;
         col++) {
      detected_names.emplace_back(
        GenerateColumnName(dialect_options.num_cols, col));
    }
  } else {
    dialect_options.header = false;
    for (idx_t col = 0; col < dialect_options.num_cols; col++) {
      detected_names.emplace_back(
        GenerateColumnName(dialect_options.num_cols, col));
    }
  }

  // If the user provided names, we must replace our header with the user
  // provided names
  ReplaceNames(detected_names, state_machine,
               best_sql_types_candidates_per_column_idx, options, file_options,
               best_header_row, error_handler);
  return detected_names;
}
void CSVSniffer::DetectHeader() {
  auto& sniffer_state_machine = best_candidate->GetStateMachine();
  names = DetectHeaderInternal(buffer_manager->context, best_header_row,
                               sniffer_state_machine, set_columns,
                               best_sql_types_candidates_per_column_idx,
                               options, file_options, *error_handler);
  if (EmptyOrOnlyHeader()) {
    // This file only contains a header, lets default to the lowest type of all.
    detected_types.clear();
    for (idx_t i = 0; i < names.size(); i++) {
      detected_types.push_back(LogicalType::SQLNULL);
    }
  }
  for (idx_t i = detected_types.size(); i < names.size(); i++) {
    detected_types.push_back(LogicalType::VARCHAR);
  }
  max_columns_found = names.size();
}

}  // namespace duckdb
