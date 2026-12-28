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

#include "server/formats/csv/writer.hpp"

namespace duckdb {

CSVWriterOptions::CSVWriterOptions(const std::string& delim, const char& quote,
                                   const std::string& write_newline,
                                   char comment_char)
  : specials(CsvWriteSpecials(delim[0], quote, comment_char)) {
  if (!write_newline.empty()) {
    newline = write_newline;
  }
}

// The comment char to protect on write. Defaults to '#' when unset, since the
// sniffer detects '#' comments by default; an explicit comment (including the
// empty '\0' from `comment ''`) is honored.
static char GetWriteCommentChar(CSVReaderOptions& options) {
  auto& comment = options.dialect_options.state_machine_options.comment;
  return comment.IsSetByUser() ? comment.GetValue() : '#';
}

CSVWriterOptions::CSVWriterOptions(CSVReaderOptions& options)
  : CSVWriterOptions(
      options.dialect_options.state_machine_options.delimiter.GetValue(),
      options.dialect_options.state_machine_options.quote.GetValue(),
      options.write_newline, GetWriteCommentChar(options)) {}

CsvEncoding CSVWriterOptions::Encoding(const CSVReaderOptions& options) const {
  auto& dialect = options.dialect_options.state_machine_options;
  return {
    .delimiter = dialect.delimiter.GetValue()[0],
    .quote = dialect.quote.GetValue(),
    .escape = dialect.escape.GetValue(),
    .newline_before = newline_writing_mode == CSVNewLineMode::WRITE_BEFORE,
    .null_str = options.null_str[0],
    .force_quote = options.force_quote,
    .specials = specials,
    .newline = newline,
  };
}

}  // namespace duckdb
