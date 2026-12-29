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

#include "server/formats/csv/reader/option.hpp"

namespace duckdb {

//! Struct that holds the configuration of a CSV State Machine
//! Basically which char, quote and escape were used to generate it.
struct CSVStateMachineOptions {
  CSVStateMachineOptions() {}
  CSVStateMachineOptions(std::string delimiter_p, char quote_p, char escape_p,
                         char comment_p, NewLineIdentifier new_line_p,
                         bool strict_mode_p)
    : delimiter(std::move(delimiter_p)),
      quote(quote_p),
      escape(escape_p),
      comment(comment_p),
      new_line(new_line_p),
      strict_mode(strict_mode_p) {}

  //! Delimiter to separate columns within each line
  CSVOption<std::string> delimiter{","};
  //! Quote used for columns that contain reserved characters, e.g '
  CSVOption<char> quote = '\"';
  //! Escape character to escape quote character
  CSVOption<char> escape = '\"';
  //! Comment character to skip a line
  CSVOption<char> comment = '\0';
  //! New Line separator
  CSVOption<NewLineIdentifier> new_line = NewLineIdentifier::NOT_SET;
  //! How Strict the parser should be
  CSVOption<bool> strict_mode = true;

  bool operator==(const CSVStateMachineOptions& other) const = default;

  CSVStateMachineOptions SetByUser() const {
    CSVStateMachineOptions result;
    const auto keep = [](auto& kept, const auto& option) {
      if (option.IsSetByUser()) {
        kept = option;
      }
    };
    keep(result.delimiter, delimiter);
    keep(result.quote, quote);
    keep(result.escape, escape);
    keep(result.comment, comment);
    keep(result.new_line, new_line);
    keep(result.strict_mode, strict_mode);
    return result;
  }
};

}  // namespace duckdb
