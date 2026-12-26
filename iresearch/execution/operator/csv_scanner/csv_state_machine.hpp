////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>

#include "iresearch/common/printer.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_state.hpp"

namespace duckdb {

class CSVStateMachine {
 public:
  CSVStateMachine(const CSVReaderOptions& options_p,
                  const CSVStateMachineOptions& state_machine_options);

  explicit CSVStateMachine(const CSVReaderOptions& options);

  void Print() const {
    Printer::Print(OutputStream::STREAM_STDOUT, "State Machine Options");
    Printer::Print(
      OutputStream::STREAM_STDOUT,
      absl::StrCat("Delim: ", state_machine_options.delimiter.FormatValue()));
    Printer::Print(
      OutputStream::STREAM_STDOUT,
      absl::StrCat("Quote: ", state_machine_options.quote.FormatValue()));
    Printer::Print(
      OutputStream::STREAM_STDOUT,
      absl::StrCat("Escape: ", state_machine_options.escape.FormatValue()));
    Printer::Print(
      OutputStream::STREAM_STDOUT,
      absl::StrCat("Comment: ", state_machine_options.comment.FormatValue()));
    Printer::Print(OutputStream::STREAM_STDOUT, "---------------------");
  }
  //! Options of this state machine
  const CSVStateMachineOptions state_machine_options;
  //! CSV Reader Options
  const CSVReaderOptions& options;
  //! Dialect options resulting from sniffing
  DialectOptions dialect_options;
};

}  // namespace duckdb
