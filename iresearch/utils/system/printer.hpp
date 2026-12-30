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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

enum class OutputStream : uint8_t {
  STREAM_STDOUT = 1,
  STREAM_STDERR = 2,
};

using line_printer_f = void (*)(OutputStream stream, const std::string& str);

//! Printer is a static class that allows printing to logs or stdout/stderr
class Printer {
 public:
  //! Print the object to the stream
  static void Print(OutputStream stream, const std::string& str);
  //! Print the object to stderr
  static void Print(const std::string& str);
  //! Print the formatted object to the stream
  template<typename... ARGS>
  static void PrintF(OutputStream stream, const std::string& str,
                     ARGS... params) {
    Printer::Print(stream, StringUtil::Format(str, params...));
  }
  //! Print the formatted object to stderr
  template<typename... ARGS>
  static void PrintF(const std::string& str, ARGS... params) {
    Printer::PrintF(OutputStream::STREAM_STDERR, str,
                    std::forward<ARGS>(params)...);
  }
  //! Directly prints the string to stdout without a newline
  static void RawPrint(OutputStream stream, const std::string& str);
  //! Flush an output stream
  static void Flush(OutputStream stream);
  //! Whether or not we are printing to a terminal
  static bool IsTerminal(OutputStream stream);
  //! The terminal width
  static idx_t TerminalWidth();

  // hook to allow capturing the output and routing it somewhere else / reformat
  // it};
  static line_printer_f line_printer;

 private:
  static void DefaultLinePrint(OutputStream stream, const std::string& str) {
    Printer::RawPrint(stream, absl::StrCat(str, "\n"));
  }
};

}  // namespace duckdb
