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

#include "iresearch/utils/system/printer.hpp"

#include <absl/strings/str_cat.h>
#include <stdio.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/windows.hpp"
#include "iresearch/utils/system/windows_util.hpp"

#ifndef DUCKDB_DISABLE_PRINT
#ifdef DUCKDB_WINDOWS
#include <io.h>
#else
#include <stdio.h>
#include <sys/ioctl.h>
#include <unistd.h>
#endif
#endif

namespace duckdb {

void Printer::RawPrint(OutputStream stream, const std::string& str) {
#ifndef DUCKDB_DISABLE_PRINT
#ifdef DUCKDB_WINDOWS
  if (IsTerminal(stream)) {
    // print utf8 to terminal
    auto unicode = WindowsUtil::UTF8ToMBCS(str.c_str());
    fputs(unicode.c_str(),
          stream == OutputStream::STREAM_STDERR ? stderr : stdout);
    return;
  }
#endif
  fputs(str.c_str(), stream == OutputStream::STREAM_STDERR ? stderr : stdout);
#endif
}

void Printer::DefaultLinePrint(OutputStream stream, const std::string& str) {
  Printer::RawPrint(stream, absl::StrCat(str, "\n"));
}

line_printer_f Printer::line_printer = Printer::DefaultLinePrint;

// LCOV_EXCL_START
void Printer::Print(OutputStream stream, const std::string& str) {
  Printer::line_printer(stream, str);
}
void Printer::Flush(OutputStream stream) {
#ifndef DUCKDB_DISABLE_PRINT
  fflush(stream == OutputStream::STREAM_STDERR ? stderr : stdout);
#endif
}

void Printer::Print(const std::string& str) {
  Printer::Print(OutputStream::STREAM_STDERR, str);
}

bool Printer::IsTerminal(OutputStream stream) {
#ifndef DUCKDB_DISABLE_PRINT
#ifdef DUCKDB_WINDOWS
  auto stream_handle = stream == OutputStream::STREAM_STDERR
                         ? STD_ERROR_HANDLE
                         : STD_OUTPUT_HANDLE;
  return GetFileType(GetStdHandle(stream_handle)) == FILE_TYPE_CHAR;
#else
  return isatty(stream == OutputStream::STREAM_STDERR ? 2 : 1);
#endif
#else
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("IsTerminal called while printing is disabled"));
#endif
}

idx_t Printer::TerminalWidth() {
#ifndef DUCKDB_DISABLE_PRINT
#ifdef DUCKDB_WINDOWS
  CONSOLE_SCREEN_BUFFER_INFO csbi;
  int rows;

  GetConsoleScreenBufferInfo(GetStdHandle(STD_OUTPUT_HANDLE), &csbi);
  rows = csbi.srWindow.Right - csbi.srWindow.Left + 1;
  return rows;
#else
  struct winsize w = {};
  ioctl(0, TIOCGWINSZ, &w);
  if (w.ws_col == 0) {
    return 120;
  }
  return w.ws_col;
#endif
#else
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("TerminalWidth called while printing is disabled"));
#endif
}
// LCOV_EXCL_STOP

}  // namespace duckdb
