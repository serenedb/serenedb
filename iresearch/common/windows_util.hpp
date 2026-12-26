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

#include <vector>

#include "iresearch/common/common.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/windows.hpp"

namespace duckdb {

#ifdef DUCKDB_WINDOWS
class WindowsUtil {
 public:
  //! Windows helper functions
  static std::wstring UTF8ToUnicode(const char* input);
  static std::string UnicodeToUTF8(LPCWSTR input);
  static std::string UTF8ToMBCS(const char* input, bool use_ansi = false);
};
#endif

}  // namespace duckdb
