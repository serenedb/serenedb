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
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/system/windows.hpp"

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
