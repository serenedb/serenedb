//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/windows_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include <vector>
#include "iresearch/utils/system/windows.hpp"

namespace duckdb {

#ifdef DUCKDB_WINDOWS
class WindowsUtil {
public:
	//! Windows helper functions
	static std::wstring UTF8ToUnicode(const char *input);
	static std::string UnicodeToUTF8(LPCWSTR input);
	static std::string UTF8ToMBCS(const char *input, bool use_ansi = false);
};
#endif

} // namespace duckdb
