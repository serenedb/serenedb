//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/windows_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include <vector>
#include "iresearch/common/windows.hpp"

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
