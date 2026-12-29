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

#include "iresearch/utils/system/windows_util.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

#ifdef DUCKDB_WINDOWS

std::wstring WindowsUtil::UTF8ToUnicode(const char* input) {
  idx_t result_size;

  result_size = MultiByteToWideChar(CP_UTF8, 0, input, -1, nullptr, 0);
  if (result_size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("Failure in MultiByteToWideChar"));
  }
  auto buffer = std::make_unique<wchar_t[]>(result_size);
  result_size =
    MultiByteToWideChar(CP_UTF8, 0, input, -1, buffer.get(), result_size);
  if (result_size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("Failure in MultiByteToWideChar"));
  }
  // If cbMultiByte parameter is -1, the function processes the entire input
  // string, including the terminating null character. Therefore, the resulting
  // Unicode string has a terminating null character, and the length returned by
  // the function includes this character.
  return std::wstring(buffer.get(), result_size - 1);
}

static std::string WideCharToMultiByteWrapper(LPCWSTR input,
                                              uint32_t code_page) {
  idx_t result_size;

  result_size = WideCharToMultiByte(code_page, 0, input, -1, 0, 0, 0, 0);
  if (result_size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
                    ERR_MSG("Failure in WideCharToMultiByte"));
  }
  auto buffer = std::make_unique<char[]>(result_size);
  result_size = WideCharToMultiByte(code_page, 0, input, -1, buffer.get(),
                                    result_size, 0, 0);
  if (result_size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
                    ERR_MSG("Failure in WideCharToMultiByte"));
  }
  return std::string(buffer.get(), result_size - 1);
}

std::string WindowsUtil::UnicodeToUTF8(LPCWSTR input) {
  return WideCharToMultiByteWrapper(input, CP_UTF8);
}

static std::string WindowsUnicodeToMBCS(LPCWSTR unicode_text, int use_ansi) {
  uint32_t code_page = use_ansi ? CP_ACP : CP_OEMCP;
  return WideCharToMultiByteWrapper(unicode_text, code_page);
}

std::string WindowsUtil::UTF8ToMBCS(const char* input, bool use_ansi) {
  auto unicode = WindowsUtil::UTF8ToUnicode(input);
  return WindowsUnicodeToMBCS(unicode.c_str(), use_ansi);
}

#endif

}  // namespace duckdb
