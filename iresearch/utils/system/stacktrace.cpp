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

#include "iresearch/utils/system/stacktrace.hpp"

#include <absl/debugging/symbolize.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <array>

#include "iresearch/utils/string/util.hpp"

#if defined(__GLIBC__) || defined(__APPLE__)
#include <execinfo.h>
#endif

namespace duckdb {

#if defined(__GLIBC__) || defined(__APPLE__)
std::string StackTrace::GetStacktracePointers(idx_t max_depth) {
  auto callstack = std::make_unique_for_overwrite<void*[]>(max_depth);
  auto frames = NumericCast<idx_t>(
    backtrace(callstack.get(), NumericCast<int32_t>(max_depth)));
  // skip two frames (these are always StackTrace::...)
  if (frames <= 2) {
    return {};
  }
  return absl::StrJoin(callstack.get() + 2, callstack.get() + frames, ";",
                       [](std::string* out, void* pointer) {
                         absl::StrAppend(out, CastPointerToValue(pointer));
                       });
}

std::string StackTrace::ResolveStacktraceSymbols(std::string_view pointers) {
  std::string trace = "\n";
  std::array<char, 1024> symbol;
  for (const std::string_view text :
       absl::StrSplit(pointers, ';', absl::SkipEmpty())) {
    const auto pointer = StringUtil::ToUnsigned(text);
    const bool named = absl::Symbolize(cast_uint64_to_pointer(pointer - 1),
                                       symbol.data(), symbol.size());
    absl::StrAppend(&trace, "0x", absl::Hex(pointer), " ",
                    named ? symbol.data() : "(unknown)", "\n");
  }
  return trace;
}

#else
std::string StackTrace::GetStacktracePointers(idx_t max_depth) {
  return std::string();
}

std::string StackTrace::ResolveStacktraceSymbols(std::string_view pointers) {
  return std::string();
}
#endif

}  // namespace duckdb
