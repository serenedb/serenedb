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

#include "iresearch/common/stacktrace.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include "iresearch/common/string_util.hpp"

#if defined(__GLIBC__) || defined(__APPLE__)
#include <cxxabi.h>
#include <execinfo.h>
#endif

namespace duckdb {

#if defined(__GLIBC__) || defined(__APPLE__)
static std::string UnmangleSymbol(std::string symbol) {
  // find the mangled name
  idx_t mangle_start = symbol.size();
  idx_t mangle_end = 0;
  for (idx_t i = 0; i < symbol.size(); ++i) {
    if (symbol[i] == '_') {
      mangle_start = i;
      break;
    }
  }
  for (idx_t i = mangle_start; i < symbol.size(); i++) {
    if (absl::ascii_isspace(symbol[i]) || symbol[i] == ')' ||
        symbol[i] == '+') {
      mangle_end = i;
      break;
    }
  }
  if (mangle_start >= mangle_end) {
    return symbol;
  }
  std::string mangled_symbol =
    symbol.substr(mangle_start, mangle_end - mangle_start);

  int status;
  auto demangle_result =
    abi::__cxa_demangle(mangled_symbol.c_str(), nullptr, nullptr, &status);
  if (status != 0 || !demangle_result) {
    return symbol;
  }
  std::string_view view = symbol;
  auto result = absl::StrCat(view.substr(0, mangle_start), demangle_result,
                             view.substr(mangle_end));
  free(demangle_result);
  return result;
}

static std::string CleanupStackTrace(std::string symbol) {
#ifdef __APPLE__
  // structure of frame pointers is [depth] [library] [pointer] [symbol]
  // we are only interested in [depth] and [symbol]

  // find the depth
  idx_t start;
  for (start = 0; start < symbol.size(); start++) {
    if (!absl::ascii_isdigit(symbol[start])) {
      break;
    }
  }

  // now scan forward until we find the frame pointer
  idx_t frame_end = symbol.size();
  for (idx_t i = start; i + 1 < symbol.size(); ++i) {
    if (symbol[i] == '0' && symbol[i + 1] == 'x') {
      idx_t k;
      for (k = i + 2; k < symbol.size(); ++k) {
        if (!absl::ascii_isxdigit(symbol[k])) {
          break;
        }
      }
      frame_end = k;
      break;
    }
  }
  static constexpr idx_t STACK_TRACE_INDENTATION = 8;
  if (frame_end == symbol.size() || start >= STACK_TRACE_INDENTATION) {
    // frame pointer not found - just preserve the original frame
    return symbol;
  }
  idx_t space_count = STACK_TRACE_INDENTATION - start;
  std::string_view view = symbol;
  return absl::StrCat(view.substr(0, start), std::string(space_count, ' '),
                      view.substr(frame_end));
#else
  return symbol;
#endif
}

std::string StackTrace::GetStacktracePointers(idx_t max_depth) {
  auto callstack = std::unique_ptr<void*[]>(new void*[max_depth]);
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
  std::vector<std::string_view> splits =
    absl::StrSplit(pointers, ';', absl::SkipEmpty());
  if (splits.empty()) {
    splits.push_back(pointers);
  }
  idx_t frame_count = splits.size();
  auto callstack = std::unique_ptr<void*[]>(new void*[frame_count]);
  for (idx_t i = 0; i < frame_count; i++) {
    callstack[i] = cast_uint64_to_pointer(StringUtil::ToUnsigned(splits[i]));
  }
  char** strs =
    backtrace_symbols(callstack.get(), NumericCast<int>(frame_count));
  auto result = absl::StrCat(
    "\n", absl::StrJoin(
            strs, strs + frame_count, "", [](std::string* out, char* symbol) {
              absl::StrAppend(out, CleanupStackTrace(UnmangleSymbol(symbol)),
                              "\n");
            }));
  free(reinterpret_cast<void*>(strs));
  return result;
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
