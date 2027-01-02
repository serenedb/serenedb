////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/error/sql_error.hpp"

#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/system/stacktrace.hpp"

namespace irs::pg {

SqlErrorData TakeSqlError(std::unique_ptr<SqlErrorData> error) {
  return std::move(*error);
}

namespace {

void AppendFields(std::string& text, const SqlErrorData& error) {
  const auto add = [&](std::string_view name, std::string_view value) {
    if (!value.empty()) {
      absl::StrAppend(&text, "\n", name, ": ", value);
    }
  };
  add("DETAIL", error.errdetail);
  add("HINT", error.errhint);
  add("CONTEXT", error.context);
}

}  // namespace

std::string MessageWithDetails(const SqlErrorData& error) {
  auto text = error.errmsg;
  AppendFields(text, error);
  return text;
}

std::string FullMessage(const SqlErrorData& error, std::string_view query) {
  auto text = duckdb::MessageAt(query, error.errmsg,
                                error.cursorpos > 0
                                  ? duckdb::optional_idx(error.cursorpos - 1)
                                  : duckdb::optional_idx(),
                                error.cursorlen);
  AppendFields(text, error);
  if (!error.stack_pointers.empty()) {
    absl::StrAppend(
      &text,
      "\nThis error signals an assertion failure within SereneDB. This usually "
      "occurs due to unexpected conditions or errors in the program's "
      "logic.\nPlease open an issue at "
      "https://github.com/serenedb/serenedb/issues\n\nStack Trace:\n",
      duckdb::StackTrace::ResolveStacktraceSymbols(error.stack_pointers));
  }
  return text;
}

}  // namespace irs::pg
