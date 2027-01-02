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

#include "server/function/spatial/options.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <string>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::string Listed(std::span<const std::string_view> names,
                   std::string_view before_last) {
  const auto last = names.size() - 1;
  return absl::StrCat(absl::StrJoin(names.first(last), ", "),
                      last == 0 ? "" : before_last, names[last]);
}

}  // namespace

void ThrowNoChoice(std::string_view function, std::string_view option,
                   std::string_view value,
                   std::span<const std::string_view> names) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(function, ": ", option, " is ", Listed(names, " or "),
                          ", not \"", value, "\""));
}

void ForEachOption(std::string_view function, std::string_view options,
                   std::span<const std::string_view> known, SetOption set) {
  for (const auto option :
       absl::StrSplit(options, absl::ByAnyChar(" \t\n"), absl::SkipEmpty())) {
    const auto at = option.find('=');
    if (at == std::string_view::npos) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " takes options as name=value, not \"",
                              option, "\""));
    }
    const auto name = option.substr(0, at);
    if (!set(name, option.substr(at + 1))) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(function, " has no option \"", name, "\""),
        ERR_HINT("Its options are ", Listed(known, " and "), "."));
    }
  }
}

}  // namespace duckdb
