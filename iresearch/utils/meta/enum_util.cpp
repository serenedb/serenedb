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

#include "iresearch/utils/meta/enum_util.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

void ThrowUnrecognizedEnumValue(std::string_view value,
                                std::string_view enum_name,
                                std::span<const std::string_view> names,
                                std::span<const std::string_view> aliases) {
  std::vector<std::string> candidates;
  candidates.reserve(names.size() + aliases.size());
  candidates.insert(candidates.end(), names.begin(), names.end());
  candidates.insert(candidates.end(), aliases.begin(), aliases.end());
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Enum value: unrecognized value \"", value, "\" for enum \"",
            enum_name, "\"\n",
            StringUtil::CandidatesMessage(
              StringUtil::TopNJaroWinkler(candidates, value), "Candidates")));
}

}  // namespace duckdb
