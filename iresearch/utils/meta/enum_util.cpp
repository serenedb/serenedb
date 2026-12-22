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

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

void ThrowUnrecognizedEnumValue(std::string_view value, std::string_view enum_name,
                                std::span<const std::string_view> names, std::span<const std::string_view> aliases) {
	std::vector<std::string> candidates;
	candidates.reserve(names.size() + aliases.size());
	candidates.insert(candidates.end(), names.begin(), names.end());
	candidates.insert(candidates.end(), aliases.begin(), aliases.end());
	throw NotImplementedException("Enum value: unrecognized value \"%s\" for enum \"%s\"\n%s", value, enum_name,
	                              StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(candidates, value),
	                                                            "Candidates"));
}

} // namespace duckdb
