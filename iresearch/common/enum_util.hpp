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

#pragma once

#include <magic_enum/magic_enum.hpp>
#include <span>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

template <typename E>
struct EnumAlias {
	std::string_view name;
	E value;
};

template <typename E>
inline constexpr std::span<const EnumAlias<E>> kEnumAliases;

template <typename E>
E EnumFromString(std::string_view value) {
	if (const auto result = magic_enum::enum_cast<E>(value, magic_enum::case_insensitive)) {
		return *result;
	}
	for (const auto &alias : kEnumAliases<E>) {
		if (StringUtil::CIEquals(alias.name, value)) {
			return alias.value;
		}
	}
	constexpr auto names = magic_enum::enum_names<E>();
	vector<string> candidates(names.begin(), names.end());
	for (const auto &alias : kEnumAliases<E>) {
		candidates.emplace_back(alias.name);
	}
	throw NotImplementedException("Enum value: unrecognized value \"%s\" for enum \"%s\"\n%s", value,
	                              magic_enum::enum_type_name<E>(),
	                              StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(candidates, value),
	                                                            "Candidates"));
}

} // namespace duckdb
