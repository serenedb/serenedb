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

#include <absl/strings/match.h>
#include <magic_enum/magic_enum.hpp>
#include <magic_enum/magic_enum_flags.hpp>
#include <array>
#include <span>
#include <string_view>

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
inline constexpr auto kEnumAliasNames = [] {
	std::array<std::string_view, kEnumAliases<E>.size()> names;
	for (size_t i = 0; i < names.size(); ++i) {
		names[i] = kEnumAliases<E>[i].name;
	}
	return names;
}();

[[noreturn]] void ThrowUnrecognizedEnumValue(std::string_view value, std::string_view enum_name,
                                             std::span<const std::string_view> names,
                                             std::span<const std::string_view> aliases);

template <typename E>
inline constexpr bool kIsFlags = requires { requires magic_enum::customize::enum_range<E>::is_flags; };

template <typename E>
constexpr auto EnumToString(E value) {
	if constexpr (kIsFlags<E>) {
		return value == E {} ? std::string(magic_enum::enum_name<E {}>()) : magic_enum::enum_flags_name(value);
	} else {
		return magic_enum::enum_name(value);
	}
}

template <typename E>
constexpr E EnumFromString(std::string_view value) {
	if constexpr (kIsFlags<E>) {
		if (absl::EqualsIgnoreCase(value, magic_enum::enum_name<E {}>())) {
			return E {};
		}
		if (const auto result = magic_enum::enum_flags_cast<E>(value, magic_enum::case_insensitive)) {
			return *result;
		}
	}
	if (const auto result = magic_enum::enum_cast<E>(value, magic_enum::case_insensitive)) {
		return *result;
	}
	for (const auto &alias : kEnumAliases<E>) {
		if (absl::EqualsIgnoreCase(alias.name, value)) {
			return alias.value;
		}
	}
	ThrowUnrecognizedEnumValue(value, magic_enum::enum_type_name<E>(), magic_enum::enum_names<E>(),
	                           kEnumAliasNames<E>);
}

} // namespace duckdb
