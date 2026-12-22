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

#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/winapi.hpp"

#include <cstdint>
#include <string_view>

namespace duckdb {

struct TimeZoneAbbreviation {
	std::string_view name;
	int32_t utc_offset;
	std::string_view zone;
};

struct TimeZoneNames {
	using known_t = bool (*)(std::string_view name);
	using abbreviation_t = const TimeZoneAbbreviation *(*)(std::string_view name);

	DUCKDB_API static std::atomic<known_t> known;
	DUCKDB_API static std::atomic<abbreviation_t> abbreviations;

	static known_t Check() {
		return known.load(std::memory_order_relaxed);
	}

	static const TimeZoneAbbreviation *FindAbbreviation(std::string_view name) {
		const auto find = abbreviations.load(std::memory_order_relaxed);
		return find ? find(name) : nullptr;
	}
};

} // namespace duckdb
