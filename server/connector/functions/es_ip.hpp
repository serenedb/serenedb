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

#include <absl/numeric/int128.h>

#include <iresearch/common/types/vector.hpp>
#include <optional>
#include <string>
#include <string_view>

namespace sdb::connector {

// The place of an `ip` in the order of Elasticsearch.
inline constexpr std::string_view kEsIpKeyFunction = "sdb_es_ip_key";

// Addresses are the 128 bits of IPv6, where an IPv4 one is ::ffff:a.b.c.d.
struct EsIpRange {
  absl::uint128 first;
  absl::uint128 last;
};

std::optional<absl::uint128> ReadEsIp(std::string_view text);
std::string EsIpText(absl::uint128 address);

// `address` as SQL.
std::string EsIpSql(absl::uint128 address);
// Whether the column has an address of the range, as SQL.
std::string EsIpRangeSql(std::string_view column, EsIpRange range);

void SetEsIp(duckdb::Vector& vec, duckdb::idx_t row, absl::uint128 address);

}  // namespace sdb::connector
