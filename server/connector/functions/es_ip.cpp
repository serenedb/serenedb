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

#include "connector/functions/es_ip.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <arpa/inet.h>

#include <algorithm>
#include <array>
#include <iresearch/common/bswap.hpp>
#include <iresearch/common/types/uhugeint.hpp>
#include <iresearch/common/vector_operations/generic_executor.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/inet/inet_ipaddress.hpp>
#include <iresearch/inet/inet_type.hpp>
#include <vector>

#include "connector/functions/es_common.h"

namespace sdb::connector {
namespace {

using absl::uint128;

constexpr uint128 kFirstV4 = uint128{0xffff} << 32;
constexpr uint128 kLastV4 = kFirstV4 + 0xffffffff;
// Flipped in the column, whose number has a sign.
constexpr uint128 kTopBit = uint128{1} << 127;

constexpr size_t kGroups = 8;

bool IsV4(uint128 address) { return (address >> 32) == 0xffff; }

void IpKeyFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                   duckdb::Vector& result) {
  using Inet = duckdb::StructTypeTernary<uint8_t, duckdb::hugeint_t, uint16_t>;
  using Key = duckdb::PrimitiveType<duckdb::uhugeint_t>;
  duckdb::GenericExecutor::ExecuteUnary<Inet, Key>(
    args.data[0], result, args.size(), [](Inet inet) -> Key {
      const auto high = static_cast<uint64_t>(inet.b_val.upper);
      const auto stored = absl::MakeUint128(high, inet.b_val.lower);
      const auto address =
        inet.a_val == INET_IP_ADDRESS_V4 ? stored + kFirstV4 : stored ^ kTopBit;
      return duckdb::uhugeint_t{absl::Uint128High64(address),
                                absl::Uint128Low64(address)};
    });
}

}  // namespace

std::optional<uint128> ReadEsIp(std::string_view text) {
  if (const auto zone = text.find('%');
      zone != text.npos && zone + 1 != text.size()) {
    text = text.substr(0, zone);
  }
  std::array<char, INET6_ADDRSTRLEN> buffer;
  if (text.size() >= buffer.size() || text.contains('\0')) {
    return std::nullopt;
  }
  *absl::c_copy(text, buffer.begin()) = '\0';
  if (in_addr v4; inet_pton(AF_INET, buffer.data(), &v4) == 1) {
    return kFirstV4 + ntohl(v4.s_addr);
  }
  std::array<uint64_t, 2> halves;
  if (inet_pton(AF_INET6, buffer.data(), halves.data()) != 1) {
    return std::nullopt;
  }
  return absl::MakeUint128(duckdb::BSwap(halves[0]), duckdb::BSwap(halves[1]));
}

std::string EsIpText(uint128 address) {
  if (IsV4(address)) {
    const auto v4 = static_cast<uint32_t>(address);
    return absl::StrCat(v4 >> 24, ".", v4 >> 16 & 0xff, ".", v4 >> 8 & 0xff,
                        ".", v4 & 0xff);
  }
  const auto group = [&](size_t i) {
    return static_cast<uint16_t>(address >> (kGroups - 1 - i) * 16);
  };
  // The first of the longest runs of zeros, if it is more than one.
  size_t gap = kGroups;
  size_t gap_size = 1;
  for (size_t i = 0; i < kGroups; ++i) {
    size_t end = i;
    while (end < kGroups && group(end) == 0) {
      ++end;
    }
    if (end - i > gap_size) {
      gap = i;
      gap_size = end - i;
    }
    i = std::max(i, end);
  }
  std::string text;
  for (size_t i = 0; i < kGroups; ++i) {
    if (i == gap) {
      text += "::";
      i += gap_size - 1;
      continue;
    }
    absl::StrAppend(&text, text.empty() || text.ends_with(':') ? "" : ":",
                    absl::Hex(group(i)));
  }
  return text;
}

std::string EsIpSql(uint128 address) {
  return absl::StrCat("'", EsIpText(address), "'::inet");
}

std::string EsIpRangeSql(std::string_view column, EsIpRange range) {
  if (range.first == range.last) {
    return absl::StrCat(column, " = ", EsIpSql(range.first));
  }
  // The column orders IPv4 before IPv6.
  constexpr auto kZones = std::to_array<EsIpRange>({
    {0, kFirstV4 - 1},
    {kFirstV4, kLastV4},
    {kLastV4 + 1, absl::Uint128Max()},
  });
  std::vector<std::string> parts;
  for (const auto& zone : kZones) {
    const auto first = std::max(range.first, zone.first);
    const auto last = std::min(range.last, zone.last);
    if (first <= last) {
      parts.push_back(absl::StrCat("(", column, " >= ", EsIpSql(first), " AND ",
                                   column, " <= ", EsIpSql(last), ")"));
    }
  }
  return absl::StrCat("(", absl::StrJoin(parts, " OR "), ")");
}

void SetEsIp(duckdb::Vector& vec, duckdb::idx_t row, uint128 address) {
  using duckdb::FlatVector;
  auto& entries = duckdb::StructVector::GetEntries(vec);
  const bool v4 = IsV4(address);
  const auto stored = v4 ? address - kFirstV4 : address ^ kTopBit;
  FlatVector::GetDataMutable<uint8_t>(entries[0])[row] =
    v4 ? INET_IP_ADDRESS_V4 : INET_IP_ADDRESS_V6;
  FlatVector::GetDataMutable<duckdb::hugeint_t>(entries[1])[row] = {
    static_cast<int64_t>(absl::Uint128High64(stored)),
    absl::Uint128Low64(stored)};
  FlatVector::GetDataMutable<uint16_t>(entries[2])[row] =
    v4 ? IPV4_DEFAULT_MASK : IPV6_DEFAULT_MASK;
}

void RegisterEsIp(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsIpKeyFunction},
                           {duckdb::make_inet_type()},
                           duckdb::LogicalType::UHUGEINT,
                           IpKeyFunction});
}

}  // namespace sdb::connector
