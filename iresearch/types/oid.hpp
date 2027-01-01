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

#include <absl/algorithm/container.h>

#include <cstdint>

namespace sdb::catalog {

using Oid = uint32_t;

inline constexpr Oid kBootstrapRole = 10;
inline constexpr Oid kFirstStoredOid = 262'144;
inline constexpr Oid kFirstSessionOid = Oid{1} << 31;

inline constexpr Oid kJsonType = 114;
inline constexpr Oid kAggregateStateType = 17'406;

constexpr bool IsBuiltin(Oid oid) noexcept {
  return oid < kFirstStoredOid && oid != kBootstrapRole;
}

constexpr bool IsSession(Oid oid) noexcept { return oid >= kFirstSessionOid; }

constexpr bool NumbersObjects(Oid type) noexcept {
  constexpr Oid kOid = 26;
  constexpr Oid kRegTypes[] = {24,   2202, 2203, 2204, 2205, 2206,
                               3734, 3769, 4089, 4096, 4191};
  return type == kOid || absl::c_linear_search(kRegTypes, type);
}

}  // namespace sdb::catalog
