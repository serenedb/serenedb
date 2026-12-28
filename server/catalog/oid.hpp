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

#include <cstdint>

namespace sdb::catalog {

using Oid = uint32_t;
using Tick = uint64_t;

inline constexpr Oid kPublic = 0;
inline constexpr Oid kBootstrapRole = 10;
inline constexpr Oid kFirstStoredOid = 262'144;
inline constexpr Oid kFirstSessionOid = Oid{1} << 31;
inline constexpr Oid kSessionOidBlock = 4'096;

constexpr bool IsBuiltin(Oid oid) noexcept {
  return oid < kFirstStoredOid && oid != kBootstrapRole;
}

constexpr bool IsSession(Oid oid) noexcept { return oid >= kFirstSessionOid; }

}  // namespace sdb::catalog
