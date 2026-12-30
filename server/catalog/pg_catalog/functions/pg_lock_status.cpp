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

#include <absl/time/time.h>

#include <optional>
#include <string_view>

#include "iresearch/types/timestamp.hpp"
#include "server/catalog/advisory_locks.hpp"
#include "server/catalog/system/array_table.hpp"

using sdb::catalog::AdvisoryLockInfo;

namespace sdb::pg {
namespace {

SystemRows<AdvisoryLockInfo> LoadLocks(duckdb::ClientContext&) {
  return catalog::AdvisoryLocks::Get().All();
}

constexpr auto kLock = Shape<kPgLockStatusSql, const AdvisoryLockInfo>(
  Col<"locktype">([](const auto&) { return std::string_view{"advisory"}; }),
  Col<"database">([](const auto& lock) { return lock.key.database; }),
  Col<"classid">([](const auto& lock) { return lock.key.First(); }),
  Col<"objid">([](const auto& lock) { return lock.key.Second(); }),
  Col<"objsubid">([](const auto& lock) { return lock.key.Kind(); }),
  Col<"pid">(&AdvisoryLockInfo::process),
  Col<"mode">([](const auto& lock) { return NameOf(lock.mode); }),
  Col<"granted">([](const auto& lock) { return !lock.waits_since; }),
  Col<"fastpath">(kAlways<false>), Col<"waitstart">([](const auto& lock) {
    return lock.waits_since.transform([](absl::Time since) {
      return duckdb::timestamp_tz_t{absl::ToUnixMicros(since)};
    });
  }));

}  // namespace

constinit const SystemTable gPgLockStatus =
  SystemTableOf<ArrayTable<kLock, &LoadLocks>>();

}  // namespace sdb::pg
