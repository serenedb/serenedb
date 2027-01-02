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
#include <memory>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/version.hpp"
#include "server/storage/store.hpp"

namespace sdb::search {

std::vector<std::shared_ptr<Store>> StoresOf(
  const catalog::CatalogVersion& version);
bool RecoverSearchStorages(duckdb::ClientContext& context,
                           const catalog::VersionPtr& version,
                           std::span<const std::shared_ptr<Store>> tables);
void PreloadLocalSegments(std::span<const std::shared_ptr<Store>> stores);
std::vector<TableSnapshot> CaptureSnapshot(const catalog::CommittedView& view);
std::vector<uint64_t> SnapshotFileIds(std::span<const TableSnapshot> tables);
std::vector<catalog::RecordBuffer> SnapshotRecords(
  std::span<const TableSnapshot> tables, duckdb::ClientContext* context);

}  // namespace sdb::search
