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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/log.h"
#include "catalog/transaction.h"
#include "search/writes.h"

namespace sdb::catalog {

std::string SerializeAlter(const duckdb::AlterInfo& info);

std::optional<RecordBuffer> WriteRecord(duckdb::ClientContext& context,
                                        const SessionTransaction& transaction,
                                        search::Writes& writes);

RecordBuffer SequenceRecord(const BaseCatalog& catalog,
                            const duckdb::SequenceValue& value);

struct SearchSection {
  duckdb::idx_t catalog = 0;
  duckdb::idx_t table = 0;
  const search::StoreDelta* delta = nullptr;
};

RecordBuffer SearchRecord(std::span<const SearchSection> sections);
RecordBuffer SearchRecord(duckdb::idx_t catalog, duckdb::idx_t table,
                          const search::StoreDelta& delta);

RecordBuffer ShutdownRecord();

RecordBuffer StartupRecord();

std::span<uint8_t> CatalogPart(std::span<uint8_t> payload);

bool ChangesNothing(std::span<uint8_t> payload);

std::vector<std::vector<uint8_t>> CompactHistory(
  std::span<const std::span<uint8_t>> parts);

using ReplayTarget = absl::FunctionRef<BaseCatalog*(duckdb::idx_t)>;

BaseCatalog* InstanceCatalog(duckdb::ClientContext& context, duckdb::idx_t id);

bool ReplayRecord(duckdb::ClientContext& context, ReplayTarget target,
                  std::span<uint8_t> payload, duckdb::StorageVersion version);

bool ReplayCatalogPart(duckdb::ClientContext& context, ReplayTarget target,
                       std::span<uint8_t> catalog);

using LoggedDatabases =
  irs::containers::FlatHashMap<duckdb::idx_t, duckdb::Identifier>;

void ReadDatabases(duckdb::ClientContext& context, std::span<uint8_t> catalog,
                   LoggedDatabases& databases);

}  // namespace sdb::catalog
