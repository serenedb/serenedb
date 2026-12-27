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
#include <iresearch/common/types.hpp>
#include <iresearch/pg/client.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/progress.hpp"
#include "replication/pgoutput.hpp"

namespace sdb::replication {

struct PublishedColumn {
  std::string name;
  duckdb::LogicalType type;
  bool padded = false;
};

struct PublishedDefinition {
  catalog::PublishedTable table;
  std::vector<PublishedColumn> columns;
  std::vector<std::string> key;
  std::vector<std::string> source;
  std::vector<catalog::PublishedIndex> indexes;
  bool key_deferrable = false;
};

struct PublicationView {
  bool Sees(uint32_t xid) const noexcept;
  bool Describes(const RelationMessage& relation) const noexcept;

  irs::containers::FlatHashMap<uint32_t, uint64_t> relations;
  std::vector<uint32_t> running;
  uint32_t next_xid = 0;
};

struct Publication {
  const PublishedDefinition* Find(const catalog::PublishedTable& table) const;

  std::vector<PublishedDefinition> tables;
  PublicationView view;
};

bool IsPadded(const PublishedDefinition& table, std::string_view column);
std::string PublicationList(std::span<const std::string> publications);
std::string PublicationQuery(std::span<const std::string> publications,
                             int server_version);
Publication ReadPublication(std::span<const irs::pg::Result> results);
void SortTables(std::vector<PublishedDefinition>& tables);

}  // namespace sdb::replication
