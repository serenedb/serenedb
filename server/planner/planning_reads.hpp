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

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/parser/statement_type.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct PlanningRead {
  std::vector<Value> values;
  std::shared_ptr<ColumnDataCollection> rows;
};

struct FileScan {
  std::vector<LogicalType> types;
  std::vector<Identifier> names;
  std::vector<FileGrant> file_grants;
  std::vector<std::string> storage_locations;
  bool hide_secrets = false;
  std::unique_ptr<LogicalOperator> get;
};

struct PlanningReads {
  template<typename Read>
  PlanningRead Next(Read&& read) {
    if (next == found.size()) {
      found.push_back(std::forward<Read>(read)());
    }
    return found[next++];
  }

  void TakeScans(std::unique_ptr<LogicalOperator>& plan);

  size_t next = 0;
  std::vector<PlanningRead> found;
  irs::containers::FlatHashMap<TableIndex, FileScan> scans;
};

}  // namespace duckdb
