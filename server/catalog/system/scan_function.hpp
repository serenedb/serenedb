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

#include <memory>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/system/table.hpp"
#include "server/catalog/table_column.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/relation/plan.hpp"

namespace sdb::pg {

struct SystemTableInfo final : duckdb::TableFunctionInfo {
  explicit SystemTableInfo(const SystemTable& table);

  SystemTable table;
  std::vector<duckdb::LogicalType> types;
};

struct SystemTableBindData final : duckdb::FunctionData {
  SystemTableBindData(const SystemTableInfo& info, catalog::Oid place)
    : info{info}, place{place} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<SystemTableBindData>(*this);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    const auto& data = irs::utils::downCast<SystemTableBindData>(other);
    return &info == &data.info && place == data.place;
  }

  const SystemTableInfo& info;
  catalog::Oid place;
};

const SystemTable& TableOf(const catalog::SystemTableDefinition& definition);

duckdb::TableFunction MakeTableScan(const SystemTable& table);
duckdb::TableFunction MakeTableFunction(const SystemTable& table);

connector::RelationScan ScanOf(duckdb::ClientContext& context,
                               const catalog::SystemRelation& relation);
duckdb::virtual_column_map_t SystemVirtualColumns();

}  // namespace sdb::pg
