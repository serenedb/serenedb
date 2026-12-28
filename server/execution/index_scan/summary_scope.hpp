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
#include <vector>

#include "iresearch/index/column_extract.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "server/planner/expression/expression.hpp"

namespace irs {

struct SummaryKey {
  irs::field_id field;
  duckdb::LogicalType type;
};

struct SummaryScope {
  ColumnSummary Of(size_t column) const noexcept {
    return column < columns.size() ? columns[column] : ColumnSummary{};
  }

  std::vector<ColumnSummary> columns;
  std::vector<SummaryKey> keys;
  std::vector<std::shared_ptr<const duckdb::Expression>> expressions;
  std::vector<size_t> groups;
};

}  // namespace irs
