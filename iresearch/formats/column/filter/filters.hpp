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

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {

inline bool IsSupportedComparisonType(PhysicalType type) {
  switch (type) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::INT128:
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::UINT128:
    case PhysicalType::FLOAT:
    case PhysicalType::DOUBLE:
    case PhysicalType::INTERVAL:
    case PhysicalType::VARCHAR:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<FilterExecutor> MakeComparisonFilter(ExpressionType comparison,
                                                     Value constant);
std::unique_ptr<FilterExecutor> MakeInFilter(PhysicalType type,
                                             std::vector<Value> literals);
std::unique_ptr<FilterExecutor> MakeNullFilter(bool is_null);
std::unique_ptr<FilterExecutor> MakeAndFilter(
  std::vector<std::unique_ptr<FilterExecutor>> children, FilterOrder order);
std::unique_ptr<FilterExecutor> MakeOrFilter(
  std::vector<std::unique_ptr<FilterExecutor>> children);
std::unique_ptr<FilterExecutor> MakeDynamicFilter(
  std::shared_ptr<DynamicFilterData> filter_data, LogicalType column_type);

}  // namespace duckdb
