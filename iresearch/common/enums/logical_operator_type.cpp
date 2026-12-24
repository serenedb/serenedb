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

#include "iresearch/common/enums/logical_operator_type.hpp"

#include <absl/strings/strip.h>

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

std::string_view LogicalOperatorToString(LogicalOperatorType type) {
  switch (type) {
    using enum LogicalOperatorType;
    case LOGICAL_AGGREGATE_AND_GROUP_BY:
      return "AGGREGATE";
    case LOGICAL_RECURSIVE_CTE:
      return "REC_CTE";
    case LOGICAL_MATERIALIZED_CTE:
      return "CTE";
    case LOGICAL_CTE_REF:
      return "CTE_SCAN";
    case LOGICAL_FILL_TABLE:
      return "CREATE_TABLE_AS";
    case LOGICAL_BUILD_INDEX:
      return "CREATE_INDEX";
    case LOGICAL_EXTENSION_OPERATOR:
      return "CUSTOM_OP";
    default:
      return absl::StripPrefix(magic_enum::enum_name(type), "LOGICAL_");
  }
}

}  // namespace duckdb
