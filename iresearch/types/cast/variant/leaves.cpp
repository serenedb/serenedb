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

#include "iresearch/types/cast/variant/leaves.hpp"

#include <string>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

uint32_t VariantLeaves::GroupOf(const VariantDecimalData& decimal) {
  const auto width = static_cast<uint8_t>(decimal.width);
  const auto scale = static_cast<uint8_t>(decimal.scale);
  for (uint32_t index = 0; index < _groups.size(); ++index) {
    const auto& type = _groups[index].type;
    if (type.id() == LogicalTypeId::DECIMAL &&
        DecimalType::GetWidth(type) == width &&
        DecimalType::GetScale(type) == scale) {
      return index;
    }
  }
  return AddGroup(LogicalType::DECIMAL(width, scale));
}

uint32_t VariantLeaves::AddGroup(LogicalType type) {
  _groups.push_back({.type = std::move(type)});
  return static_cast<uint32_t>(_groups.size() - 1);
}

Vector VariantLeaves::Values(size_t index) const {
  const auto& group = _groups[index];
  return {group.type, const_cast<data_ptr_t>(group.values.data()), group.count};
}

VariantLeaves::Cast VariantLeaves::CastTo(Vector& values, idx_t count,
                                          const LogicalType& type,
                                          optional_ptr<ClientContext> client) {
  Cast cast{.result = Vector(type, count), .all_converted = false};
  GetCastFunctionInput input(client);
  CastFunctionSet built_in;
  std::string error;
  try {
    cast.all_converted = VectorOperations::TryCast(
      client ? CastFunctionSet::Get() : built_in, input, values, cast.result,
      count, &error, /*strict=*/false, /*nullify_parent=*/true);
  } catch (const irs::SyntaxErrorOrAccessRuleViolation&) {
    ConstantVector::SetNull(cast.result, count_t(count));
  }
  cast.result.Flatten();
  return cast;
}

}  // namespace duckdb
