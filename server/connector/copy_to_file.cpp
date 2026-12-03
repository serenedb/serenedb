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

#include "connector/copy_to_file.h"

#include <cstdint>
#include <duckdb/common/compressed_file_system.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/formats/copy_encoding.hpp>
#include <duckdb/formats/copy_file_writer.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <span>
#include <string>
#include <vector>

#include "connector/optimizer/wrap_unsupported_types.h"

namespace sdb::connector {

duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> CopyToSelect(
  duckdb::CopyToSelectInput& input, std::string_view date_format,
  std::string_view timestamp_format, duckdb::ValueRendering rendering) {
  bool changed = false;
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> result;
  result.reserve(input.select_list.size());
  for (auto& expr : input.select_list) {
    const auto type = expr->GetReturnType();
    if (rendering == duckdb::ValueRendering::NATIVE &&
        type != duckdb::LogicalType::VARCHAR) {
      auto alias = expr->GetAlias();
      expr = duckdb::BoundCastExpression::AddCastToType(
        input.context, std::move(expr), duckdb::LogicalType::VARCHAR);
      expr->SetAlias(std::move(alias));
      result.push_back(std::move(expr));
      changed = true;
      continue;
    }
    const bool timestamp = type.id() == duckdb::LogicalTypeId::TIMESTAMP ||
                           type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ;
    const auto format = type.id() == duckdb::LogicalTypeId::DATE ? date_format
                        : timestamp ? timestamp_format
                                    : std::string_view{};
    if (!format.empty()) {
      duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> children;
      children.push_back(std::move(expr));
      children.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(
        duckdb::Value{std::string{format}}));
      expr = duckdb::FunctionBinder{input.context}.BindScalarFunction(
        duckdb::Identifier::DefaultSchema(), "strftime", std::move(children));
      changed = true;
    } else if (optimizer::NeedsClientCast(type)) {
      expr = duckdb::BoundCastExpression::AddCastToType(
        input.context, std::move(expr), optimizer::ClientCastTarget(type));
      changed = true;
    }
    result.push_back(std::move(expr));
  }
  if (!changed) {
    result.clear();
  }
  return result;
}

}  // namespace sdb::connector
