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

#include "server/formats/copy/to_file.hpp"

#include <cstdint>
#include "server/database/files/compressed_file_system.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/copy/encoding.hpp"
#include "server/formats/copy/file_writer.hpp"
#include "server/formats/copy/options.hpp"
#include "server/planner/expression/cast.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include <span>
#include <string>
#include <vector>

#include "server/optimizer/search/wrap_unsupported_types.hpp"

namespace sdb::connector {

std::vector<std::unique_ptr<duckdb::Expression>> CopyToSelect(
  duckdb::CopyToSelectInput& input, std::string_view date_format,
  std::string_view timestamp_format, duckdb::ValueRendering rendering) {
  bool changed = false;
  std::vector<std::unique_ptr<duckdb::Expression>> result;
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
    if (auto formatted = duckdb::BindCopyTimeFormat(
          input.context, expr, date_format, timestamp_format)) {
      expr = std::move(formatted);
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
