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

#include "server/planner/body_error.hpp"

#include <absl/strings/str_cat.h>

#include <functional>
#include <memory>

#include "server/catalog/names.hpp"

namespace duckdb {

BodyName::BodyName(const sdb::catalog::Object& body) noexcept
  : noun{sdb::catalog::NounOf(body)}, name{body.header.name} {}

void ThrowInBody(const irs::SqlError& error, BodyName body) {
  if (error.Error().cursorpos > 0) {
    throw;
  }
  auto data = std::make_unique<irs::pg::SqlErrorData>(error.Error());
  absl::StrAppend(&data->context, data->context.empty() ? "" : "\n", body.noun,
                  " \"", body.name, "\"");
  irs::ThrowSqlError(data.release());
}

void ThrowAt(const irs::SqlError& error, QueryLocation location) {
  if (error.Error().cursorpos > 0) {
    throw;
  }
  auto data = std::make_unique<irs::pg::SqlErrorData>(error.Error());
  SetLocation(*data, location);
  irs::ThrowSqlError(data.release());
}

QueryLocation OutputLocation(const LogicalOperator& plan, size_t column) {
  std::reference_wrapper<const LogicalOperator> output = plan;
  while (output.get().type != LogicalOperatorType::LOGICAL_PROJECTION &&
         output.get().children.size() == 1) {
    output = *output.get().children.front();
  }
  const auto& outputs = output.get().expressions;
  return output.get().type == LogicalOperatorType::LOGICAL_PROJECTION &&
             column < outputs.size()
           ? outputs[column]->GetQueryLocation()
           : QueryLocation{};
}

}  // namespace duckdb
