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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"

namespace sdb::remote {

duckdb::Value EvaluateDefault(duckdb::ClientContext& context,
                              const duckdb::ParsedExpression* expression,
                              const duckdb::LogicalType& type);
std::unique_ptr<duckdb::Expression> FillColumn(
  duckdb::ClientContext& context, const duckdb::IcebergColumnDefinition& column,
  std::unique_ptr<duckdb::Expression> given);

}  // namespace sdb::remote
