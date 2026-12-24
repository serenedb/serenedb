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

#include <iresearch/common/types.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/planner/expression.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/statement/change.h"
#include "connector/column_id.h"
#include "search/index_form.h"

namespace sdb::connector {

bool HasTermDictionary(const duckdb::LogicalType& type);
void CheckTakesDictionary(std::string_view label,
                          const duckdb::LogicalType& type,
                          std::string_view dictionary);

std::vector<ColumnId> IndexedColumns(
  const catalog::IndexDefinition& index,
  std::span<const catalog::ViewColumn> of_view);
std::vector<ColumnId> IndexedColumns(duckdb::ClientContext& context,
                                     const catalog::Object& relation,
                                     const catalog::IndexDefinition& index);
void RequireColumns(const catalog::Object& index, const catalog::Object& view,
                    std::span<const ColumnId> columns);

std::unique_ptr<duckdb::Expression> BindOverColumns(
  duckdb::ClientContext& context, const catalog::Object& relation,
  const duckdb::ParsedExpression& expression,
  const duckdb::LogicalType& type = duckdb::LogicalType::ANY);

std::shared_ptr<const search::IndexForm> MakeIndexForm(
  const catalog::Change& change, const catalog::Object& relation,
  const catalog::IndexDefinition& index);

}  // namespace sdb::connector
