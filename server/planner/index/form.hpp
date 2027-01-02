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
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::connector {

bool HasTermDictionary(const duckdb::LogicalType& type);
void CheckTakesDictionary(std::string_view label,
                          const duckdb::LogicalType& type,
                          std::string_view dictionary);

std::unique_ptr<duckdb::Expression> BindOverColumns(
  duckdb::ClientContext& context, const catalog::Object& relation,
  const duckdb::ParsedExpression& expression,
  const duckdb::LogicalType& type = duckdb::LogicalType::ANY);

search::BoundKeys BindKeys(duckdb::ClientContext& context,
                           const catalog::Object& relation,
                           const catalog::IndexDefinition& index);

//! Null if no key of the form holds the type
std::shared_ptr<const search::IndexForm> WithLabelsOf(
  const search::IndexForm& form, const duckdb::LogicalType& type);

std::shared_ptr<const search::IndexForm> MakeIndexForm(
  const catalog::Change& change, const catalog::Object& relation,
  const catalog::IndexDefinition& index);

}  // namespace sdb::connector
