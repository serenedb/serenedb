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
#include <iresearch/common/identifier.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/parser/query_node.hpp>
#include <memory>
#include <span>
#include <string_view>

#include "catalog/definition.h"
#include "catalog/names.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/print.h"
#include "catalog/view.h"

namespace sdb::catalog {

const ColumnsNow* KnownColumns(const CatalogView& view,
                               const ViewDefinition& definition);
std::span<const ViewColumn> ViewColumns(duckdb::ClientContext& context,
                                        const Object& view);
std::string_view CurrentColumnName(const CatalogView& view,
                                   const Object& relation, Oid column);
ColumnNames CurrentColumnNames(const CatalogView& view, const Object& relation);

std::unique_ptr<duckdb::ParsedExpression> WithCurrentNames(
  const Printer& printer, const duckdb::ParsedExpression& tree,
  const Object* index = nullptr);
std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  const Object* trigger = nullptr);
std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree, bool& renames_star);
std::unique_ptr<duckdb::QueryNode> WithOutputNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  std::span<const duckdb::Identifier> names, size_t columns);

}  // namespace sdb::catalog
