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

#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/logical_operator.hpp>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

bool IndexNameTaken(duckdb::ClientContext& context,
                    const duckdb::CreateIndexInfo& info,
                    duckdb::CatalogEntry& relation);

void RequireIndexedColumns(duckdb::ClientContext& context,
                           const duckdb::CreateInfo& info,
                           duckdb::ViewCatalogEntry& view);

std::unique_ptr<duckdb::LogicalOperator> BindCreateIndexOnView(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  duckdb::ViewCatalogEntry& view,
  std::unique_ptr<duckdb::LogicalOperator> plan);

std::unique_ptr<duckdb::LogicalOperator> BindCreateIndexOnSearchTable(
  duckdb::Binder& binder, duckdb::CreateStatement& stmt,
  catalog::SearchTableEntry& table,
  std::unique_ptr<duckdb::LogicalOperator> plan, bool plain);

}  // namespace sdb::connector
