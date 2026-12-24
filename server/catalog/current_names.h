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

#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/reference.hpp>
#include <memory>
#include <string>

#include "catalog/oid.h"
#include "catalog/print.h"
#include "catalog/view.h"

namespace sdb::catalog {

const std::string* CurrentColumnName(const CatalogView& view,
                                     Oid column) noexcept;

std::unique_ptr<duckdb::ParsedExpression> WithCurrentNames(
  const Printer& printer, const duckdb::ParsedExpression& tree,
  const duckdb::SeenRelation* outer = nullptr);
std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  const duckdb::SeenRelation* outer = nullptr);

}  // namespace sdb::catalog
