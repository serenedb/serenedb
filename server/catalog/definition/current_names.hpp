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
#include <memory>
#include <span>

#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/object.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace sdb::catalog {

std::unique_ptr<duckdb::ParsedExpression> WithCurrentNames(
  const Printer& printer, const duckdb::ParsedExpression& tree,
  const Object* index = nullptr);
std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  const Object* trigger = nullptr);
std::unique_ptr<duckdb::QueryNode> WithOutputNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  std::span<const duckdb::Identifier> names, size_t columns);

}  // namespace sdb::catalog
