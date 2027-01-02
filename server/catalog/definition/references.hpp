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

#include <absl/functional/function_ref.h>

#include <compare>
#include <memory>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace sdb::catalog {

struct Use {
  Oid referenced = 0;
  Oid part = 0;

  auto operator<=>(const Use&) const = default;
};

std::vector<Use> UsesOf(const Object& object);
std::vector<Oid> UsesInTrees(const Object& object);
std::vector<Oid> PartsOf(const Object& object);

bool HoldsType(const duckdb::LogicalType& type, Oid part);
duckdb::LogicalType Retyped(const duckdb::LogicalType& type,
                            const duckdb::LogicalType& part);
std::shared_ptr<const Definition> Retyped(const Object& object,
                                          const duckdb::LogicalType& row);

//! The type to put in place of a part of a type, or null to keep it
using OtherPart =
  absl::FunctionRef<const duckdb::LogicalType*(const duckdb::LogicalType&)>;
//! Null if `instead` keeps every part
std::shared_ptr<const Definition> Retyped(const Object& object,
                                          OtherPart instead);

struct RenamedLabel {
  Oid type = 0;
  std::string_view label;
  std::string_view new_label;
};

std::shared_ptr<const Definition> Relabeled(const Object& object,
                                            const RenamedLabel& renamed);

std::vector<Oid> UsesOf(const duckdb::ParsedExpression& expression);
std::vector<Oid> UsesOf(const duckdb::QueryNode& query);
std::vector<Oid> UsesOf(const duckdb::LogicalType& type);
bool Reads(const duckdb::ParsedExpression& expression, Oid column);
std::vector<Oid> ColumnsIn(const TableDefinition& table,
                           const duckdb::ParsedExpression& expression);

ObjectPtr Renumbered(const Object& object, absl::FunctionRef<Oid(Oid)> number);

}  // namespace sdb::catalog
