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

#include <memory>

#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/tableref.hpp"

namespace sdb::catalog {

struct TreeVisitor {
  absl::FunctionRef<void(duckdb::ParsedExpression&)> expression;
  absl::FunctionRef<void(std::unique_ptr<duckdb::TableRef>&)> relation;
  absl::FunctionRef<void(duckdb::QueryNode&)> query;
};

struct ReplacingTreeVisitor : TreeVisitor {
  absl::FunctionRef<void(std::unique_ptr<duckdb::TableRef>&)> enter;
  absl::FunctionRef<void(std::unique_ptr<duckdb::ParsedExpression>&)> replace;
};

struct TreeReader {
  absl::FunctionRef<void(const duckdb::ParsedExpression&)> expression;
  absl::FunctionRef<void(const duckdb::TableRef&)> relation;
  absl::FunctionRef<void(const duckdb::QueryNode&)> query;
};

struct ScopedTreeReader : TreeReader {
  absl::FunctionRef<void(const duckdb::QueryNode&)> enter;
};

void VisitTree(duckdb::ParsedExpression& tree, const TreeVisitor& visitor);
void VisitTree(duckdb::QueryNode& tree, const TreeVisitor& visitor);
void VisitTree(duckdb::ParsedExpression& tree,
               const ReplacingTreeVisitor& visitor);
void VisitTree(duckdb::QueryNode& tree, const ReplacingTreeVisitor& visitor);
void VisitTree(const duckdb::ParsedExpression& tree, const TreeReader& reader);
void VisitTree(const duckdb::TableRef& tree, const TreeReader& reader);
void VisitTree(const duckdb::QueryNode& tree, const TreeReader& reader);
void VisitTree(const duckdb::ParsedExpression& tree,
               const ScopedTreeReader& reader);
void VisitTree(const duckdb::QueryNode& tree, const ScopedTreeReader& reader);

}  // namespace sdb::catalog
