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

namespace duckdb {

class Expression;
class LogicalOperator;
struct LogicalTypeInfo;
class ParsedExpression;
class QueryNode;
class TableRef;

void DeleteTree(Expression* node) noexcept;
void DeleteTree(LogicalOperator* node) noexcept;
void DeleteTree(const LogicalTypeInfo* node) noexcept;
void DeleteTree(ParsedExpression* node) noexcept;
void DeleteTree(QueryNode* node) noexcept;
void DeleteTree(TableRef* node) noexcept;

template<typename NODE>
struct TreeDelete {
  constexpr TreeDelete() noexcept = default;

  template<typename DERIVED>
  TreeDelete(const std::default_delete<DERIVED>&) noexcept {}

  void operator()(NODE* node) const noexcept { DeleteTree(node); }
};

}  // namespace duckdb

template<>
struct std::default_delete<duckdb::Expression>
  : duckdb::TreeDelete<duckdb::Expression> {
  using TreeDelete::TreeDelete;
};

template<>
struct std::default_delete<duckdb::LogicalOperator>
  : duckdb::TreeDelete<duckdb::LogicalOperator> {
  using TreeDelete::TreeDelete;
};

template<>
struct std::default_delete<duckdb::ParsedExpression>
  : duckdb::TreeDelete<duckdb::ParsedExpression> {
  using TreeDelete::TreeDelete;
};

template<>
struct std::default_delete<duckdb::QueryNode>
  : duckdb::TreeDelete<duckdb::QueryNode> {
  using TreeDelete::TreeDelete;
};

template<>
struct std::default_delete<duckdb::TableRef>
  : duckdb::TreeDelete<duckdb::TableRef> {
  using TreeDelete::TreeDelete;
};
