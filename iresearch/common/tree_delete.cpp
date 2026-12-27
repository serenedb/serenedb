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

#include "iresearch/common/tree_delete.hpp"

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {
namespace {

struct PendingDelete {
  const void* node;
  void (*destroy)(const void* node);
};

thread_local std::vector<PendingDelete>* pending_deletes = nullptr;

void DeleteIteratively(PendingDelete entry) noexcept {
  if (pending_deletes) {
    pending_deletes->push_back(entry);
    return;
  }
  std::vector<PendingDelete> pending{entry};
  pending_deletes = &pending;
  while (!pending.empty()) {
    auto next = pending.back();
    pending.pop_back();
    next.destroy(next.node);
  }
  pending_deletes = nullptr;
}

template<typename NODE>
void Destroy(const void* node) noexcept {
  delete static_cast<const NODE*>(node);
}

template<typename NODE>
void DeleteNode(const NODE* node) noexcept {
  if (!StackDepth::Exceeded()) {
    delete node;
    return;
  }
  DeleteIteratively({node, Destroy<NODE>});
}

}  // namespace

void DeleteTree(Expression* node) noexcept { DeleteNode(node); }

void DeleteTree(LogicalOperator* node) noexcept { DeleteNode(node); }

void DeleteTree(const LogicalTypeInfo* node) noexcept { DeleteNode(node); }

void DeleteTree(ParsedExpression* node) noexcept { DeleteNode(node); }

void DeleteTree(QueryNode* node) noexcept { DeleteNode(node); }

void DeleteTree(TableRef* node) noexcept { DeleteNode(node); }

}  // namespace duckdb
