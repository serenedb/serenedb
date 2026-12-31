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

#include "server/catalog/definition/tree.hpp"

#include <type_traits>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/query_node/copy.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/parser/tableref/show.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"

namespace sdb::catalog {
namespace {

template<typename Visitor>
class Walk {
  static constexpr bool kReads = std::is_base_of_v<TreeReader, Visitor>;

  template<typename T>
  using Seen = std::conditional_t<kReads, const T, T>;
  template<typename T>
  using Owned = Seen<std::unique_ptr<T>>;

 public:
  explicit Walk(const Visitor& visitor) : _visitor{visitor} {}

  void Expression(Seen<duckdb::ParsedExpression>& node) {
    duckdb::StackDepth::Check();
    if constexpr (kReads) {
      for (const auto& child : node.Children()) {
        Expression(child);
      }
    } else {
      for (auto& child : node.ChildrenMutable()) {
        Expression(child);
      }
    }
    switch (node.GetExpressionClass()) {
      case duckdb::ExpressionClass::CAST:
        Expression(
          *irs::utils::downCast<duckdb::CastExpression>(node).GetTargetType());
        break;
      case duckdb::ExpressionClass::SUBQUERY: {
        auto& subquery = irs::utils::downCast<duckdb::SubqueryExpression>(node);
        if constexpr (kReads) {
          Query(subquery.Subquery());
        } else {
          Query(subquery.SubqueryMutable());
        }
        break;
      }
      default:
        break;
    }
    _visitor.expression(node);
  }

  void Query(Seen<duckdb::QueryNode>& node) {
    duckdb::StackDepth::Check();
    if constexpr (std::is_same_v<Visitor, ScopedTreeReader>) {
      _visitor.enter(node);
    }
    for (auto& entry : node.cte_map.map) {
      auto& cte = *entry.second;
      Query(cte.query_node);
      Expressions(cte.payload_aggregates);
    }
    Children(node);
    for (auto& modifier : node.modifiers) {
      Children(*modifier);
    }
    _visitor.query(node);
  }

 private:
  static constexpr bool kScoped = true;

  void Expression(Owned<duckdb::ParsedExpression>& node) {
    if (node) {
      Expression(*node);
      if constexpr (std::is_same_v<Visitor, ReplacingTreeVisitor>) {
        _visitor.replace(node);
      }
    }
  }

  void Expressions(
    Seen<std::vector<std::unique_ptr<duckdb::ParsedExpression>>>& nodes) {
    for (auto& node : nodes) {
      Expression(node);
    }
  }

  void Query(Owned<duckdb::QueryNode>& node) {
    if (node) {
      Query(*node);
    }
  }

  void Queries(Seen<std::vector<std::unique_ptr<duckdb::QueryNode>>>& nodes) {
    for (auto& node : nodes) {
      Query(node);
    }
  }

  void Query(Owned<duckdb::SelectStatement>& statement) {
    if (statement) {
      Query(*statement->node);
    }
  }

  void Relations(Seen<std::vector<std::unique_ptr<duckdb::TableRef>>>& nodes) {
    for (auto& node : nodes) {
      Relation(node);
    }
  }

  void Relation(Owned<duckdb::TableRef>& node) {
    if (!node) {
      return;
    }
    duckdb::StackDepth::Check();
    Children(*node);
    if constexpr (kReads) {
      _visitor.relation(*node);
    } else {
      _visitor.relation(node);
    }
  }

  static void Unknown(const duckdb::QueryNode& node) {
    SDB_ASSERT(node.type == duckdb::QueryNodeType::BOUND_SUBQUERY_NODE);
  }

  static void Unknown(const duckdb::TableRef& node) {
    SDB_ASSERT(node.type == duckdb::TableReferenceType::INVALID ||
               node.type == duckdb::TableReferenceType::CTE ||
               node.type == duckdb::TableReferenceType::BOUND_TABLE_REF);
  }

  static void Unknown(const duckdb::ResultModifier&) { SDB_ASSERT(false); }

#include "server/serialization/children.gen.inc"

  const Visitor& _visitor;
};

}  // namespace

void VisitTree(duckdb::ParsedExpression& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Expression(tree);
}

void VisitTree(duckdb::QueryNode& tree, const TreeVisitor& visitor) {
  Walk{visitor}.Query(tree);
}

void VisitTree(duckdb::ParsedExpression& tree,
               const ReplacingTreeVisitor& visitor) {
  Walk{visitor}.Expression(tree);
}

void VisitTree(duckdb::QueryNode& tree, const ReplacingTreeVisitor& visitor) {
  Walk{visitor}.Query(tree);
}

void VisitTree(const duckdb::ParsedExpression& tree, const TreeReader& reader) {
  Walk{reader}.Expression(tree);
}

void VisitTree(const duckdb::QueryNode& tree, const TreeReader& reader) {
  Walk{reader}.Query(tree);
}

void VisitTree(const duckdb::ParsedExpression& tree,
               const ScopedTreeReader& reader) {
  Walk{reader}.Expression(tree);
}

void VisitTree(const duckdb::QueryNode& tree, const ScopedTreeReader& reader) {
  Walk{reader}.Query(tree);
}

}  // namespace sdb::catalog
