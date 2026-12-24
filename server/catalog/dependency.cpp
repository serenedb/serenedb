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

#include "catalog/dependency.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstdint>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_search_path.hpp>
#include <iresearch/catalog/standard_entry.hpp>
#include <iresearch/function/scalar_macro_function.hpp>
#include <iresearch/function/table_macro_function.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/constraints/foreign_key_constraint.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/collate_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/lambda_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/parsed_data/alter_domain_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_macro_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_trigger_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/merge_query_node.hpp>
#include <iresearch/parser/query_node/recursive_cte_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/merge_into_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/parser/tableref/match_recognize_ref.hpp>
#include <iresearch/parser/tableref/pivotref.hpp>
#include <iresearch/parser/tableref/showref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/entry/search_table.h"
#include "catalog/schema.h"
#include "pg/catalog/functions/pg_catalog/objectaddress.h"
#include "pg/catalog/utils/columns.h"
#include "pg/connection_context.h"

namespace sdb::catalog {
namespace {

enum class Part : uint8_t {
  Whole,
  Owned,
  Column,
  Default,
  Constraint,
};

struct Edge {
  duckdb::CatalogEntry* dependent;
  duckdb::CatalogEntry* subject;
  Part part;
  duckdb::Identifier name;
  duckdb::DependencyDependentFlags flags;
};

Part PartOf(duckdb::AlterTableType alter) {
  switch (alter) {
    case duckdb::AlterTableType::SET_DEFAULT:
      return Part::Default;
    case duckdb::AlterTableType::DROP_CONSTRAINT:
      return Part::Constraint;
    default:
      return Part::Column;
  }
}

bool DependsInParts(const duckdb::CatalogEntry& member) {
  return member.type == duckdb::CatalogType::TABLE_ENTRY ||
         member.type == duckdb::CatalogType::TYPE_ENTRY;
}

int32_t Attnum(const duckdb::CatalogEntry& table,
               const duckdb::Identifier& column) {
  const auto& columns = table.Cast<duckdb::TableCatalogEntry>();
  if (!columns.ColumnExists(column)) {
    return 0;
  }
  return static_cast<int32_t>(columns.GetColumn(column).Logical().index + 1);
}

int64_t ConstraintPosition(const duckdb::CatalogEntry& entry,
                           const duckdb::Identifier& name) {
  const auto* found = pg::ConstraintsOf(entry);
  SDB_ASSERT(found);
  const auto& constraints = *found;
  return absl::c_find_if(constraints,
                         [&](const auto& constraint) {
                           return constraint->constraint_name ==
                                  name.GetIdentifierName();
                         }) -
         constraints.begin();
}

struct EdgeOrder {
  duckdb::idx_t oid;
  Part part;
  int64_t position;

  auto operator<=>(const EdgeOrder&) const = default;
};

EdgeOrder OrderOf(const Edge& edge) {
  int64_t position = 0;
  switch (edge.part) {
    case Part::Column:
      position = -Attnum(*edge.dependent, edge.name);
      break;
    case Part::Default:
      position = Attnum(*edge.dependent, edge.name);
      break;
    case Part::Constraint:
      position = ConstraintPosition(*edge.dependent, edge.name);
      break;
    case Part::Whole:
    case Part::Owned:
      break;
  }
  return {edge.dependent->oid, edge.part, position};
}

std::vector<Edge> Sorted(std::vector<Edge> edges) {
  absl::c_sort(edges, [](const Edge& lhs, const Edge& rhs) {
    return OrderOf(lhs) < OrderOf(rhs);
  });
  return edges;
}

std::string DescribeDependent(duckdb::ClientContext& context,
                              const Edge& edge) {
  switch (edge.part) {
    case Part::Whole:
    case Part::Owned:
      return pg::DescribeObject(context, *edge.dependent);
    case Part::Column:
      return pg::DescribeObject(context, *edge.dependent,
                                Attnum(*edge.dependent, edge.name));
    case Part::Default:
      return absl::StrCat(
        "default value for ",
        pg::DescribeObject(context, *edge.dependent,
                           Attnum(*edge.dependent, edge.name)));
    case Part::Constraint:
      return absl::StrCat("constraint ", edge.name.GetIdentifierName(), " on ",
                          pg::DescribeObject(context, *edge.dependent));
  }
  return {};
}

void ForEachDependent(duckdb::CatalogTransaction transaction,
                      BaseCatalog& catalog, duckdb::idx_t subject,
                      absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  catalog.Oids().ForEachDependent(
    transaction, subject, [&](duckdb::CatalogEntry& member) {
      if (member.oid != subject &&
          member.type != duckdb::CatalogType::SCHEMA_ENTRY) {
        callback(member);
      }
    });
}

bool OwnedBy(const duckdb::CatalogEntry& entry, duckdb::idx_t owner) {
  return absl::c_any_of(entry.Cast<duckdb::StandardEntry>().dependencies.Set(),
                        [&](const duckdb::LogicalDependency& dependency) {
                          return dependency.owned_by && dependency.oid == owner;
                        });
}

std::vector<Edge> DirectDependents(duckdb::CatalogTransaction transaction,
                                   duckdb::CatalogEntry& subject) {
  std::vector<Edge> direct;
  if (subject.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    subject.Cast<Schema>().ScanMembers(
      transaction, [&](duckdb::CatalogEntry& member) {
        if (!member.internal &&
            member.type != duckdb::CatalogType::INDEX_ENTRY) {
          direct.push_back({&member, &subject, Part::Whole, {}});
        }
      });
    return Sorted(std::move(direct));
  }
  if (subject.type == duckdb::CatalogType::DATABASE_ENTRY) {
    auto& context = transaction.GetContext();
    if (auto database = duckdb::DatabaseManager::Get(context).GetDatabase(
          context, subject.name)) {
      irs::containers::FlatHashSet<duckdb::idx_t> seen;
      database->GetCatalog().Cast<BaseCatalog>().Oids().ForEachForeignDependent(
        transaction, [&](duckdb::CatalogEntry& member) {
          if (!seen.insert(member.oid).second) {
            return;
          }
          std::vector<Edge> parts;
          bool whole = !DependsInParts(member);
          for (const auto& dependency :
               member.Cast<duckdb::StandardEntry>().dependencies.Set()) {
            if (whole || dependency.catalog.GetIdentifierName() !=
                           subject.name.GetIdentifierName()) {
              continue;
            }
            if (dependency.subdependencies.empty()) {
              whole = true;
              continue;
            }
            for (const auto& part : dependency.subdependencies) {
              const auto kind = PartOf(part.alter);
              if (absl::c_none_of(parts, [&](const Edge& edge) {
                    return edge.part == kind && edge.name == part.name;
                  })) {
                parts.push_back({&member, &subject, kind, part.name});
              }
            }
          }
          if (whole || parts.empty()) {
            direct.push_back({&member, &subject, Part::Whole, {}});
            return;
          }
          direct.insert(direct.end(), parts.begin(), parts.end());
        });
    }
    return Sorted(std::move(direct));
  }
  auto& catalog = subject.ParentCatalog().Cast<BaseCatalog>();
  ForEachDependent(
    transaction, catalog, subject.oid, [&](duckdb::CatalogEntry& member) {
      if (member.type == duckdb::CatalogType::INDEX_ENTRY &&
          member.Cast<duckdb::IndexCatalogEntry>().table_oid == subject.oid) {
        direct.push_back({&member, &subject, Part::Owned, {}});
        return;
      }
      const bool own_trigger =
        member.type == duckdb::CatalogType::TRIGGER_ENTRY &&
        catalog.Oids().SetOwner(member.oid) == subject.oid;
      const auto& dependencies =
        member.Cast<duckdb::InCatalogEntry>().dependencies.Set();
      for (const auto& dependency : dependencies) {
        if (dependency.oid != subject.oid) {
          continue;
        }
        if (own_trigger || (dependency.owned_by &&
                            member.type != duckdb::CatalogType::TABLE_ENTRY)) {
          direct.push_back(
            {&member, &subject, Part::Owned, {}, dependency.flags});
          continue;
        }
        if (!DependsInParts(member) ||
            (dependency.subdependencies.empty() && !dependency.owned_by)) {
          direct.push_back(
            {&member, &subject, Part::Whole, {}, dependency.flags});
          continue;
        }
        irs::containers::ReserveMore(direct, dependency.subdependencies.size());
        for (const auto& part : dependency.subdependencies) {
          direct.push_back({&member, &subject, PartOf(part.alter), part.name,
                            dependency.flags});
        }
      }
    });
  return Sorted(std::move(direct));
}

class Closure {
 public:
  Closure(duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& root)
    : _transaction{transaction} {
    _seen.insert(root.oid);
    Visit(root);
    std::erase_if(edges, [&](const Edge& edge) {
      return edge.part != Part::Whole && _seen.contains(edge.dependent->oid);
    });
  }

  std::vector<Edge> edges;
  std::vector<duckdb::CatalogEntry*> drops;

 private:
  void Visit(duckdb::CatalogEntry& subject) {
    for (auto& edge : DirectDependents(_transaction, subject)) {
      if (edge.part == Part::Owned &&
          edge.dependent->type == duckdb::CatalogType::TRIGGER_ENTRY) {
        continue;
      }
      if (edge.part != Part::Whole && edge.part != Part::Owned) {
        if (absl::c_none_of(edges, [&](const Edge& known) {
              return known.dependent->oid == edge.dependent->oid &&
                     known.part == edge.part && known.name == edge.name;
            })) {
          edges.push_back(edge);
        }
        continue;
      }
      if (!_seen.insert(edge.dependent->oid).second) {
        continue;
      }
      if (edge.part == Part::Whole) {
        edges.push_back(edge);
      }
      Visit(*edge.dependent);
      drops.push_back(edge.dependent);
    }
  }

  duckdb::CatalogTransaction _transaction;
  irs::containers::FlatHashSet<duckdb::idx_t> _seen;
};

enum class Kind : uint8_t {
  Relation,
  Sequence,
  Function,
  Type,
};

std::optional<Kind> KindOf(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::TABLE_ENTRY:
    case duckdb::CatalogType::VIEW_ENTRY:
    case duckdb::CatalogType::INDEX_ENTRY:
      return Kind::Relation;
    case duckdb::CatalogType::SEQUENCE_ENTRY:
      return Kind::Sequence;
    case duckdb::CatalogType::MACRO_ENTRY:
    case duckdb::CatalogType::TABLE_MACRO_ENTRY:
    case duckdb::CatalogType::SCALAR_FUNCTION_ENTRY:
    case duckdb::CatalogType::TABLE_FUNCTION_ENTRY:
      return Kind::Function;
    case duckdb::CatalogType::TYPE_ENTRY:
      return Kind::Type;
    default:
      return std::nullopt;
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> Resolve(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& dependent,
  duckdb::CatalogType type, const duckdb::QualifiedName& name) {
  auto& catalog = dependent.ParentCatalog().Cast<BaseCatalog>();
  const duckdb::IdentifierEquality equals{catalog.IsCaseSensitive()};
  if (!name.Catalog().empty() && !equals(name.Catalog(), catalog.GetName())) {
    return nullptr;
  }
  const auto in = [&](duckdb::CatalogEntry* schema)
    -> duckdb::optional_ptr<duckdb::CatalogEntry> {
    if (!schema) {
      return nullptr;
    }
    return schema->Cast<Schema>().Set(type).Get(transaction, name.Name());
  };
  if (!name.Schema().empty()) {
    return in(
      catalog
        .LookupSchema(transaction,
                      duckdb::EntryLookupInfo{duckdb::CatalogType::SCHEMA_ENTRY,
                                              name.Parent()},
                      duckdb::OnEntryNotFound::RETURN_NULL)
        .get());
  }
  if (auto found = in(&dependent.ParentSchema(transaction))) {
    return found;
  }
  auto& context = transaction.GetContext();
  for (const auto& path :
       duckdb::ClientData::Get(context).catalog_search_path->Get()) {
    const auto& path_catalog =
      path.GetCatalog().empty()
        ? duckdb::DatabaseManager::GetDefaultDatabase(context)
        : path.GetCatalog();
    if (!equals(path_catalog, catalog.GetName())) {
      continue;
    }
    if (auto found = in(catalog.Set(duckdb::CatalogType::SCHEMA_ENTRY)
                          .Get(transaction, path.GetSchema())
                          .get())) {
      return found;
    }
  }
  return nullptr;
}

bool IsSequenceFunction(const duckdb::Identifier& name) {
  return name == "nextval" || name == "currval" || name == "setval";
}

bool IsIndexOf(const duckdb::CatalogEntry& entry,
               const duckdb::CatalogEntry& table) {
  return entry.type == duckdb::CatalogType::INDEX_ENTRY &&
         entry.Cast<duckdb::IndexCatalogEntry>().table_oid == table.oid;
}

bool HasBody(const duckdb::CatalogEntry& entry) {
  return entry.type == duckdb::CatalogType::VIEW_ENTRY ||
         entry.type == duckdb::CatalogType::MACRO_ENTRY ||
         entry.type == duckdb::CatalogType::TABLE_MACRO_ENTRY;
}

template<typename Visitor>
void VisitBody(duckdb::CreateInfo& info, Visitor& visitor) {
  if (info.type == duckdb::CatalogType::VIEW_ENTRY) {
    visitor.Visit(*info.Cast<duckdb::CreateViewInfo>().query->node);
    return;
  }
  for (auto& macro : info.Cast<duckdb::CreateMacroInfo>().macros) {
    const bool changed = std::exchange(visitor.changed, false);
    if (macro->type == duckdb::MacroType::SCALAR_MACRO) {
      visitor.Visit(*macro->Cast<duckdb::ScalarMacroFunction>().expression);
    } else {
      visitor.Visit(*macro->Cast<duckdb::TableMacroFunction>().query_node);
    }
    for (auto& [parameter, value] : macro->default_parameters) {
      visitor.Visit(*value);
    }
    if (visitor.changed) {
      macro->source.clear();
    }
    visitor.changed = visitor.changed || changed;
  }
}

// The table a statement writes to, which a WITH query of its name can't be
duckdb::TableRef* TargetOf(duckdb::QueryNode& node) {
  switch (node.type) {
    case duckdb::QueryNodeType::UPDATE_QUERY_NODE:
      return node.Cast<duckdb::UpdateQueryNode>().table.get();
    case duckdb::QueryNodeType::DELETE_QUERY_NODE:
      return node.Cast<duckdb::DeleteQueryNode>().table.get();
    case duckdb::QueryNodeType::MERGE_QUERY_NODE:
      return node.Cast<duckdb::MergeQueryNode>().target.get();
    default:
      return nullptr;
  }
}

class Rewriter {
 public:
  Rewriter(duckdb::CatalogTransaction transaction,
           duckdb::CatalogEntry& dependent, duckdb::CatalogEntry& subject,
           Kind kind, const duckdb::Identifier& new_schema,
           const duckdb::Identifier& new_name, bool qualify)
    : _transaction{transaction},
      _dependent{dependent},
      _subject{subject},
      _kind{kind},
      _equals{subject.ParentCatalog().IsCaseSensitive()},
      _new_schema{new_schema},
      _new_name{new_name},
      _qualify{qualify ||
               Resolve(transaction, dependent, subject.type, new_name)} {}

  bool changed = false;

  void VisitTarget(duckdb::QualifiedName& name) {
    if (_kind == Kind::Relation) {
      Rename(name);
    }
  }

  void Visit(duckdb::QueryNode& node) {
    if (_scopes.empty() && _kind == Kind::Relation) {
      _by_schema = _by_schema || NamesSchema(node);
    }
    const auto outer_ctes = _ctes.size();
    _scopes.emplace_back();
    absl::Cleanup leave = [&] {
      _ctes.resize(outer_ctes);
      _scopes.pop_back();
    };
    irs::containers::FlatHashSet<const duckdb::QueryNode*> cte_bodies;
    for (const auto& [name, cte] : node.cte_map.map) {
      cte_bodies.insert(cte->query_node.get());
      const bool recursive =
        cte->query_node->type == duckdb::QueryNodeType::RECURSIVE_CTE_NODE;
      if (recursive) {
        _ctes.push_back(name);
      }
      Visit(*cte->query_node);
      if (!recursive) {
        _ctes.push_back(name);
      }
    }
    if (_kind == Kind::Relation) {
      AddItems(node);
    }
    if (node.type == duckdb::QueryNodeType::INSERT_QUERY_NODE) {
      VisitTarget(node.Cast<duckdb::InsertQueryNode>().qualified_name);
    } else if (auto* target = TargetOf(node)) {
      RenameRef(*target);
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      node,
      {[&](std::unique_ptr<duckdb::ParsedExpression>& child) { Visit(*child); },
       [&](duckdb::TableRef& child) { Visit(child); },
       [&](duckdb::QueryNode& child) {
         if (!cte_bodies.contains(&child)) {
           Visit(child);
         }
       }});
  }

  void Visit(duckdb::ParsedExpression& expr) {
    switch (expr.GetExpressionClass()) {
      case duckdb::ExpressionClass::SUBQUERY:
        Visit(*expr.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
        break;
      case duckdb::ExpressionClass::FUNCTION: {
        auto& function = expr.Cast<duckdb::FunctionExpression>();
        if (_kind == Kind::Function) {
          Rename(function.GetQualifiedNameMutable());
        } else if (_kind == Kind::Sequence &&
                   IsSequenceFunction(function.GetQualifiedName().Name())) {
          RenameLiteral(function);
        }
        break;
      }
      case duckdb::ExpressionClass::TYPE:
        if (_kind == Kind::Type) {
          Rename(expr.Cast<duckdb::TypeExpression>().GetQualifiedNameMutable());
        }
        break;
      case duckdb::ExpressionClass::CAST:
        Visit(expr.Cast<duckdb::CastExpression>().TargetTypeMutable());
        break;
      case duckdb::ExpressionClass::COLUMN_REF:
        RenameQualifier(
          expr.Cast<duckdb::ColumnRefExpression>().ColumnNamesMutable());
        break;
      case duckdb::ExpressionClass::STAR:
        RenameItem(expr.Cast<duckdb::StarExpression>().RelationNameMutable());
        break;
      default:
        break;
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) { Visit(child); });
  }

 private:
  struct Item {
    duckdb::Identifier name;
    bool renamed;
  };

  template<typename Tree>
  bool NamesSchema(Tree& tree) {
    bool found = false;
    const auto look = [&](auto& child) { found = found || NamesSchema(child); };
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      tree,
      {[&](std::unique_ptr<duckdb::ParsedExpression>& child) { look(*child); },
       look, look});
    return found;
  }

  bool NamesSchema(duckdb::ParsedExpression& expr) {
    if (expr.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
      return SubjectAt(
               expr.Cast<duckdb::ColumnRefExpression>().ColumnNames()) != 0;
    }
    bool found =
      expr.GetExpressionClass() == duckdb::ExpressionClass::SUBQUERY &&
      NamesSchema(
        *expr.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) {
        found = found || NamesSchema(child);
      });
    return found;
  }

  size_t SubjectAt(const std::vector<duckdb::Identifier>& names) const {
    constexpr size_t kLongestQualifier = 2;
    for (size_t at = 1; at <= kLongestQualifier && at + 1 < names.size();
         ++at) {
      if (IsSubject({at == 1 ? duckdb::Identifier{} : names[at - 2],
                     names[at - 1], names[at]})) {
        return at;
      }
    }
    return 0;
  }

  void RenameQualifier(std::vector<duckdb::Identifier>& names) {
    if (const auto at = _by_schema ? SubjectAt(names) : 0; at != 0) {
      names[at - 1] = _new_schema;
      names[at] = _new_name;
      changed = true;
    } else if (names.size() > 1) {
      RenameItem(names[0]);
    }
  }

  void RenameItem(duckdb::Identifier& name) {
    for (const auto& items : _scopes | std::views::reverse) {
      const auto item = absl::c_find_if(items, [&](const Item& candidate) {
        return _equals(candidate.name, name);
      });
      if (item == items.end()) {
        continue;
      }
      if (item->renamed) {
        name = _new_name;
        changed = true;
      }
      return;
    }
  }

  void AddItems(duckdb::QueryNode& node) {
    if (node.type == duckdb::QueryNodeType::INSERT_QUERY_NODE) {
      const auto& insert = node.Cast<duckdb::InsertQueryNode>();
      const bool aliased = insert.table_ref && !insert.table_ref->alias.empty();
      _scopes.back().push_back(
        {aliased ? insert.table_ref->alias : insert.qualified_name.Name(),
         !aliased && IsSubject(insert.qualified_name)});
    }
    const auto* target = TargetOf(node);
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      node, {[](std::unique_ptr<duckdb::ParsedExpression>&) {},
             [&](duckdb::TableRef& child) { AddItem(child, &child == target); },
             [](duckdb::QueryNode&) {}});
  }

  void AddItem(duckdb::TableRef& ref, bool target) {
    if (ref.type == duckdb::TableReferenceType::JOIN) {
      duckdb::ParsedExpressionIterator::EnumerateChildren(
        ref, {[](std::unique_ptr<duckdb::ParsedExpression>&) {},
              [&](duckdb::TableRef& child) { AddItem(child, false); },
              [](duckdb::QueryNode&) {}});
      return;
    }
    if (ref.type != duckdb::TableReferenceType::BASE_TABLE ||
        !ref.alias.empty()) {
      _scopes.back().push_back({ref.alias, false});
      return;
    }
    const auto& name = ref.Cast<duckdb::BaseTableRef>().GetQualifiedName();
    _scopes.back().push_back(
      {name.Name(), _by_schema && (target || !IsCte(name)) && IsSubject(name)});
  }

  bool IsCte(const duckdb::QualifiedName& name) const {
    return name.Schema().empty() &&
           absl::c_any_of(_ctes, [&](const duckdb::Identifier& cte) {
             return _equals(cte, name.Name());
           });
  }

  void Visit(duckdb::TableRef& ref) {
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      ref,
      {[&](std::unique_ptr<duckdb::ParsedExpression>& child) { Visit(*child); },
       [&](duckdb::TableRef& child) { Visit(child); },
       [&](duckdb::QueryNode& child) { Visit(child); }});
    if (ref.type != duckdb::TableReferenceType::BASE_TABLE) {
      return;
    }
    if (!IsCte(ref.Cast<duckdb::BaseTableRef>().GetQualifiedName())) {
      RenameRef(ref);
    }
  }

  void RenameRef(duckdb::TableRef& ref) {
    if (_kind != Kind::Relation ||
        ref.type != duckdb::TableReferenceType::BASE_TABLE) {
      return;
    }
    if (Rename(ref.Cast<duckdb::BaseTableRef>().GetQualifiedNameMutable()) &&
        !_by_schema && ref.alias.empty() &&
        !_equals(_new_name, _subject.name)) {
      ref.alias = _subject.name;
    }
  }

  void RenameLiteral(duckdb::FunctionExpression& function) {
    auto& arguments = function.GetArgumentsMutable();
    if (arguments.empty()) {
      return;
    }
    auto* argument = &arguments[0].GetExpressionMutable();
    if (*argument &&
        (*argument)->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
      auto& cast = (*argument)->Cast<duckdb::CastExpression>();
      if (cast.TargetType().GetQualifiedName().Name() == "regclass") {
        argument = &cast.ChildMutable();
      }
    }
    if (!*argument || (*argument)->GetExpressionClass() !=
                        duckdb::ExpressionClass::CONSTANT) {
      return;
    }
    const auto& literal =
      (*argument)->Cast<duckdb::ConstantExpression>().GetLiteral();
    if (literal.kind != duckdb::LiteralKind::STRING) {
      return;
    }
    auto name = duckdb::QualifiedName::Parse(
      literal.text, duckdb::IdentifierCaseMode::LOWERCASE);
    if (Rename(name)) {
      *argument = duckdb::ConstantExpression::String(name.ToString());
    }
  }

  bool IsSubject(const duckdb::QualifiedName& name) const {
    if (!_equals(name.Name(), _subject.name)) {
      return false;
    }
    const auto found = Resolve(_transaction, _dependent, _subject.type, name);
    return found && found->oid == _subject.oid;
  }

  bool Rename(duckdb::QualifiedName& name) {
    if (!IsSubject(name)) {
      return false;
    }
    if (name.Schema().empty() && !_qualify) {
      if (_equals(_new_name, name.Name())) {
        return false;
      }
      name = name.WithName(_new_name);
    } else {
      name = duckdb::QualifiedName{name.Catalog(), _new_schema, _new_name};
    }
    changed = true;
    return true;
  }

  duckdb::CatalogTransaction _transaction;
  duckdb::CatalogEntry& _dependent;
  duckdb::CatalogEntry& _subject;
  Kind _kind;
  duckdb::IdentifierEquality _equals;
  const duckdb::Identifier& _new_schema;
  const duckdb::Identifier& _new_name;
  bool _qualify;
  bool _by_schema = false;
  std::vector<duckdb::Identifier> _ctes;
  std::vector<std::vector<Item>> _scopes;
};

class ColumnRewriter {
 public:
  ColumnRewriter(duckdb::CatalogTransaction transaction,
                 duckdb::CatalogEntry& dependent, duckdb::CatalogEntry& table,
                 const duckdb::Identifier& old_column,
                 const duckdb::Identifier& new_column, bool keeps_old_name)
    : _transaction{transaction},
      _dependent{dependent},
      _table{table},
      _equals{table.ParentCatalog().IsCaseSensitive()},
      _old_column{old_column},
      _new_column{new_column},
      _position{ColumnPosition(table, old_column)},
      _keeps_old_name{keeps_old_name} {}

  bool changed = false;
  bool expands_all = false;
  bool uncertain = false;

  void VisitTrigger(duckdb::CreateTriggerInfo& trigger, bool own) {
    Scope row{.complete = true};
    if (own) {
      RenameColumns(trigger.columns);
      for (const auto* alias :
           {&trigger.referencing_new_table, &trigger.referencing_old_table}) {
        if (!alias->empty()) {
          _transitions.push_back(*alias);
        }
      }
    }
    if (trigger.for_each == duckdb::TriggerForEach::ROW) {
      const duckdb::Identifier name{
        duckdb::Binder::RowScopeName(trigger.event_type)};
      if (own) {
        row.qualifiers.push_back(name);
      } else {
        row.others.push_back(name);
        row.known = false;
      }
    }
    _scopes.push_back(&row);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    Visit(*trigger.trigger_action);
  }

  void Visit(duckdb::ParsedExpression& expr) { Rewrite(expr); }

  // Returns whether the output still has the column under the table's name for
  // it
  bool Visit(duckdb::QueryNode& node) {
    const auto outer_ctes = _ctes.size();
    absl::Cleanup leave = [&] {
      _ctes.erase(_ctes.begin() + outer_ctes, _ctes.end());
    };
    for (auto& [name, cte] : node.cte_map.map) {
      if (cte->query_node) {
        const bool passes = Visit(*cte->query_node);
        _ctes.emplace_back(name, passes && ShownBehind(cte->aliases));
      }
    }
    switch (node.type) {
      case duckdb::QueryNodeType::SELECT_NODE:
        return VisitSelect(node.Cast<duckdb::SelectNode>());
      case duckdb::QueryNodeType::INSERT_QUERY_NODE:
        return VisitInsert(node.Cast<duckdb::InsertQueryNode>());
      case duckdb::QueryNodeType::UPDATE_QUERY_NODE:
        return VisitUpdate(node.Cast<duckdb::UpdateQueryNode>());
      case duckdb::QueryNodeType::DELETE_QUERY_NODE:
        return VisitDelete(node.Cast<duckdb::DeleteQueryNode>());
      case duckdb::QueryNodeType::MERGE_QUERY_NODE:
        return VisitMerge(node.Cast<duckdb::MergeQueryNode>());
      case duckdb::QueryNodeType::SET_OPERATION_NODE: {
        auto& children = node.Cast<duckdb::SetOperationNode>().children;
        bool passes = false;
        for (auto& child : children) {
          passes |= Visit(*child) && child == children.front();
        }
        Scope output{.known = false, .complete = true};
        (passes ? output.passing : output.others).emplace_back();
        _scopes.push_back(&output);
        absl::Cleanup pop = [&] { _scopes.pop_back(); };
        RewriteModifiers(node);
        return passes;
      }
      case duckdb::QueryNodeType::RECURSIVE_CTE_NODE: {
        auto& cte = node.Cast<duckdb::RecursiveCTENode>();
        const bool passes = Visit(*cte.left);
        const bool shown = passes && ShownBehind(cte.aliases);
        _ctes.emplace_back(cte.ctename, shown);
        Visit(*cte.right);
        Scope output{.known = false, .complete = true};
        (shown ? output.passing : output.others).push_back(cte.ctename);
        _scopes.push_back(&output);
        absl::Cleanup pop = [&] { _scopes.pop_back(); };
        for (auto& target : cte.key_targets) {
          Rewrite(*target);
        }
        return passes;
      }
      default:
        return false;
    }
  }

 private:
  struct Scope {
    std::vector<duckdb::Identifier> qualifiers;
    std::vector<duckdb::Identifier> passing;
    std::vector<duckdb::Identifier> others;
    std::vector<duckdb::ParsedExpression*> conditions;
    bool known = true;
    bool other_has_column = false;
    bool other_has_new_name = false;
    bool merged = false;
    bool complete = false;

    size_t Showing() const { return qualifiers.size() + passing.size(); }

    bool MayHaveNewName() const {
      return other_has_new_name || (!known && !others.empty());
    }
  };

  struct Cte {
    duckdb::Identifier name;
    bool passes;
  };

  static size_t ColumnPosition(const duckdb::CatalogEntry& relation,
                               const duckdb::Identifier& column) {
    if (relation.type == duckdb::CatalogType::TABLE_ENTRY) {
      const auto& columns =
        relation.Cast<duckdb::TableCatalogEntry>().GetColumns();
      if (columns.ColumnExists(column)) {
        return columns.GetColumn(column).Logical().index;
      }
    }
    return std::numeric_limits<size_t>::max();
  }

  auto OldColumn() const {
    return [this](const duckdb::Identifier& name) {
      return _equals(name, _old_column);
    };
  }

  bool ShownBehind(std::span<const duckdb::Identifier> aliases) const {
    return aliases.size() <= _position && absl::c_none_of(aliases, OldColumn());
  }

  void Complete(Scope& scope) {
    scope.complete = true;
    uncertain = uncertain || scope.merged;
    for (auto* condition : scope.conditions) {
      Rewrite(*condition);
    }
  }

  bool VisitSelect(duckdb::SelectNode& select) {
    Scope scope;
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    if (select.from_table) {
      VisitFrom(*select.from_table, scope);
    }
    Complete(scope);
    const auto names_output = [&](const duckdb::Identifier& name) {
      return absl::c_any_of(select.select_list, [&](const auto& item) {
        return item->HasAlias() && _equals(item->GetAlias(), name);
      });
    };
    const bool old_is_output = names_output(_old_column);
    const bool new_is_output = names_output(_new_column);
    const bool passes = RewriteOutputs(select.select_list);
    uncertain =
      uncertain ||
      (passes && (scope.MayHaveNewName() ||
                  absl::c_any_of(select.select_list, [&](const auto& item) {
                    return item->GetExpressionClass() !=
                             duckdb::ExpressionClass::STAR &&
                           _equals(duckdb::Identifier{item->GetColumnName()},
                                   _new_column);
                  })));
    for (auto* expr : {&select.where_clause, &select.having, &select.qualify}) {
      if (*expr) {
        Rewrite(**expr);
      }
    }
    for (auto& group : select.groups.group_expressions) {
      Rewrite(*group);
    }
    duckdb::ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      select, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
        auto& key = SortKey(*child);
        const bool bare =
          key.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF &&
          !key.Cast<duckdb::ColumnRefExpression>().IsQualified();
        if (bare && old_is_output) {
          return;
        }
        if (Rewrite(key) && bare && new_is_output) {
          uncertain = true;
        }
      });
    return passes;
  }

  static duckdb::ParsedExpression& SortKey(duckdb::ParsedExpression& item) {
    return item.GetExpressionClass() == duckdb::ExpressionClass::COLLATE
             ? *item.Cast<duckdb::CollateExpression>().ChildMutable()
             : item;
  }

  bool RewriteOutputs(
    std::vector<std::unique_ptr<duckdb::ParsedExpression>>& items) {
    bool passes = false;
    for (auto& item : items) {
      if (item->GetExpressionClass() == duckdb::ExpressionClass::STAR) {
        passes |= RewriteStar(item->Cast<duckdb::StarExpression>());
      } else if (Rewrite(*item) && !item->HasAlias()) {
        item->SetAlias(_old_column);
      }
    }
    return passes;
  }

  bool RewriteStar(duckdb::StarExpression& star) {
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      star, [&](duckdb::ParsedExpression& child) { Rewrite(child); });
    const auto& scope = *_scopes.back();
    const auto& relation = star.RelationName();
    const auto covered = [&](const duckdb::Identifier& name) {
      return relation.empty() || _equals(name, relation);
    };
    const bool ours = absl::c_any_of(scope.qualifiers, covered);
    expands_all = expands_all || ours;
    if (!ours && absl::c_none_of(scope.passing, covered)) {
      return false;
    }
    bool shown = !star.Expression();
    duckdb::qualified_column_set_t excluded;
    for (auto column : star.ExcludeList()) {
      if (column.table.empty() && scope.other_has_column) {
        excluded.insert(column);
      }
      shown &= !RenameListed(column, scope);
      excluded.insert(std::move(column));
    }
    star.ExcludeListMutable() = std::move(excluded);
    duckdb::qualified_column_map_t<duckdb::Identifier> renamed;
    for (auto& [name, alias] : star.RenameListMutable()) {
      auto column = name;
      shown &= !RenameListed(column, scope);
      renamed.emplace(std::move(column), std::move(alias));
    }
    star.RenameListMutable() = std::move(renamed);
    auto& replaced = star.ReplaceListMutable();
    if (auto value = replaced.find(_old_column); value != replaced.end()) {
      auto expression = std::move(value->second);
      replaced.erase(value);
      replaced.emplace(_new_column, std::move(expression));
      changed = true;
    }
    return shown;
  }

  bool RenameListed(duckdb::QualifiedColumnName& column, const Scope& scope) {
    const auto lists = [&](const duckdb::Identifier& relation) {
      return column.table.empty() || _equals(relation, column.table);
    };
    if (!_equals(column.column, _old_column) ||
        (absl::c_none_of(scope.qualifiers, lists) &&
         absl::c_none_of(scope.passing, lists))) {
      return false;
    }
    uncertain = uncertain ||
                (column.table.empty() && !scope.known && !scope.others.empty());
    column.column = _new_column;
    changed = true;
    return true;
  }

  void RewriteModifiers(duckdb::QueryNode& node) {
    duckdb::ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      node, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
        Rewrite(*child);
      });
  }

  void RenameColumns(std::vector<duckdb::Identifier>& columns) {
    for (auto& column : columns) {
      if (_equals(column, _old_column)) {
        column = _new_column;
        changed = true;
      }
    }
  }

  void AddBase(const duckdb::QualifiedName& name,
               const duckdb::Identifier& alias, Scope& scope) {
    const auto& qualifier = alias.empty() ? name.Name() : alias;
    if (name.Catalog().empty() && name.Schema().empty() &&
        absl::c_any_of(_transitions, [&](const duckdb::Identifier& t) {
          return _equals(t, name.Name());
        })) {
      scope.qualifiers.push_back(qualifier);
      return;
    }
    auto found =
      Resolve(_transaction, _dependent, duckdb::CatalogType::TABLE_ENTRY, name);
    if (!found) {
      const auto index = Resolve(_transaction, _dependent,
                                 duckdb::CatalogType::INDEX_ENTRY, name);
      if (index && IsIndexOf(*index, _table)) {
        found = &_table;
      }
    }
    if (!found && !name.Catalog().empty() && !name.Schema().empty() &&
        _equals(name.Catalog(), _table.ParentCatalog().GetName()) &&
        _equals(name.Schema(), _table.ParentSchema(_transaction).name) &&
        _equals(name.Name(), _table.name)) {
      found = &_table;
    }
    if (found && found->oid == _table.oid) {
      scope.qualifiers.push_back(qualifier);
      return;
    }
    scope.others.push_back(qualifier);
    if (!found || found->type != duckdb::CatalogType::TABLE_ENTRY) {
      scope.known = false;
      return;
    }
    const auto& other = found->Cast<duckdb::TableCatalogEntry>();
    scope.other_has_column |= other.ColumnExists(_old_column);
    scope.other_has_new_name |= other.ColumnExists(_new_column);
  }

  void KeepOldName(duckdb::BaseTableRef& ref) {
    if (ref.alias.empty()) {
      ref.alias = ref.Table();
    }
    const auto& columns = _table.Cast<duckdb::TableCatalogEntry>().GetColumns();
    SDB_ASSERT(_position < columns.LogicalColumnCount());
    auto& names = ref.column_name_alias;
    while (names.size() < _position) {
      names.push_back(
        columns.GetColumn(duckdb::LogicalIndex{names.size()}).Name());
    }
    names.push_back(_old_column);
    changed = true;
  }

  void AddRef(duckdb::BaseTableRef& ref, Scope& scope) {
    const auto& name = ref.GetQualifiedName();
    const bool shown = ShownBehind(ref.column_name_alias);
    if (name.Catalog().empty() && name.Schema().empty()) {
      for (const auto& cte : _ctes | std::views::reverse) {
        if (_equals(cte.name, name.Name())) {
          (cte.passes && shown ? scope.passing : scope.others)
            .push_back(ref.alias.empty() ? name.Name() : ref.alias);
          scope.known = false;
          return;
        }
      }
    }
    const auto ours = scope.qualifiers.size();
    AddBase(name, ref.alias, scope);
    if (scope.qualifiers.size() == ours || (shown && !_keeps_old_name)) {
      return;
    }
    if (shown) {
      KeepOldName(ref);
    } else {
      expands_all = true;
    }
    scope.others.push_back(std::move(scope.qualifiers.back()));
    scope.qualifiers.pop_back();
  }

  void AddTarget(duckdb::QueryNode& node, Scope& scope) {
    auto* target = TargetOf(node);
    if (!target) {
      return;
    }
    if (target->type == duckdb::TableReferenceType::BASE_TABLE) {
      AddBase(target->Cast<duckdb::BaseTableRef>().GetQualifiedName(),
              target->alias, scope);
    } else {
      VisitFrom(*target, scope);
    }
  }

  bool VisitInsert(duckdb::InsertQueryNode& insert) {
    if (insert.select_statement) {
      Visit(*insert.select_statement->node);
    }
    Scope scope{.complete = true};
    AddBase(insert.qualified_name,
            insert.table_ref ? insert.table_ref->alias : duckdb::Identifier{},
            scope);
    auto* conflict = insert.on_conflict_info.get();
    const bool target = !scope.qualifiers.empty();
    if (target) {
      RenameColumns(insert.columns);
      if (conflict) {
        RenameColumns(conflict->indexed_columns);
      }
      scope.qualifiers.push_back(duckdb::Identifier{"excluded"});
    }
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    if (conflict && conflict->condition) {
      Rewrite(*conflict->condition);
    }
    if (conflict && conflict->set_info) {
      RewriteSet(*conflict->set_info, target);
    }
    return RewriteOutputs(insert.returning_list);
  }

  void RewriteSet(duckdb::UpdateSetInfo& set, bool target) {
    if (target) {
      RenameColumns(set.columns);
    }
    for (auto& expression : set.expressions) {
      Rewrite(*expression);
    }
    if (set.condition) {
      Rewrite(*set.condition);
    }
  }

  bool VisitUpdate(duckdb::UpdateQueryNode& update) {
    Scope scope;
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    AddTarget(update, scope);
    const bool target = !scope.qualifiers.empty();
    if (update.from_table) {
      VisitFrom(*update.from_table, scope);
    }
    Complete(scope);
    if (update.set_info) {
      RewriteSet(*update.set_info, target);
    }
    return RewriteOutputs(update.returning_list);
  }

  bool VisitMerge(duckdb::MergeQueryNode& merge) {
    Scope scope;
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    AddTarget(merge, scope);
    const bool target = !scope.qualifiers.empty();
    VisitFrom(*merge.source, scope);
    if (merge.join_condition) {
      scope.conditions.push_back(merge.join_condition.get());
    }
    scope.merged =
      scope.merged || (scope.Showing() != 0 &&
                       absl::c_any_of(merge.using_columns, OldColumn()));
    Complete(scope);
    for (auto& [_, actions] : merge.actions) {
      for (auto& action : actions) {
        if (action->condition) {
          Rewrite(*action->condition);
        }
        if (action->update_info) {
          RewriteSet(*action->update_info, target);
        }
        if (target) {
          RenameColumns(action->insert_columns);
          if (action->exclude_columns.erase(_old_column) != 0) {
            action->exclude_columns.insert(_new_column);
            changed = true;
          }
        }
        for (auto& expression : action->expressions) {
          Rewrite(*expression);
        }
      }
    }
    return RewriteOutputs(merge.returning_list);
  }

  bool VisitDelete(duckdb::DeleteQueryNode& del) {
    Scope scope;
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    AddTarget(del, scope);
    for (auto& clause : del.using_clauses) {
      VisitFrom(*clause, scope);
    }
    Complete(scope);
    if (del.condition) {
      Rewrite(*del.condition);
    }
    return RewriteOutputs(del.returning_list);
  }

  void VisitFrom(duckdb::TableRef& ref, Scope& scope) {
    switch (ref.type) {
      case duckdb::TableReferenceType::BASE_TABLE:
        AddRef(ref.Cast<duckdb::BaseTableRef>(), scope);
        break;
      case duckdb::TableReferenceType::JOIN: {
        auto& join = ref.Cast<duckdb::JoinRef>();
        const auto ours = scope.Showing();
        VisitFrom(*join.left, scope);
        VisitFrom(*join.right, scope);
        if (join.condition) {
          scope.conditions.push_back(join.condition.get());
        }
        if (join.ranking_expression) {
          scope.conditions.push_back(join.ranking_expression.get());
        }
        if (scope.Showing() != ours &&
            (join.ref_type == duckdb::JoinRefType::NATURAL ||
             absl::c_any_of(join.using_columns, [&](const auto& column) {
               return _equals(column, _old_column);
             }))) {
          scope.merged = true;
        }
        break;
      }
      case duckdb::TableReferenceType::EMPTY_FROM:
        break;
      case duckdb::TableReferenceType::TABLE_FUNCTION:
        for (auto& argument : ref.Cast<duckdb::TableFunctionRef>()
                                .function->Cast<duckdb::FunctionExpression>()
                                .GetArgumentsMutable()) {
          scope.conditions.push_back(
            &ArgumentValue(*argument.GetExpressionMutable()));
        }
        scope.others.push_back(ref.alias);
        scope.known = false;
        break;
      case duckdb::TableReferenceType::SHOW_REF:
        if (auto& query = ref.Cast<duckdb::ShowRef>().query) {
          const bool expands = expands_all;
          Visit(*query);
          expands_all = expands;
        }
        scope.others.push_back(ref.alias);
        scope.known = false;
        break;
      default:
        VisitDerived(ref, scope);
        break;
    }
  }

  static duckdb::ParsedExpression& ArgumentValue(
    duckdb::ParsedExpression& argument) {
    if (argument.GetExpressionType() == duckdb::ExpressionType::COMPARE_EQUAL) {
      auto& comparison = argument.Cast<duckdb::ComparisonExpression>();
      if (comparison.Left().GetExpressionClass() ==
            duckdb::ExpressionClass::COLUMN_REF &&
          !comparison.Left()
             .Cast<duckdb::ColumnRefExpression>()
             .IsQualified()) {
        return *comparison.RightMutable();
      }
    }
    return argument;
  }

  void VisitDerived(duckdb::TableRef& ref, Scope& scope) {
    Scope source;
    bool passes = false;
    _scopes.push_back(&source);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      ref, {[&](std::unique_ptr<duckdb::ParsedExpression>& child) {
              source.conditions.push_back(child.get());
            },
            [&](duckdb::TableRef& child) { VisitFrom(child, source); },
            [&](duckdb::QueryNode& child) { passes = Visit(child); }});
    if (source.Showing() != 0) {
      if (ref.type == duckdb::TableReferenceType::PIVOT) {
        passes = PassesPivot(ref.Cast<duckdb::PivotRef>(), source);
      } else if (ref.type == duckdb::TableReferenceType::MATCH_RECOGNIZE) {
        passes =
          PassesMatch(*ref.Cast<duckdb::MatchRecognizeRef>().config, source);
      }
    }
    Complete(source);
    (passes && ShownBehind(ref.column_name_alias) ? scope.passing
                                                  : scope.others)
      .push_back(ref.alias);
    scope.known = false;
  }

  bool PassesPivot(duckdb::PivotRef& pivot, const Scope& source) {
    if (pivot.groups.empty()) {
      return absl::c_none_of(
        source.conditions, [&](const duckdb::ParsedExpression* condition) {
          bool reads = false;
          duckdb::ParsedExpressionIterator::VisitExpression<
            duckdb::ColumnRefExpression>(
            *condition, [&](const duckdb::ColumnRefExpression& column) {
              reads |= absl::c_any_of(column.ColumnNames(), OldColumn());
            });
          return reads;
        });
    }
    const bool passes = absl::c_any_of(pivot.groups, OldColumn());
    RenameColumns(pivot.groups);
    return passes;
  }

  bool PassesMatch(const duckdb::MatchRecognizeConfig& config, Scope& source) {
    std::erase(source.conditions, config.pattern.get());
    std::vector<duckdb::Identifier> variables;
    duckdb::ParsedExpressionIterator::VisitExpression<
      duckdb::ColumnRefExpression>(
      *config.pattern, [&](const duckdb::ColumnRefExpression& variable) {
        variables.push_back(variable.GetColumnName());
      });
    for (const auto& subset : config.subsets) {
      variables.emplace_back(subset.name);
    }
    uncertain = uncertain ||
                (config.define_auto && absl::c_any_of(variables, OldColumn()));
    absl::c_move(variables, std::back_inserter(source.qualifiers));
    return duckdb::MatchRecognizeReportsRows(config.rows_per_match) ||
           absl::c_any_of(
             config.partition_expressions,
             [&](const std::unique_ptr<duckdb::ParsedExpression>& partition) {
               return partition->GetExpressionClass() ==
                        duckdb::ExpressionClass::COLUMN_REF &&
                      _equals(partition->Cast<duckdb::ColumnRefExpression>()
                                .GetColumnName(),
                              _old_column);
             });
  }

  bool Qualifies(const duckdb::Identifier& name) const {
    const auto named = [&](const duckdb::Identifier& q) {
      return _equals(q, name);
    };
    return absl::c_any_of(_scopes, [&](const Scope* scope) {
      return absl::c_any_of(scope->qualifiers, named) ||
             absl::c_any_of(scope->passing, named) ||
             absl::c_any_of(scope->others, named);
    });
  }

  size_t ColumnAt(const std::vector<duckdb::Identifier>& names) const {
    if (names.size() > 1 && Qualifies(names[0])) {
      return 1;
    }
    if (names.size() > 2 && Qualifies(names[1])) {
      return 2;
    }
    return 0;
  }

  bool Ours(const std::vector<duckdb::Identifier>& names, size_t at) {
    for (auto i = _scopes.size(); i-- > 0;) {
      const auto& scope = *_scopes[i];
      if (at > 0) {
        const auto& qualifier = names[at - 1];
        const auto named = [&](const duckdb::Identifier& q) {
          return _equals(q, qualifier);
        };
        if (absl::c_any_of(scope.qualifiers, named) ||
            absl::c_any_of(scope.passing, named)) {
          return true;
        }
        if (absl::c_any_of(scope.others, named)) {
          return false;
        }
        continue;
      }
      if (scope.Showing() != 0) {
        return !scope.merged;
      }
      if (scope.other_has_column) {
        return false;
      }
      if (!scope.known) {
        uncertain =
          uncertain ||
          absl::c_any_of(std::span{_scopes}.first(i), [](const Scope* outer) {
            return outer->complete && outer->Showing() != 0;
          });
        return false;
      }
    }
    return false;
  }

  void AddParameters(const duckdb::LambdaExpression& lambda) {
    std::string not_a_lambda;
    const auto parameters = lambda.ExtractColumnRefExpressions(not_a_lambda);
    if (!not_a_lambda.empty()) {
      return;
    }
    for (const duckdb::ParsedExpression& parameter : parameters) {
      _parameters.push_back(
        parameter.Cast<duckdb::ColumnRefExpression>().GetColumnName());
    }
  }

  bool IsParameter(const duckdb::Identifier& name) const {
    return absl::c_any_of(_parameters, [&](const auto& parameter) {
      return _equals(parameter, name);
    });
  }

  bool ReadsFieldOfRow(const duckdb::OperatorExpression& access) {
    const auto& row = *access.GetChildren()[0];
    const auto& field = *access.GetChildren()[1];
    if (row.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
        field.GetExpressionClass() != duckdb::ExpressionClass::CONSTANT ||
        !_equals(
          duckdb::Identifier{
            field.Cast<duckdb::ConstantExpression>().GetLiteral().text},
          _old_column)) {
      return false;
    }
    const std::vector<duckdb::Identifier> names{
      row.Cast<duckdb::ColumnRefExpression>().GetColumnName(), _old_column};
    return ColumnAt(names) == 1 && Ours(names, 1);
  }

  bool Rewrite(duckdb::ParsedExpression& expr) {
    const auto outer_parameters = _parameters.size();
    absl::Cleanup leave = [&] { _parameters.resize(outer_parameters); };
    if (expr.GetExpressionClass() == duckdb::ExpressionClass::SUBQUERY) {
      Visit(*expr.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
    } else if (expr.GetExpressionClass() == duckdb::ExpressionClass::LAMBDA) {
      AddParameters(expr.Cast<duckdb::LambdaExpression>());
    } else if (expr.GetExpressionType() ==
                 duckdb::ExpressionType::STRUCT_EXTRACT &&
               ReadsFieldOfRow(expr.Cast<duckdb::OperatorExpression>())) {
      uncertain = true;
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) { Rewrite(child); });
    if (expr.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return false;
    }
    auto& reference = expr.Cast<duckdb::ColumnRefExpression>();
    auto& names = reference.ColumnNamesMutable();
    const auto at = ColumnAt(names);
    if (!_equals(names[at], _old_column) ||
        (at == 0 && IsParameter(_old_column)) || !Ours(names, at)) {
      return false;
    }
    uncertain = uncertain || (at == 0 && IsParameter(_new_column));
    names[at] = _new_column;
    changed = true;
    return at + 1 == names.size();
  }

  duckdb::CatalogTransaction _transaction;
  duckdb::CatalogEntry& _dependent;
  duckdb::CatalogEntry& _table;
  duckdb::IdentifierEquality _equals;
  const duckdb::Identifier& _old_column;
  const duckdb::Identifier& _new_column;
  const size_t _position;
  const bool _keeps_old_name;
  std::vector<const Scope*> _scopes;
  std::vector<duckdb::Identifier> _transitions;
  std::vector<duckdb::Identifier> _parameters;
  std::vector<Cte> _ctes;
};

SearchTableEntry& TriggerTable(duckdb::CatalogTransaction transaction,
                               duckdb::CatalogEntry& trigger) {
  auto& catalog = trigger.ParentCatalog().Cast<BaseCatalog>();
  auto table =
    catalog.LookupOid(transaction, catalog.Oids().SetOwner(trigger.oid));
  SDB_ASSERT(table);
  return table->Cast<SearchTableEntry>();
}

bool Shown(duckdb::CatalogTransaction transaction,
           duckdb::CatalogEntry& entry) {
  auto& context = transaction.GetContext();
  return duckdb::CatalogEntryRetriever(context).Shows(entry);
}

void ReplaceTrigger(duckdb::CatalogTransaction transaction,
                    duckdb::CatalogEntry& trigger,
                    duckdb::CreateTriggerInfo& info) {
  TriggerTable(transaction, trigger).ReplaceTrigger(transaction, info);
}

[[noreturn]] void RefuseColumnRename(duckdb::CatalogTransaction transaction,
                                     const duckdb::CatalogEntry& table,
                                     const duckdb::Identifier& old_column,
                                     duckdb::CatalogEntry& dependent) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
    ERR_MSG("cannot rename column ", old_column.GetIdentifierName(),
            " of table ", table.name.GetIdentifierName(),
            " because other objects depend on it"),
    ERR_DETAIL(Shown(transaction, dependent)
                 ? pg::DescribeObject(transaction.GetContext(), dependent)
                 : std::string{"another object"},
               " refers to the column where its rename cannot be followed"));
}

std::unique_ptr<duckdb::CreateInfo> RenameInDefinition(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& dependent,
  duckdb::CatalogEntry& table, const duckdb::Identifier& old_column,
  const duckdb::Identifier& new_column,
  absl::FunctionRef<void(duckdb::CreateInfo&, ColumnRewriter&)> rename) {
  for (const bool keeps_old_name : {false, true}) {
    ColumnRewriter rewriter{transaction, dependent,  table,
                            old_column,  new_column, keeps_old_name};
    auto info = dependent.GetInfo();
    rename(*info, rewriter);
    if (!rewriter.uncertain) {
      return rewriter.changed ? std::move(info) : nullptr;
    }
  }
  RefuseColumnRename(transaction, table, old_column, dependent);
}

bool KeepOutputNames(duckdb::CreateViewInfo& view,
                     const duckdb::Identifier& renamed,
                     const duckdb::IdentifierEquality& equals) {
  if (!view.aliases.empty()) {
    return false;
  }
  view.aliases = view.names;
  return absl::c_any_of(view.names, [&](const duckdb::Identifier& name) {
    return equals(name, renamed);
  });
}

void Rewrite(duckdb::CatalogTransaction transaction, const Edge& edge,
             Kind kind, const duckdb::Identifier& new_schema,
             const duckdb::Identifier& new_name, bool qualify,
             std::vector<PendingDefault>& defaults) {
  auto& dependent = *edge.dependent;
  if (dependent.type == duckdb::CatalogType::INDEX_ENTRY &&
      edge.part == Part::Whole) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG(
        "cannot rename ",
        absl::AsciiStrToLower(duckdb::CatalogTypeToString(edge.subject->type)),
        " \"", edge.subject->name.GetIdentifierName(),
        "\" because other objects depend on it"),
      ERR_DETAIL(
        Shown(transaction, dependent)
          ? absl::StrCat("index \"", dependent.name.GetIdentifierName(), "\"")
          : std::string{"another index"},
        " depends on it by name"));
  }
  Rewriter rewriter{transaction, dependent, *edge.subject, kind,
                    new_schema,  new_name,  qualify};
  auto& schema = dependent.ParentSchema(transaction).Cast<Schema>();
  if (HasBody(dependent)) {
    auto info = dependent.GetInfo();
    VisitBody(*info, rewriter);
    if (rewriter.changed) {
      schema.Alter(transaction, *info->GetAlterInfo());
    }
    return;
  }
  if (dependent.type == duckdb::CatalogType::TRIGGER_ENTRY) {
    auto info = dependent.GetInfo();
    auto& trigger = info->Cast<duckdb::CreateTriggerInfo>();
    if (edge.part == Part::Owned) {
      rewriter.VisitTarget(trigger.base_table->GetQualifiedNameMutable());
    }
    rewriter.Visit(*trigger.trigger_action);
    if (rewriter.changed) {
      ReplaceTrigger(transaction, dependent, trigger);
    }
    return;
  }
  if (dependent.type != duckdb::CatalogType::TABLE_ENTRY ||
      edge.part != Part::Default) {
    return;
  }
  const auto& table = dependent.Cast<duckdb::TableCatalogEntry>();
  if (!table.ColumnExists(edge.name)) {
    return;
  }
  const auto& column = table.GetColumn(edge.name);
  if (!column.HasDefaultValue()) {
    return;
  }
  const auto pending =
    absl::c_find_if(defaults, [&](const PendingDefault& candidate) {
      return candidate.table == table.oid && candidate.column == column.Name();
    });
  if (pending != defaults.end()) {
    rewriter.Visit(*pending->value);
    return;
  }
  auto value = column.DefaultValue().Copy();
  rewriter.Visit(*value);
  if (rewriter.changed) {
    defaults.push_back({table.oid, column.Name(), std::move(value)});
  }
}

std::vector<Edge> ColumnReaders(duckdb::CatalogTransaction transaction,
                                duckdb::CatalogEntry& table) {
  auto readers = DirectDependents(transaction, table);
  for (size_t i = 0, direct = readers.size(); i < direct; ++i) {
    if (IsIndexOf(*readers[i].dependent, table)) {
      absl::c_move(DirectDependents(transaction, *readers[i].dependent),
                   std::back_inserter(readers));
    }
  }
  return readers;
}

std::string DependsLine(const duckdb::CatalogEntry& dependent,
                        const duckdb::CatalogEntry& subject) {
  std::string line = absl::StrCat(
    absl::AsciiStrToLower(duckdb::CatalogTypeToString(dependent.type)), " ",
    duckdb::SQLQuotedIdentifier::ToString(dependent.name));
  if (dependent.type == duckdb::CatalogType::TRIGGER_ENTRY) {
    absl::StrAppend(
      &line, " on table ",
      duckdb::SQLQuotedIdentifier::ToString(
        dependent.Cast<duckdb::TriggerCatalogEntry>().base_table->Table()));
  }
  absl::StrAppend(
    &line, " depends on ",
    absl::AsciiStrToLower(duckdb::CatalogTypeToString(subject.type)), " ",
    duckdb::SQLQuotedIdentifier::ToString(subject.name), ".");
  return line;
}

std::string OthersDependLine(size_t count,
                             const duckdb::CatalogEntry& subject) {
  return OthersDependOn(
    count, absl::StrCat(
             absl::AsciiStrToLower(duckdb::CatalogTypeToString(subject.type)),
             " ", duckdb::SQLQuotedIdentifier::ToString(subject.name), "."));
}

[[noreturn]] void ThrowDependents(const duckdb::CatalogEntry& subject,
                                  std::span<const std::string> lines) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
    ERR_MSG("Cannot alter entry ",
            duckdb::SQLQuotedIdentifier::ToString(subject.name),
            " because there are entries that depend on it.\n",
            absl::StrJoin(lines, "\n"),
            "\nDrop the dependent entries first and recreate them after the "
            "change."));
}

bool Unfollowable(const Edge& edge, bool rewrites) {
  if (edge.dependent->type == duckdb::CatalogType::TRIGGER_ENTRY) {
    return !rewrites && edge.flags.IsAlterBlocking();
  }
  if (edge.part == Part::Owned) {
    return false;
  }
  if (!rewrites) {
    return true;
  }
  switch (edge.dependent->type) {
    case duckdb::CatalogType::VIEW_ENTRY:
    case duckdb::CatalogType::MACRO_ENTRY:
    case duckdb::CatalogType::TABLE_MACRO_ENTRY:
    case duckdb::CatalogType::INDEX_ENTRY:
      return false;
    case duckdb::CatalogType::TABLE_ENTRY:
      if (edge.part == Part::Default) {
        return false;
      }
      return edge.part != Part::Constraint ||
             !absl::c_any_of(
               edge.dependent->Cast<duckdb::TableCatalogEntry>()
                 .GetConstraints(),
               [&](const std::unique_ptr<duckdb::Constraint>& constraint) {
                 return constraint->type ==
                          duckdb::ConstraintType::FOREIGN_KEY &&
                        constraint->constraint_name ==
                          edge.name.GetIdentifierName();
               });
    default:
      return true;
  }
}

void RefuseUnfollowable(duckdb::CatalogTransaction transaction,
                        const duckdb::CatalogEntry& subject,
                        std::span<const Edge> edges,
                        std::span<const duckdb::idx_t> moving, bool rewrites) {
  std::vector<std::string> lines;
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  size_t hidden = 0;
  for (const auto& edge : edges) {
    if (Unfollowable(edge, rewrites) &&
        !absl::c_linear_search(moving, edge.dependent->oid) &&
        seen.insert(edge.dependent->oid).second) {
      if (Shown(transaction, *edge.dependent)) {
        lines.push_back(DependsLine(*edge.dependent, subject));
      } else {
        ++hidden;
      }
    }
  }
  if (hidden) {
    lines.push_back(OthersDependLine(hidden, subject));
  }
  if (!lines.empty()) {
    ThrowDependents(subject, lines);
  }
}

void Follow(duckdb::CatalogTransaction transaction,
            duckdb::CatalogEntry& subject, const duckdb::Identifier& new_schema,
            const duckdb::Identifier& new_name,
            std::vector<PendingDefault>& defaults) {
  const auto kind = KindOf(subject.type);
  if (!kind) {
    return;
  }
  for (const auto& edge : DirectDependents(transaction, subject)) {
    Rewrite(transaction, edge, *kind, new_schema, new_name, false, defaults);
  }
}

std::unique_ptr<duckdb::AlterInfo> DropPart(
  duckdb::CatalogTransaction transaction, const Edge& edge) {
  auto& schema = edge.dependent->ParentSchema(transaction);
  const duckdb::AlterEntryData data{
    schema.GetQualifiedName(edge.dependent->name),
    duckdb::OnEntryNotFound::THROW_EXCEPTION};
  switch (edge.part) {
    case Part::Default:
      return std::make_unique<duckdb::SetDefaultInfo>(
        data, std::vector<duckdb::Identifier>{edge.name}, nullptr);
    case Part::Constraint:
      if (edge.dependent->type == duckdb::CatalogType::TYPE_ENTRY) {
        auto info = std::make_unique<duckdb::AlterDomainInfo>(
          duckdb::AlterDomainType::DROP_CONSTRAINT, data);
        info->constraint_name = edge.name.GetIdentifierName();
        return info;
      }
      return std::make_unique<duckdb::DropConstraintInfo>(
        data, edge.name.GetIdentifierName(), false, true);
    default:
      return std::make_unique<duckdb::RemoveColumnInfo>(
        data, edge.name.GetIdentifierName(), false, true);
  }
}

void DropClosure(duckdb::CatalogTransaction transaction,
                 duckdb::CatalogEntry& entry, const Closure& closure,
                 bool cascade, std::string_view subject) {
  if (closure.edges.empty() && closure.drops.empty()) {
    return;
  }
  auto& context = transaction.GetContext();
  irs::containers::FlatHashSet<duckdb::idx_t> hidden;
  for (const auto& edge : closure.edges) {
    if (!Shown(transaction, *edge.dependent)) {
      hidden.insert(edge.dependent->oid);
    }
  }
  if (!cascade && !closure.edges.empty()) {
    std::vector<std::string> lines;
    lines.reserve(closure.edges.size());
    for (const auto& edge : closure.edges) {
      if (!hidden.contains(edge.dependent->oid)) {
        lines.push_back(
          absl::StrCat(DescribeDependent(context, edge), " depends on ",
                       pg::DescribeObject(context, *edge.subject)));
      }
    }
    if (!hidden.empty()) {
      lines.push_back(OthersDependOn(hidden.size(), subject));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", subject, " because other objects depend on it"),
      ERR_DETAIL(absl::StrJoin(lines, "\n")),
      ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
  }
  std::vector<std::string> items;
  items.reserve(closure.edges.size());
  for (const auto& edge : closure.edges) {
    if (!hidden.contains(edge.dependent->oid)) {
      items.push_back(
        absl::StrCat("drop cascades to ", DescribeDependent(context, edge)));
    }
  }
  if (!hidden.empty()) {
    items.push_back(
      absl::StrCat("drop cascades to ", OtherObjects(hidden.size())));
  }
  if (!items.empty()) {
    auto& session = ConnectionContext::Get(context);
    if (items.size() == 1) {
      session.AddNotice(SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                                       ERR_MSG(items.front())));
    } else {
      session.AddNotice(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
        ERR_MSG("drop cascades to ", items.size(), " other objects"),
        ERR_DETAIL(absl::StrJoin(items, "\n"))));
    }
  }
  for (const auto& edge : closure.edges) {
    if (edge.part == Part::Whole) {
      continue;
    }
    auto info = DropPart(transaction, edge);
    edge.dependent->ParentSchema(transaction)
      .Cast<Schema>()
      .Alter(transaction, *info);
  }
  for (auto* dependent : closure.drops) {
    if (dependent->type == duckdb::CatalogType::SCHEMA_ENTRY) {
      entry.ParentCatalog().Cast<BaseCatalog>().DropSchemaEntry(
        transaction, dependent->Cast<Schema>());
      continue;
    }
    if (dependent->type == duckdb::CatalogType::TRIGGER_ENTRY) {
      auto& catalog = entry.ParentCatalog().Cast<BaseCatalog>();
      if (auto table = catalog.LookupOid(
            transaction, catalog.Oids().SetOwner(dependent->oid))) {
        table->Cast<duckdb::TableCatalogEntry>().DropTrigger(
          transaction, dependent->name, false);
      }
      continue;
    }
    dependent->ParentSchema(transaction)
      .Cast<Schema>()
      .Drop(transaction, *dependent);
  }
}

void CollectNestedDependents(duckdb::CatalogTransaction transaction,
                             duckdb::CatalogEntry& schema,
                             NamingDependents& dependents) {
  schema.Cast<Schema>().ScanMembers(
    transaction, [&](duckdb::CatalogEntry& member) {
      if (member.type == duckdb::CatalogType::SCHEMA_ENTRY) {
        CollectNestedDependents(transaction, member, dependents);
      } else if (!member.internal) {
        CollectNamingDependents(transaction, member, dependents);
      }
    });
}

}  // namespace

std::string OtherObjects(size_t count) {
  return count == 1 ? std::string{"1 other object"}
                    : absl::StrCat(count, " other objects");
}

std::string OthersDependOn(size_t count, std::string_view subject) {
  return absl::StrCat(OtherObjects(count),
                      count == 1 ? " depends on " : " depend on ", subject);
}

void ScanSubjects(duckdb::CatalogTransaction transaction,
                  duckdb::CatalogEntry& dependent, EdgeVisitor visit) {
  if (dependent.type == duckdb::CatalogType::SCHEMA_ENTRY ||
      dependent.ParentSchemaOid() == 0) {
    return;
  }
  auto& catalog = dependent.ParentCatalog().Cast<BaseCatalog>();
  duckdb::idx_t relation_oid = 0;
  if (dependent.type == duckdb::CatalogType::INDEX_ENTRY) {
    relation_oid = dependent.Cast<duckdb::IndexCatalogEntry>().table_oid;
    if (auto relation = catalog.LookupOid(transaction, relation_oid)) {
      visit(*relation, duckdb::DependencyDependentFlags());
    }
  }
  for (const auto& dependency :
       dependent.Cast<duckdb::StandardEntry>().dependencies.Set()) {
    if ((dependency.owned_by &&
         dependent.type != duckdb::CatalogType::TABLE_ENTRY) ||
        (relation_oid != 0 && dependency.oid == relation_oid)) {
      continue;
    }
    auto subject = catalog.LookupOid(transaction, dependency.oid);
    if (subject && !subject->internal &&
        subject->type != duckdb::CatalogType::SCHEMA_ENTRY) {
      visit(*subject, dependency.flags);
    }
  }
}

void ScanDependents(duckdb::CatalogTransaction transaction,
                    duckdb::CatalogEntry& subject, EdgeVisitor visit) {
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  for (const auto& edge : DirectDependents(transaction, subject)) {
    if (!seen.insert(edge.dependent->oid).second) {
      continue;
    }
    auto flags = duckdb::DependencyDependentFlags().SetBlocking();
    if (edge.part == Part::Owned) {
      flags = duckdb::DependencyDependentFlags().SetOwnedBy();
    }
    visit(*edge.dependent, flags);
  }
}

void DropDependents(duckdb::CatalogTransaction transaction,
                    duckdb::CatalogEntry& entry, bool cascade,
                    std::span<const duckdb::idx_t> together) {
  Closure closure{transaction, entry};
  std::erase_if(closure.edges, [&](const Edge& edge) {
    return absl::c_linear_search(together, edge.dependent->oid);
  });
  DropClosure(transaction, entry, closure, cascade,
              pg::DescribeObject(transaction.GetContext(), entry));
}

std::vector<duckdb::Identifier> DropOwnedSequences(
  duckdb::CatalogTransaction transaction, duckdb::TableCatalogEntry& table,
  std::span<const duckdb::LogicalIndex> columns, bool cascade) {
  const auto& list = table.GetColumns();
  const duckdb::IdentifierEquality same_name{list.IsCaseSensitive()};
  const auto dropped = [&](const duckdb::Identifier& name) {
    return absl::c_any_of(columns, [&](duckdb::LogicalIndex column) {
      return same_name(list.GetColumn(column).Name(), name);
    });
  };
  std::vector<duckdb::Identifier> cleared;
  for (auto& owned : OwnedEntries(transaction, table)) {
    auto& sequence = owned.get();
    if (sequence.type != duckdb::CatalogType::SEQUENCE_ENTRY) {
      continue;
    }
    const auto owner =
      sequence.Cast<duckdb::SequenceCatalogEntry>().owner_column;
    const auto column =
      absl::c_find_if(columns, [&](duckdb::LogicalIndex candidate) {
        const auto oid = list.GetColumn(candidate).CatalogOid();
        return owner.IsValid() && oid && owner.GetIndex() == oid;
      });
    if (column == columns.end()) {
      continue;
    }
    Closure closure{transaction, sequence};
    std::erase_if(closure.edges, [&](const Edge& edge) {
      if (edge.dependent->oid != table.oid || edge.part != Part::Default) {
        return false;
      }
      if (dropped(edge.name)) {
        return true;
      }
      if (cascade) {
        cleared.push_back(edge.name);
        return true;
      }
      return false;
    });
    DropClosure(transaction, sequence, closure, cascade,
                pg::DescribeObject(transaction.GetContext(), table,
                                   static_cast<int32_t>(column->index + 1)));
    sequence.ParentSchema(transaction)
      .Cast<Schema>()
      .Drop(transaction, sequence);
  }
  return cleared;
}

duckdb::catalog_entry_vector_t OwnedEntries(
  duckdb::CatalogTransaction transaction, const duckdb::CatalogEntry& owner) {
  duckdb::catalog_entry_vector_t owned;
  if (owner.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    return owned;
  }
  auto& catalog =
    owner.Cast<duckdb::StandardEntry>().catalog.Cast<BaseCatalog>();
  ForEachDependent(transaction, catalog, owner.oid,
                   [&](duckdb::CatalogEntry& member) {
                     if (member.type != duckdb::CatalogType::TABLE_ENTRY &&
                         OwnedBy(member, owner.oid)) {
                       owned.emplace_back(member);
                     }
                   });
  return owned;
}

duckdb::optional_ptr<duckdb::CatalogEntry> OwnerOf(
  duckdb::CatalogTransaction transaction, const duckdb::CatalogEntry& owned) {
  if (owned.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    return nullptr;
  }
  auto& catalog =
    owned.Cast<duckdb::StandardEntry>().catalog.Cast<BaseCatalog>();
  for (const auto& dependency :
       owned.Cast<duckdb::StandardEntry>().dependencies.Set()) {
    if (dependency.owned_by) {
      return catalog.LookupOid(transaction, dependency.oid);
    }
  }
  return nullptr;
}

void RefuseDependents(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& entry,
  absl::FunctionRef<bool(const duckdb::CatalogEntry&)> refuses) {
  std::vector<std::string> lines;
  size_t hidden = 0;
  ScanDependents(transaction, entry,
                 [&](duckdb::CatalogEntry& dependent,
                     const duckdb::DependencyDependentFlags&) {
                   if (!refuses(dependent)) {
                     return;
                   }
                   if (Shown(transaction, dependent)) {
                     lines.push_back(DependsLine(dependent, entry));
                   } else {
                     ++hidden;
                   }
                 });
  if (hidden) {
    lines.push_back(OthersDependLine(hidden, entry));
  }
  if (!lines.empty()) {
    ThrowDependents(entry, lines);
  }
}

void RefuseDroppingTogether(duckdb::CatalogTransaction transaction,
                            const duckdb::catalog_entry_vector_t& entries) {
  auto& context = transaction.GetContext();
  const auto listed = [&](const duckdb::CatalogEntry& entry) {
    return absl::c_any_of(entries, [&](const auto& candidate) {
      return candidate.get().oid == entry.oid;
    });
  };
  std::vector<std::string> lines;
  irs::containers::FlatHashSet<duckdb::idx_t> hidden;
  for (auto& entry : entries) {
    const Closure closure{transaction, entry};
    for (const auto& edge : closure.edges) {
      if (listed(*edge.dependent)) {
        continue;
      }
      if (!Shown(transaction, *edge.dependent)) {
        hidden.insert(edge.dependent->oid);
        continue;
      }
      auto line = absl::StrCat(DescribeDependent(context, edge), " depends on ",
                               pg::DescribeObject(context, *edge.subject));
      if (!absl::c_linear_search(lines, line)) {
        lines.push_back(std::move(line));
      }
    }
  }
  if (!hidden.empty()) {
    lines.push_back(OthersDependOn(hidden.size(), "them"));
  }
  if (lines.empty()) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
    ERR_MSG(
      "cannot drop desired object(s) because other objects depend on them"),
    ERR_DETAIL(absl::StrJoin(lines, "\n")),
    ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
}

void FollowRename(duckdb::CatalogTransaction transaction,
                  duckdb::CatalogEntry& entry,
                  const duckdb::Identifier& new_name,
                  std::vector<PendingDefault>& defaults) {
  const bool rewrites = KindOf(entry.type).has_value();
  const auto edges = DirectDependents(transaction, entry);
  RefuseUnfollowable(transaction, entry, edges, {}, rewrites);
  if (rewrites) {
    Follow(transaction, entry, entry.ParentSchema(transaction).name, new_name,
           defaults);
  }
}

void FollowSchemaMove(duckdb::CatalogTransaction transaction,
                      duckdb::CatalogEntry& entry,
                      const duckdb::Identifier& new_schema,
                      std::span<const duckdb::idx_t> moving,
                      std::vector<PendingDefault>& defaults) {
  const auto kind = KindOf(entry.type);
  const auto edges = DirectDependents(transaction, entry);
  RefuseUnfollowable(transaction, entry, edges, moving, kind.has_value());
  if (!kind) {
    return;
  }
  for (const auto& edge : edges) {
    if (!absl::c_linear_search(moving, edge.dependent->oid)) {
      Rewrite(transaction, edge, *kind, new_schema, entry.name, true, defaults);
    }
  }
}

void SetDefaults(duckdb::CatalogTransaction transaction,
                 duckdb::Catalog& catalog,
                 std::vector<PendingDefault>& defaults) {
  for (auto& pending : defaults) {
    auto table =
      catalog.Cast<BaseCatalog>().LookupOid(transaction, pending.table);
    SDB_ASSERT(table);
    auto& schema = table->ParentSchema(transaction);
    duckdb::SetDefaultInfo info{
      duckdb::AlterEntryData{schema.GetQualifiedName(table->name),
                             duckdb::OnEntryNotFound::THROW_EXCEPTION},
      std::vector<duckdb::Identifier>{pending.column},
      std::move(pending.value)};
    schema.Alter(transaction, info);
  }
}

void FollowReferences(duckdb::CatalogTransaction transaction,
                      duckdb::CatalogEntry& table,
                      const duckdb::Identifier& old_schema,
                      const duckdb::Identifier& old_name) {
  if (table.type != duckdb::CatalogType::TABLE_ENTRY) {
    return;
  }
  const duckdb::IdentifierEquality equals{
    table.ParentCatalog().IsCaseSensitive()};
  const auto& schema = table.ParentSchema(transaction).name;
  const auto follow = [&](duckdb::CatalogEntry& referencing) {
    const auto type = &referencing == &table
                        ? duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE
                        : duckdb::ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE;
    auto info = referencing.GetInfo();
    bool changed = false;
    for (auto& constraint : info->Cast<duckdb::CreateTableInfo>().constraints) {
      if (constraint->type != duckdb::ConstraintType::FOREIGN_KEY) {
        continue;
      }
      auto& fk = constraint->Cast<duckdb::ForeignKeyConstraint>();
      if (fk.info.type != type || !equals(fk.info.table, old_name) ||
          (!fk.info.schema.empty() && !equals(fk.info.schema, old_schema))) {
        continue;
      }
      const auto& new_schema =
        fk.info.schema.empty() &&
            type == duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE
          ? fk.info.schema
          : schema;
      if (fk.info.table.GetIdentifierName() == table.name.GetIdentifierName() &&
          fk.info.schema.GetIdentifierName() ==
            new_schema.GetIdentifierName()) {
        continue;
      }
      fk.info.schema = new_schema;
      fk.info.table = table.name;
      changed = true;
    }
    if (changed) {
      auto& parent = referencing.ParentSchema(transaction);
      info->SetQualifiedName(parent.GetQualifiedName(referencing.name));
      duckdb::ReplaceDefinitionInfo replace{std::move(info)};
      parent.Alter(transaction, replace);
    }
  };
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  for (const auto& edge : DirectDependents(transaction, table)) {
    if (edge.part == Part::Constraint &&
        edge.dependent->type == duckdb::CatalogType::TABLE_ENTRY &&
        seen.insert(edge.dependent->oid).second) {
      follow(*edge.dependent);
    }
  }
  follow(table);
}

void FollowReferencedColumnRename(duckdb::CatalogTransaction transaction,
                                  duckdb::TableCatalogEntry& table,
                                  const duckdb::Identifier& old_column,
                                  const duckdb::Identifier& new_column) {
  const duckdb::IdentifierEquality equals{
    table.ParentCatalog().IsCaseSensitive()};
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  for (const auto& edge : DirectDependents(transaction, table)) {
    auto& referencing = *edge.dependent;
    if (edge.part != Part::Constraint ||
        referencing.type != duckdb::CatalogType::TABLE_ENTRY ||
        referencing.oid == table.oid || !seen.insert(referencing.oid).second) {
      continue;
    }
    auto info = referencing.GetInfo();
    bool changed = false;
    for (auto& constraint : info->Cast<duckdb::CreateTableInfo>().constraints) {
      if (constraint->type != duckdb::ConstraintType::FOREIGN_KEY) {
        continue;
      }
      auto& fk = constraint->Cast<duckdb::ForeignKeyConstraint>();
      if (fk.info.type != duckdb::ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
          ReferencedTableOid(referencing.Cast<duckdb::TableCatalogEntry>(),
                             fk) != table.oid) {
        continue;
      }
      for (auto& column : fk.pk_columns) {
        if (equals(column, old_column)) {
          column = new_column;
          changed = true;
        }
      }
    }
    if (changed) {
      auto& parent = referencing.ParentSchema(transaction);
      info->SetQualifiedName(parent.GetQualifiedName(referencing.name));
      duckdb::ReplaceDefinitionInfo replace{std::move(info)};
      parent.Alter(transaction, replace);
    }
  }
}

duckdb::idx_t ReferencedTableOid(const duckdb::TableCatalogEntry& table,
                                 const duckdb::ForeignKeyConstraint& fk) {
  if (fk.info.type == duckdb::ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
    return table.oid;
  }
  const duckdb::SubDependency part{duckdb::AlterTableType::DROP_CONSTRAINT,
                                   duckdb::Identifier{fk.constraint_name}};
  for (const auto& dependency : table.dependencies.Set()) {
    if (dependency.entry.type == duckdb::CatalogType::TABLE_ENTRY &&
        dependency.subdependencies.count(part)) {
      return dependency.oid;
    }
  }
  return 0;
}

bool ReferencedByForeignKey(duckdb::CatalogTransaction transaction,
                            const duckdb::TableCatalogEntry& table) {
  bool referenced = false;
  table.catalog.Cast<BaseCatalog>().Oids().ForEachDependent(
    transaction, table.oid, [&](duckdb::CatalogEntry& member) {
      if (referenced || member.type != duckdb::CatalogType::TABLE_ENTRY ||
          member.oid == table.oid) {
        return;
      }
      const auto& referencing = member.Cast<duckdb::TableCatalogEntry>();
      referenced = absl::c_any_of(
        referencing.GetConstraints(), [&](const auto& constraint) {
          return constraint->type == duckdb::ConstraintType::FOREIGN_KEY &&
                 ReferencedTableOid(
                   referencing,
                   constraint->template Cast<duckdb::ForeignKeyConstraint>()) ==
                   table.oid;
        });
    });
  return referenced;
}

void FollowColumnRename(duckdb::CatalogTransaction transaction,
                        duckdb::CatalogEntry& table,
                        const duckdb::Identifier& old_column,
                        const duckdb::Identifier& new_column) {
  const duckdb::IdentifierEquality equals{
    table.ParentCatalog().IsCaseSensitive()};
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  for (const auto& edge : ColumnReaders(transaction, table)) {
    auto& dependent = *edge.dependent;
    if (!seen.insert(dependent.oid).second) {
      continue;
    }
    auto& schema = dependent.ParentSchema(transaction).Cast<Schema>();
    if (dependent.type == duckdb::CatalogType::INDEX_ENTRY) {
      auto info = dependent.GetInfo();
      auto& index = info->Cast<duckdb::CreateIndexInfo>();
      bool renamed = false;
      const auto rename = [&](duckdb::ParsedExpression& expression) {
        duckdb::ParsedExpressionIterator::VisitExpressionMutable<
          duckdb::ColumnRefExpression>(
          expression, [&](duckdb::ColumnRefExpression& reference) {
            auto& column =
              reference.ColumnNamesMutable()[ColumnPart(table, reference)];
            if (equals(column, old_column)) {
              column = new_column;
              renamed = true;
            }
          });
      };
      for (auto& expression : index.parsed_expressions) {
        rename(*expression);
      }
      if (index.where_clause) {
        rename(*index.where_clause);
      }
      if (renamed) {
        duckdb::ReplaceDefinitionInfo replace{std::move(info)};
        replace.allow_internal = true;
        schema.Alter(transaction, replace);
      }
      continue;
    }
    if (dependent.type == duckdb::CatalogType::TRIGGER_ENTRY) {
      if (edge.part == Part::Owned) {
        continue;
      }
      const auto info = RenameInDefinition(
        transaction, dependent, table, old_column, new_column,
        [](duckdb::CreateInfo& definition, ColumnRewriter& rewriter) {
          rewriter.VisitTrigger(definition.Cast<duckdb::CreateTriggerInfo>(),
                                false);
        });
      if (info) {
        ReplaceTrigger(transaction, dependent,
                       info->Cast<duckdb::CreateTriggerInfo>());
      }
      continue;
    }
    if (!HasBody(dependent)) {
      continue;
    }
    const auto info = RenameInDefinition(
      transaction, dependent, table, old_column, new_column,
      [&](duckdb::CreateInfo& definition, ColumnRewriter& rewriter) {
        VisitBody(definition, rewriter);
        if (dependent.type == duckdb::CatalogType::VIEW_ENTRY) {
          rewriter.changed |= KeepOutputNames(
            definition.Cast<duckdb::CreateViewInfo>(), old_column, equals);
        }
      });
    if (info) {
      schema.Alter(transaction, *info->GetAlterInfo());
    }
  }
}

std::unique_ptr<duckdb::CreateInfo> FollowTriggerColumnRename(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& trigger,
  duckdb::CatalogEntry& table, const duckdb::Identifier& old_column,
  const duckdb::Identifier& new_column) {
  return RenameInDefinition(
    transaction, trigger, table, old_column, new_column,
    [](duckdb::CreateInfo& definition, ColumnRewriter& rewriter) {
      rewriter.VisitTrigger(definition.Cast<duckdb::CreateTriggerInfo>(), true);
    });
}

void DropColumnReaders(duckdb::CatalogTransaction transaction,
                       duckdb::TableCatalogEntry& table,
                       std::span<const duckdb::LogicalIndex> columns,
                       bool cascade) {
  std::vector<duckdb::CatalogEntry*> readers;
  std::vector<std::string> lines;
  irs::containers::FlatHashSet<duckdb::idx_t> hidden;
  auto& context = transaction.GetContext();
  for (const auto column : columns) {
    const auto& name = table.GetColumns().GetColumn(column).Name();
    irs::containers::FlatHashSet<duckdb::idx_t> seen;
    for (const auto& edge : ColumnReaders(transaction, table)) {
      auto& dependent = *edge.dependent;
      if (!seen.insert(dependent.oid).second) {
        continue;
      }
      ColumnRewriter reads{transaction, dependent, table, name, name, false};
      if (HasBody(dependent)) {
        auto info = dependent.GetInfo();
        VisitBody(*info, reads);
      } else if (dependent.type == duckdb::CatalogType::TRIGGER_ENTRY) {
        auto info = dependent.GetInfo();
        reads.VisitTrigger(info->Cast<duckdb::CreateTriggerInfo>(),
                           edge.part == Part::Owned);
      } else {
        continue;
      }
      if (!reads.changed && !reads.expands_all && !reads.uncertain) {
        continue;
      }
      if (!absl::c_linear_search(readers, &dependent)) {
        readers.push_back(&dependent);
      }
      if (!Shown(transaction, dependent)) {
        hidden.insert(dependent.oid);
        continue;
      }
      lines.push_back(absl::StrCat(
        pg::DescribeObject(context, dependent), " depends on ",
        pg::DescribeObject(context, table,
                           static_cast<int32_t>(column.index + 1))));
    }
  }
  if (readers.empty()) {
    return;
  }
  const auto subject = pg::DescribeObject(
    context, table, static_cast<int32_t>(columns[0].index + 1));
  if (!cascade) {
    if (!hidden.empty()) {
      lines.push_back(OthersDependOn(hidden.size(), subject));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", subject, " because other objects depend on it"),
      ERR_DETAIL(absl::StrJoin(lines, "\n")),
      ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
  }
  for (auto* reader : readers) {
    if (!hidden.contains(reader->oid)) {
      ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
        ERR_MSG("drop cascades to ", pg::DescribeObject(context, *reader))));
    }
    if (reader->type == duckdb::CatalogType::TRIGGER_ENTRY) {
      TriggerTable(transaction, *reader)
        .DropTrigger(transaction, reader->name, false);
      continue;
    }
    DropDependents(transaction, *reader, true);
    reader->ParentSchema(transaction).Cast<Schema>().Drop(transaction, *reader);
  }
  if (!hidden.empty()) {
    ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
      ERR_MSG("drop cascades to ", OtherObjects(hidden.size()))));
  }
}

void FollowColumnOids(duckdb::CatalogTransaction transaction,
                      const duckdb::TableCatalogEntry& previous,
                      const duckdb::TableCatalogEntry& current) {
  for (auto& owned : OwnedEntries(transaction, current)) {
    if (owned.get().type != duckdb::CatalogType::SEQUENCE_ENTRY) {
      continue;
    }
    const auto& sequence = owned.get().Cast<duckdb::SequenceCatalogEntry>();
    const auto owner = sequence.owner_column;
    if (!owner.IsValid() ||
        absl::c_any_of(current.GetColumns().Logical(), [&](const auto& column) {
          return column.CatalogOid() == owner.GetIndex();
        })) {
      continue;
    }
    for (const auto& column : previous.GetColumns().Logical()) {
      if (column.CatalogOid() != owner.GetIndex() ||
          !current.ColumnExists(column.Name())) {
        continue;
      }
      auto& schema = sequence.ParentSchema(transaction);
      duckdb::ChangeOwnershipInfo ownership{
        duckdb::CatalogType::SEQUENCE_ENTRY,
        duckdb::AlterEntryData{schema.GetQualifiedName(sequence.name),
                               duckdb::OnEntryNotFound::THROW_EXCEPTION},
        duckdb::Identifier{}, duckdb::Identifier{}};
      ownership.owner_path = {current.name, column.Name()};
      schema.Cast<Schema>().Alter(transaction, ownership);
    }
  }
}

size_t ColumnPart(const duckdb::CatalogEntry& relation,
                  const duckdb::ColumnRefExpression& reference) {
  const auto& names = reference.ColumnNames();
  const duckdb::IdentifierEquality same;
  const auto has_column = [&](const duckdb::Identifier& name) {
    if (relation.type == duckdb::CatalogType::TABLE_ENTRY) {
      return relation.Cast<duckdb::TableCatalogEntry>().ColumnExists(name);
    }
    if (relation.type == duckdb::CatalogType::VIEW_ENTRY) {
      const auto columns =
        relation.Cast<duckdb::ViewCatalogEntry>().GetColumnInfo();
      return !columns || absl::c_any_of(columns->names,
                                        [&](const duckdb::Identifier& column) {
                                          return same(column, name);
                                        });
    }
    return false;
  };
  if (names.size() > 2 && same(names[0], relation.ParentSchemaName()) &&
      same(names[1], relation.name) && has_column(names[2])) {
    return 2;
  }
  if (names.size() > 1 && same(names[0], relation.name) &&
      has_column(names[1])) {
    return 1;
  }
  return 0;
}

bool IsNested(duckdb::CatalogTransaction transaction,
              const duckdb::CatalogEntry& schema) {
  return !schema.Cast<duckdb::SchemaCatalogEntry>()
            .GetParentSchemaPath(transaction)
            .empty();
}

void CollectNamingDependents(duckdb::CatalogTransaction transaction,
                             duckdb::CatalogEntry& subject,
                             NamingDependents& dependents) {
  for (const auto& edge : DirectDependents(transaction, subject)) {
    if ((edge.part != Part::Owned ||
         edge.dependent->type == duckdb::CatalogType::TRIGGER_ENTRY) &&
        dependents.seen.insert(edge.dependent->oid).second) {
      dependents.lines.push_back(DependsLine(*edge.dependent, subject));
    }
  }
}

void RefuseDependents(const duckdb::CatalogEntry& subject,
                      const NamingDependents& dependents) {
  if (!dependents.lines.empty()) {
    ThrowDependents(subject, dependents.lines);
  }
}

void FollowSchemaRename(duckdb::CatalogTransaction transaction,
                        duckdb::CatalogEntry& schema,
                        const duckdb::Identifier& new_name,
                        std::vector<PendingDefault>& defaults) {
  const bool nested = IsNested(transaction, schema);
  NamingDependents dependents;
  std::vector<duckdb::CatalogEntry*> members;
  schema.Cast<Schema>().ScanMembers(
    transaction, [&](duckdb::CatalogEntry& member) {
      if (member.type == duckdb::CatalogType::SCHEMA_ENTRY) {
        CollectNestedDependents(transaction, member, dependents);
      } else if (!member.internal) {
        if (nested) {
          CollectNamingDependents(transaction, member, dependents);
        }
        members.push_back(&member);
      }
    });
  RefuseDependents(schema, dependents);
  for (auto* member : members) {
    Follow(transaction, *member, new_name, member->name, defaults);
  }
}

}  // namespace sdb::catalog
