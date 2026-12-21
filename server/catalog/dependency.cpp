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
#include <iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp>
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
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/parsed_data/alter_domain_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_macro_info.hpp>
#include <iresearch/parser/parsed_data/create_property_graph_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/query_node.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/recursive_cte_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/expressionlistref.hpp>
#include <iresearch/parser/tableref/graph_table_ref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/parser/tableref/subqueryref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/graph_table_resolution.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <span>
#include <string>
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
    std::erase_if(graphs, [&](const Edge& edge) {
      return _seen.contains(edge.dependent->oid);
    });
  }

  std::vector<Edge> edges;
  std::vector<duckdb::CatalogEntry*> drops;
  std::vector<Edge> graphs;

 private:
  void Visit(duckdb::CatalogEntry& subject) {
    for (auto& edge : DirectDependents(_transaction, subject)) {
      if (edge.part == Part::Owned &&
          edge.dependent->type == duckdb::CatalogType::TRIGGER_ENTRY) {
        continue;
      }
      if (edge.part == Part::Whole &&
          edge.dependent->type == duckdb::CatalogType::PROPERTY_GRAPH_ENTRY &&
          subject.type != duckdb::CatalogType::SCHEMA_ENTRY) {
        graphs.push_back(edge);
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
  PropertyGraph,
  Sequence,
  Function,
  Type,
};

std::optional<Kind> KindOf(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::TABLE_ENTRY:
    case duckdb::CatalogType::VIEW_ENTRY:
      return Kind::Relation;
    case duckdb::CatalogType::PROPERTY_GRAPH_ENTRY:
      return Kind::PropertyGraph;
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

bool NamesEntry(duckdb::CatalogTransaction transaction,
                duckdb::CatalogEntry& dependent,
                const duckdb::QualifiedName& name,
                const duckdb::CatalogEntry& entry) {
  const auto& catalog = entry.ParentCatalog();
  if (&catalog != &dependent.ParentCatalog()) {
    return name == duckdb::QualifiedName::FromCatalogSchema(
                     catalog.GetName(), entry.ParentSchemaPath(transaction),
                     entry.name);
  }
  const auto found = Resolve(transaction, dependent, entry.type, name);
  return found && found->oid == entry.oid;
}

bool IsSequenceFunction(const duckdb::Identifier& name) {
  return name == "nextval" || name == "currval" || name == "setval";
}

duckdb::QualifiedName SequenceArgument(
  const duckdb::FunctionExpression& function) {
  const auto& arguments = function.GetArguments();
  if (!IsSequenceFunction(function.GetQualifiedName().Name()) ||
      arguments.empty()) {
    return {};
  }
  const auto* argument = &arguments[0].GetExpression();
  while (argument->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    argument = &argument->Cast<duckdb::CastExpression>().Child();
  }
  if (argument->GetExpressionClass() != duckdb::ExpressionClass::CONSTANT) {
    return {};
  }
  const auto& literal =
    argument->Cast<duckdb::ConstantExpression>().GetLiteral();
  if (literal.kind != duckdb::LiteralKind::STRING) {
    return {};
  }
  return duckdb::QualifiedName::Parse(literal.text,
                                      duckdb::IdentifierCaseMode::LOWERCASE);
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
    CollectCtes(node);
    if (node.type == duckdb::QueryNodeType::INSERT_QUERY_NODE) {
      VisitTarget(node.Cast<duckdb::InsertQueryNode>().qualified_name);
    }
    duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
      node,
      [&](std::unique_ptr<duckdb::ParsedExpression>& child) { Visit(*child); },
      [&](duckdb::TableRef& ref) { VisitRef(ref); });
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
        } else if (_kind == Kind::Sequence) {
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
      default:
        break;
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) { Visit(child); });
  }

 private:
  void CollectCtes(duckdb::QueryNode& node) {
    irs::containers::ReserveMore(_ctes, node.cte_map.map.size());
    for (const auto& [name, cte] : node.cte_map.map) {
      _ctes.push_back(name);
    }
  }

  void VisitRef(duckdb::TableRef& ref) {
    if (_kind == Kind::PropertyGraph &&
        ref.type == duckdb::TableReferenceType::GRAPH_TABLE) {
      Rename(ref.Cast<duckdb::GraphTableRef>().graph_name);
      return;
    }
    if (_kind != Kind::Relation ||
        ref.type != duckdb::TableReferenceType::BASE_TABLE) {
      return;
    }
    auto& name = ref.Cast<duckdb::BaseTableRef>().GetQualifiedNameMutable();
    if (name.Schema().empty() &&
        absl::c_any_of(_ctes, [&](const duckdb::Identifier& cte) {
          return _equals(cte, name.Name());
        })) {
      return;
    }
    if (Rename(name) && ref.alias.empty() &&
        !_equals(_new_name, _subject.name)) {
      ref.alias = _subject.name;
    }
  }

  void RenameLiteral(duckdb::FunctionExpression& function) {
    auto name = SequenceArgument(function);
    if (!Rename(name)) {
      return;
    }
    auto* argument = &function.GetArgumentsMutable()[0].GetExpressionMutable();
    while ((*argument)->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
      argument = &(*argument)->Cast<duckdb::CastExpression>().ChildMutable();
    }
    *argument = duckdb::ConstantExpression::String(name.ToString());
  }

  bool Rename(duckdb::QualifiedName& name) {
    if (!_equals(name.Name(), _subject.name)) {
      return false;
    }
    const auto found = Resolve(_transaction, _dependent, _subject.type, name);
    if (!found || found->oid != _subject.oid) {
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
  std::vector<duckdb::Identifier> _ctes;
};

class ColumnRewriter {
 public:
  ColumnRewriter(duckdb::CatalogTransaction transaction,
                 duckdb::CatalogEntry& dependent, duckdb::CatalogEntry& table,
                 const duckdb::Identifier& old_column,
                 const duckdb::Identifier& new_column)
    : _transaction{transaction},
      _dependent{dependent},
      _table{table},
      _equals{table.ParentCatalog().IsCaseSensitive()},
      _old_column{old_column},
      _new_column{new_column} {}

  bool changed = false;
  bool expands_all = false;
  bool uncertain = false;

  void VisitGraph(duckdb::CreatePropertyGraphInfo& graph) {
    std::vector<bool> owned;
    owned.reserve(graph.elements.size());
    for (const auto& element : graph.elements) {
      owned.push_back(
        NamesEntry(_transaction, _dependent, element.table, _table));
    }
    for (size_t i = 0; i < graph.elements.size(); ++i) {
      auto& element = graph.elements[i];
      for (auto* endpoint : {&element.source, &element.destination}) {
        const auto vertex =
          absl::c_find_if(graph.elements, [&](const auto& candidate) {
            return candidate.kind == duckdb::PropertyGraphElementKind::VERTEX &&
                   _equals(candidate.alias, endpoint->vertex);
          });
        if (vertex != graph.elements.end() &&
            owned[vertex - graph.elements.begin()]) {
          RenameColumns(endpoint->references);
        }
      }
      if (!owned[i]) {
        continue;
      }
      RenameColumns(element.key);
      RenameColumns(element.source.key);
      RenameColumns(element.destination.key);
      for (auto& label : element.labels) {
        for (auto& property : label.properties) {
          VisitElementExpression(element.table, *property.expression);
        }
      }
    }
  }

  void VisitElementExpression(const duckdb::QualifiedName& table,
                              duckdb::ParsedExpression& expression) {
    Scope scope;
    scope.qualifiers.push_back(table.Name());
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    Rewrite(expression);
  }

  void VisitTrigger(duckdb::CreateTriggerInfo& trigger, bool own) {
    Scope row;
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

  void Visit(duckdb::QueryNode& node) {
    for (auto& [name, cte] : node.cte_map.map) {
      if (cte->query_node) {
        Visit(*cte->query_node);
      }
    }
    switch (node.type) {
      case duckdb::QueryNodeType::SELECT_NODE:
        VisitSelect(node.Cast<duckdb::SelectNode>());
        break;
      case duckdb::QueryNodeType::INSERT_QUERY_NODE:
        VisitInsert(node.Cast<duckdb::InsertQueryNode>());
        break;
      case duckdb::QueryNodeType::UPDATE_QUERY_NODE:
        VisitUpdate(node.Cast<duckdb::UpdateQueryNode>());
        break;
      case duckdb::QueryNodeType::DELETE_QUERY_NODE:
        VisitDelete(node.Cast<duckdb::DeleteQueryNode>());
        break;
      case duckdb::QueryNodeType::SET_OPERATION_NODE:
        for (auto& child : node.Cast<duckdb::SetOperationNode>().children) {
          Visit(*child);
        }
        break;
      case duckdb::QueryNodeType::RECURSIVE_CTE_NODE: {
        auto& cte = node.Cast<duckdb::RecursiveCTENode>();
        Visit(*cte.left);
        Visit(*cte.right);
        break;
      }
      default:
        break;
    }
  }

 private:
  struct Scope {
    std::vector<duckdb::Identifier> qualifiers;
    std::vector<duckdb::Identifier> others;
    std::vector<duckdb::ParsedExpression*> conditions;
    bool known = true;
    bool other_has_column = false;
    bool merged = false;
  };

  void VisitSelect(duckdb::SelectNode& select) {
    Scope scope;
    if (select.from_table) {
      VisitFrom(*select.from_table, scope);
    }
    if (scope.merged) {
      uncertain = true;
    }
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    for (auto* condition : scope.conditions) {
      Rewrite(*condition);
    }
    for (auto& item : select.select_list) {
      if (item->GetExpressionClass() == duckdb::ExpressionClass::STAR) {
        const auto& relation =
          item->Cast<duckdb::StarExpression>().RelationName();
        expands_all =
          expands_all ||
          (relation.empty() ? !scope.qualifiers.empty()
                            : absl::c_any_of(scope.qualifiers,
                                             [&](const duckdb::Identifier& q) {
                                               return _equals(q, relation);
                                             }));
      }
      if (Rewrite(*item) && !item->HasAlias()) {
        item->SetAlias(_old_column);
      }
    }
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
    } else if (found->Cast<duckdb::TableCatalogEntry>().ColumnExists(
                 _old_column)) {
      scope.other_has_column = true;
    }
  }

  void VisitInsert(duckdb::InsertQueryNode& insert) {
    if (insert.select_statement) {
      Visit(*insert.select_statement->node);
    }
    Scope scope;
    AddBase(insert.qualified_name,
            insert.table_ref ? insert.table_ref->alias : duckdb::Identifier{},
            scope);
    auto* conflict = insert.on_conflict_info.get();
    if (!scope.qualifiers.empty()) {
      RenameColumns(insert.columns);
      if (conflict) {
        RenameColumns(conflict->indexed_columns);
        if (conflict->set_info) {
          RenameColumns(conflict->set_info->columns);
        }
      }
      scope.qualifiers.push_back(duckdb::Identifier{"excluded"});
    }
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    if (conflict && conflict->set_info) {
      for (auto& expression : conflict->set_info->expressions) {
        Rewrite(*expression);
      }
      if (conflict->set_info->condition) {
        Rewrite(*conflict->set_info->condition);
      }
    }
    for (auto& expression : insert.returning_list) {
      Rewrite(*expression);
    }
  }

  void VisitUpdate(duckdb::UpdateQueryNode& update) {
    Scope scope;
    if (update.table) {
      VisitFrom(*update.table, scope);
    }
    const bool target = !scope.qualifiers.empty();
    if (update.from_table) {
      VisitFrom(*update.from_table, scope);
    }
    if (scope.merged) {
      uncertain = true;
    }
    if (target && update.set_info) {
      RenameColumns(update.set_info->columns);
    }
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    for (auto* condition : scope.conditions) {
      Rewrite(*condition);
    }
    if (update.set_info) {
      for (auto& expression : update.set_info->expressions) {
        Rewrite(*expression);
      }
      if (update.set_info->condition) {
        Rewrite(*update.set_info->condition);
      }
    }
    for (auto& expression : update.returning_list) {
      Rewrite(*expression);
    }
  }

  void VisitDelete(duckdb::DeleteQueryNode& del) {
    Scope scope;
    if (del.table) {
      VisitFrom(*del.table, scope);
    }
    for (auto& clause : del.using_clauses) {
      VisitFrom(*clause, scope);
    }
    if (scope.merged) {
      uncertain = true;
    }
    _scopes.push_back(&scope);
    absl::Cleanup pop = [&] { _scopes.pop_back(); };
    for (auto* condition : scope.conditions) {
      Rewrite(*condition);
    }
    if (del.condition) {
      Rewrite(*del.condition);
    }
    for (auto& expression : del.returning_list) {
      Rewrite(*expression);
    }
  }

  void VisitFrom(duckdb::TableRef& ref, Scope& scope) {
    switch (ref.type) {
      case duckdb::TableReferenceType::BASE_TABLE:
        AddBase(ref.Cast<duckdb::BaseTableRef>().GetQualifiedName(), ref.alias,
                scope);
        break;
      case duckdb::TableReferenceType::EXPRESSION_LIST:
        for (auto& row : ref.Cast<duckdb::ExpressionListRef>().values) {
          for (auto& value : row) {
            Rewrite(*value);
          }
        }
        scope.others.push_back(ref.alias);
        scope.known = false;
        break;
      case duckdb::TableReferenceType::JOIN: {
        auto& join = ref.Cast<duckdb::JoinRef>();
        const auto ours = scope.qualifiers.size();
        VisitFrom(*join.left, scope);
        VisitFrom(*join.right, scope);
        if (join.condition) {
          scope.conditions.push_back(join.condition.get());
        }
        if (scope.qualifiers.size() != ours &&
            (join.ref_type == duckdb::JoinRefType::NATURAL ||
             absl::c_any_of(join.using_columns, [&](const auto& column) {
               return _equals(column, _old_column);
             }))) {
          scope.merged = true;
        }
        break;
      }
      case duckdb::TableReferenceType::SUBQUERY:
        Visit(*ref.Cast<duckdb::SubqueryRef>().subquery->node);
        scope.others.push_back(ref.alias);
        scope.known = false;
        break;
      case duckdb::TableReferenceType::EMPTY_FROM:
        break;
      default:
        scope.others.push_back(ref.alias);
        scope.known = false;
        break;
    }
  }

  bool Qualifies(const duckdb::Identifier& name) const {
    const auto named = [&](const duckdb::Identifier& q) {
      return _equals(q, name);
    };
    return absl::c_any_of(_scopes, [&](const Scope* scope) {
      return absl::c_any_of(scope->qualifiers, named) ||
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
        if (absl::c_any_of(scope.qualifiers, named)) {
          return true;
        }
        if (absl::c_any_of(scope.others, named)) {
          return false;
        }
        continue;
      }
      if (!scope.qualifiers.empty()) {
        return !scope.merged;
      }
      if (scope.other_has_column) {
        return false;
      }
      if (!scope.known) {
        uncertain =
          uncertain ||
          absl::c_any_of(std::span{_scopes}.first(i), [](const Scope* outer) {
            return !outer->qualifiers.empty();
          });
        return false;
      }
    }
    return false;
  }

  bool Rewrite(duckdb::ParsedExpression& expr) {
    if (expr.GetExpressionClass() == duckdb::ExpressionClass::SUBQUERY) {
      Visit(*expr.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) { Rewrite(child); });
    if (expr.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return false;
    }
    auto& reference = expr.Cast<duckdb::ColumnRefExpression>();
    auto& names = reference.ColumnNamesMutable();
    const auto at = ColumnAt(names);
    if (!_equals(names[at], _old_column) || !Ours(names, at)) {
      return false;
    }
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
  std::vector<const Scope*> _scopes;
  std::vector<duckdb::Identifier> _transitions;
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
  if (dependent.type == duckdb::CatalogType::VIEW_ENTRY) {
    auto info = dependent.GetInfo();
    rewriter.Visit(*info->Cast<duckdb::CreateViewInfo>().query->node);
    if (rewriter.changed) {
      schema.Alter(transaction, *info->GetAlterInfo());
    }
    return;
  }
  if (dependent.type == duckdb::CatalogType::MACRO_ENTRY ||
      dependent.type == duckdb::CatalogType::TABLE_MACRO_ENTRY) {
    auto info = dependent.GetInfo();
    for (auto& macro : info->Cast<duckdb::CreateMacroInfo>().macros) {
      if (macro->type == duckdb::MacroType::SCALAR_MACRO) {
        rewriter.Visit(*macro->Cast<duckdb::ScalarMacroFunction>().expression);
      } else {
        rewriter.Visit(*macro->Cast<duckdb::TableMacroFunction>().query_node);
      }
      for (auto& [parameter, value] : macro->default_parameters) {
        rewriter.Visit(*value);
      }
    }
    if (rewriter.changed) {
      schema.Alter(transaction, *info->GetAlterInfo());
    }
    return;
  }
  if (dependent.type == duckdb::CatalogType::PROPERTY_GRAPH_ENTRY) {
    auto info = dependent.GetInfo();
    for (auto& element :
         info->Cast<duckdb::CreatePropertyGraphInfo>().elements) {
      rewriter.VisitTarget(element.table);
      for (auto& label : element.labels) {
        for (auto& property : label.properties) {
          rewriter.Visit(*property.expression);
        }
      }
    }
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
    case duckdb::CatalogType::PROPERTY_GRAPH_ENTRY:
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

bool HasName(std::span<const duckdb::Identifier> names,
             const duckdb::Identifier& name,
             const duckdb::IdentifierEquality& equals) {
  return absl::c_any_of(names, [&](const duckdb::Identifier& known) {
    return equals(known, name);
  });
}

class GraphTableRefs {
 public:
  GraphTableRefs(duckdb::CatalogTransaction transaction,
                 duckdb::CatalogEntry& dependent,
                 const duckdb::CatalogEntry& graph)
    : _transaction{transaction}, _dependent{dependent}, _graph{graph} {}

  std::vector<duckdb::GraphTableRef*> refs;

  void Visit(duckdb::QueryNode& node) {
    duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
      node,
      [&](std::unique_ptr<duckdb::ParsedExpression>& child) { Visit(*child); },
      [&](duckdb::TableRef& ref) { VisitRef(ref); });
  }

  void Visit(duckdb::ParsedExpression& expr) {
    if (expr.GetExpressionClass() == duckdb::ExpressionClass::SUBQUERY) {
      Visit(*expr.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](duckdb::ParsedExpression& child) { Visit(child); });
  }

 private:
  void VisitRef(duckdb::TableRef& ref) {
    if (ref.type != duckdb::TableReferenceType::GRAPH_TABLE) {
      return;
    }
    auto& graph_ref = ref.Cast<duckdb::GraphTableRef>();
    if (NamesEntry(_transaction, _dependent, graph_ref.graph_name, _graph)) {
      refs.push_back(&graph_ref);
    }
  }

  duckdb::CatalogTransaction _transaction;
  duckdb::CatalogEntry& _dependent;
  const duckdb::CatalogEntry& _graph;
};

const duckdb::PropertyGraphElement* FindGraphElement(
  std::span<const duckdb::PropertyGraphElement> elements,
  const duckdb::Identifier& alias, const duckdb::IdentifierEquality& equals) {
  const auto found =
    absl::c_find_if(elements, [&](const duckdb::PropertyGraphElement& element) {
      return equals(element.alias, alias);
    });
  return found == elements.end() ? nullptr : &*found;
}

const duckdb::PropertyGraphLabel* FindGraphLabel(
  const duckdb::PropertyGraphElement& element, const duckdb::Identifier& name,
  const duckdb::IdentifierEquality& equals) {
  const auto found = absl::c_find_if(
    element.labels, [&](const duckdb::PropertyGraphLabel& label) {
      return equals(label.name, name);
    });
  return found == element.labels.end() ? nullptr : &*found;
}

bool LabelHasProperty(const duckdb::PropertyGraphLabel& label,
                      const duckdb::Identifier& name,
                      const duckdb::IdentifierEquality& equals) {
  return absl::c_any_of(label.properties,
                        [&](const duckdb::PropertyGraphProperty& property) {
                          return equals(property.name, name);
                        });
}

bool GraphHasProperty(std::span<const duckdb::PropertyGraphElement> elements,
                      const duckdb::Identifier& name,
                      const duckdb::IdentifierEquality& equals) {
  return absl::c_any_of(
    elements, [&](const duckdb::PropertyGraphElement& element) {
      return absl::c_any_of(element.labels,
                            [&](const duckdb::PropertyGraphLabel& label) {
                              return LabelHasProperty(label, name, equals);
                            });
    });
}

std::string ElementDescription(duckdb::ClientContext& context,
                               duckdb::CatalogEntry& graph,
                               const duckdb::PropertyGraphElement& element) {
  return absl::StrCat(element.kind == duckdb::PropertyGraphElementKind::VERTEX
                        ? "vertex "
                        : "edge ",
                      element.alias.GetIdentifierName(), " of ",
                      pg::DescribeObject(context, graph));
}

struct GraphPart {
  duckdb::Identifier element;
  duckdb::Identifier label;
  duckdb::Identifier property;
};

struct GraphParts {
  duckdb::CatalogEntry* graph;
  std::vector<GraphPart> parts;
};

std::string GraphPartDescription(
  duckdb::ClientContext& context, duckdb::CatalogEntry& graph,
  std::span<const duckdb::PropertyGraphElement> elements, const GraphPart& part,
  const duckdb::IdentifierEquality& equals) {
  const auto* element = FindGraphElement(elements, part.element, equals);
  SDB_ASSERT(element);
  auto description = ElementDescription(context, graph, *element);
  if (part.property.empty()) {
    return description;
  }
  return absl::StrCat("property ", part.property.GetIdentifierName(),
                      " of label ", part.label.GetIdentifierName(), " of ",
                      description);
}

void AddGraphPart(std::vector<GraphPart>& parts, GraphPart part,
                  const duckdb::IdentifierEquality& equals) {
  if (absl::c_none_of(parts, [&](const GraphPart& known) {
        return equals(known.element, part.element) &&
               equals(known.label, part.label) &&
               equals(known.property, part.property);
      })) {
    parts.push_back(std::move(part));
  }
}

void AddAttachedEdges(std::span<const duckdb::PropertyGraphElement> elements,
                      std::vector<GraphPart>& parts,
                      const duckdb::IdentifierEquality& equals) {
  const auto removed = [&](const duckdb::Identifier& vertex) {
    return absl::c_any_of(parts, [&](const GraphPart& part) {
      return part.property.empty() && equals(part.element, vertex);
    });
  };
  for (const auto& element : elements) {
    if (element.kind == duckdb::PropertyGraphElementKind::EDGE &&
        (removed(element.source.vertex) ||
         removed(element.destination.vertex))) {
      AddGraphPart(parts, {element.alias, {}, {}}, equals);
    }
  }
}

std::vector<GraphPart> GraphPartsUsing(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& graph,
  std::span<const duckdb::PropertyGraphElement> elements,
  const duckdb::CatalogEntry& subject) {
  const duckdb::IdentifierEquality equals{
    graph.ParentCatalog().IsCaseSensitive()};
  std::vector<GraphPart> parts;
  const bool relation = subject.type == duckdb::CatalogType::TABLE_ENTRY ||
                        subject.type == duckdb::CatalogType::VIEW_ENTRY;
  const bool database = subject.type == duckdb::CatalogType::DATABASE_ENTRY;
  for (const auto& element : elements) {
    if (database) {
      if (element.table.Catalog().GetIdentifierName() ==
          subject.name.GetIdentifierName()) {
        AddGraphPart(parts, {element.alias, {}, {}}, equals);
      }
      continue;
    }
    if (relation) {
      if (NamesEntry(transaction, graph, element.table, subject)) {
        AddGraphPart(parts, {element.alias, {}, {}}, equals);
      }
      continue;
    }
    for (const auto& label : element.labels) {
      for (const auto& property : label.properties) {
        if (ReferencesEntry(transaction, graph, subject,
                            *property.expression)) {
          AddGraphPart(parts, {element.alias, label.name, property.name},
                       equals);
        }
      }
    }
  }
  AddAttachedEdges(elements, parts, equals);
  return parts;
}

std::vector<GraphPart> GraphPartsUsingColumn(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& graph,
  std::span<const duckdb::PropertyGraphElement> elements,
  duckdb::CatalogEntry& table, const duckdb::Identifier& column) {
  const duckdb::IdentifierEquality equals{
    table.ParentCatalog().IsCaseSensitive()};
  const auto uses = [&](std::span<const duckdb::Identifier> columns) {
    return HasName(columns, column, equals);
  };
  std::vector<GraphPart> parts;
  for (const auto& element : elements) {
    const bool own = NamesEntry(transaction, graph, element.table, table);
    bool removed = own && (uses(element.key) || uses(element.source.key) ||
                           uses(element.destination.key));
    for (const auto* endpoint : {&element.source, &element.destination}) {
      const auto* vertex = FindGraphElement(elements, endpoint->vertex, equals);
      removed =
        removed ||
        (vertex && NamesEntry(transaction, graph, vertex->table, table) &&
         uses(endpoint->references));
    }
    if (removed) {
      AddGraphPart(parts, {element.alias, {}, {}}, equals);
      continue;
    }
    if (!own) {
      continue;
    }
    for (const auto& label : element.labels) {
      for (const auto& property : label.properties) {
        ColumnRewriter reads{transaction, graph, table, column, column};
        auto expression = property.expression->Copy();
        reads.VisitElementExpression(element.table, *expression);
        if (reads.changed) {
          AddGraphPart(parts, {element.alias, label.name, property.name},
                       equals);
        }
      }
    }
  }
  AddAttachedEdges(elements, parts, equals);
  return parts;
}

std::string UnresolvedDescription(
  duckdb::ClientContext& context, duckdb::CatalogEntry& graph,
  std::span<const duckdb::PropertyGraphElement> before,
  std::span<const duckdb::PropertyGraphElement> after,
  const duckdb::UnresolvedGraphObject& missing,
  const duckdb::IdentifierEquality& equals) {
  const auto& name = missing.name.GetIdentifierName();
  if (missing.kind == duckdb::GraphObjectKind::LABEL) {
    const auto kept_anywhere =
      absl::c_any_of(after, [&](const duckdb::PropertyGraphElement& element) {
        return FindGraphLabel(element, missing.name, equals);
      });
    if (kept_anywhere) {
      for (const auto& element : before) {
        const auto* kept = FindGraphElement(after, element.alias, equals);
        if (FindGraphLabel(element, missing.name, equals) &&
            (!kept || !FindGraphLabel(*kept, missing.name, equals))) {
          return absl::StrCat("label ", name, " of ",
                              ElementDescription(context, graph, element));
        }
      }
    }
    return absl::StrCat("label ", name, " of ",
                        pg::DescribeObject(context, graph));
  }
  if (GraphHasProperty(after, missing.name, equals)) {
    for (const auto& element : before) {
      for (const auto& label : element.labels) {
        if (!LabelHasProperty(label, missing.name, equals)) {
          continue;
        }
        const auto* kept = FindGraphElement(after, element.alias, equals);
        const auto* kept_label =
          kept ? FindGraphLabel(*kept, label.name, equals) : nullptr;
        if (!kept_label ||
            !LabelHasProperty(*kept_label, missing.name, equals)) {
          return absl::StrCat("property ", name, " of label ",
                              label.name.GetIdentifierName(), " of ",
                              ElementDescription(context, graph, element));
        }
      }
    }
  }
  return absl::StrCat("property ", name, " of ",
                      pg::DescribeObject(context, graph));
}

struct GraphReader {
  duckdb::CatalogEntry* entry;
  std::string object;
};

std::vector<GraphReader> BrokenGraphReaders(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& graph,
  const std::vector<duckdb::PropertyGraphElement>& after) {
  auto& context = transaction.GetContext();
  const duckdb::IdentifierEquality equals{
    graph.ParentCatalog().IsCaseSensitive()};
  const auto& before =
    graph.Cast<duckdb::PropertyGraphCatalogEntry>().Elements();
  std::vector<GraphReader> broken;
  for (const auto& edge : DirectDependents(transaction, graph)) {
    auto& dependent = *edge.dependent;
    auto definition = dependent.GetInfo();
    GraphTableRefs references{transaction, dependent, graph};
    if (dependent.type == duckdb::CatalogType::VIEW_ENTRY) {
      references.Visit(*definition->Cast<duckdb::CreateViewInfo>().query->node);
    } else if (dependent.type == duckdb::CatalogType::MACRO_ENTRY ||
               dependent.type == duckdb::CatalogType::TABLE_MACRO_ENTRY) {
      for (auto& macro : definition->Cast<duckdb::CreateMacroInfo>().macros) {
        if (macro->type == duckdb::MacroType::SCALAR_MACRO) {
          references.Visit(
            *macro->Cast<duckdb::ScalarMacroFunction>().expression);
        } else {
          references.Visit(
            *macro->Cast<duckdb::TableMacroFunction>().query_node);
        }
      }
    }
    for (auto* reference : references.refs) {
      if (const auto missing = duckdb::FindUnresolvedGraphObject(
            context, *reference, graph.name, after)) {
        broken.push_back(
          {&dependent, UnresolvedDescription(context, graph, before, after,
                                             *missing, equals)});
        break;
      }
    }
  }
  return broken;
}

void DropBrokenGraphReaders(
  duckdb::CatalogTransaction transaction, duckdb::CatalogEntry& graph,
  const std::vector<duckdb::PropertyGraphElement>& after, bool cascade) {
  const auto broken = BrokenGraphReaders(transaction, graph, after);
  if (broken.empty()) {
    return;
  }
  auto& context = transaction.GetContext();
  size_t hidden = 0;
  if (!cascade) {
    const auto& subject = broken.front().object;
    std::vector<std::string> lines;
    for (const auto& reader : broken) {
      if (reader.object != subject) {
        continue;
      }
      if (Shown(transaction, *reader.entry)) {
        lines.push_back(absl::StrCat(pg::DescribeObject(context, *reader.entry),
                                     " depends on ", subject));
      } else {
        ++hidden;
      }
    }
    if (hidden) {
      lines.push_back(OthersDependOn(hidden, subject));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", subject, " because other objects depend on it"),
      ERR_DETAIL(absl::StrJoin(lines, "\n")),
      ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
  }
  for (const auto& reader : broken) {
    if (Shown(transaction, *reader.entry)) {
      ConnectionContext::Get(context).AddNotice(
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                       ERR_MSG("drop cascades to ",
                               pg::DescribeObject(context, *reader.entry))));
    } else {
      ++hidden;
    }
    DropDependents(transaction, *reader.entry, true);
    reader.entry->ParentSchema(transaction)
      .Cast<Schema>()
      .Drop(transaction, *reader.entry);
  }
  if (hidden) {
    ConnectionContext::Get(context).AddNotice(
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                     ERR_MSG("drop cascades to ", OtherObjects(hidden))));
  }
}

void RemoveGraphParts(duckdb::CatalogTransaction transaction,
                      duckdb::CatalogEntry& graph,
                      std::span<const GraphPart> parts) {
  const duckdb::IdentifierEquality equals{
    graph.ParentCatalog().IsCaseSensitive()};
  auto info = graph.GetInfo();
  auto& definition = info->Cast<duckdb::CreatePropertyGraphInfo>();
  auto& elements = definition.elements;
  for (const auto& part : parts) {
    if (part.property.empty()) {
      continue;
    }
    for (auto& element : elements) {
      if (!equals(element.alias, part.element)) {
        continue;
      }
      for (auto& label : element.labels) {
        if (equals(label.name, part.label)) {
          std::erase_if(label.properties,
                        [&](const duckdb::PropertyGraphProperty& property) {
                          return equals(property.name, part.property);
                        });
        }
      }
    }
  }
  std::erase_if(elements, [&](const duckdb::PropertyGraphElement& element) {
    return absl::c_any_of(parts, [&](const GraphPart& part) {
      return part.property.empty() && equals(part.element, element.alias);
    });
  });
  duckdb::Binder::CreateBinder(transaction.GetContext())
    ->RebindPropertyGraph(definition,
                          graph.Cast<duckdb::PropertyGraphCatalogEntry>());
  DropBrokenGraphReaders(transaction, graph, elements, true);
  graph.ParentSchema(transaction)
    .Cast<Schema>()
    .Alter(transaction, *info->GetAlterInfo());
}

void DropClosure(duckdb::CatalogTransaction transaction,
                 duckdb::CatalogEntry& entry, const Closure& closure,
                 bool cascade, std::string_view subject) {
  if (closure.edges.empty() && closure.drops.empty() &&
      closure.graphs.empty()) {
    return;
  }
  auto& context = transaction.GetContext();
  irs::containers::FlatHashSet<duckdb::idx_t> hidden;
  for (const auto& edge : closure.edges) {
    if (!Shown(transaction, *edge.dependent)) {
      hidden.insert(edge.dependent->oid);
    }
  }
  std::vector<std::string> lines;
  std::vector<std::string> items;
  for (const auto& edge : closure.edges) {
    if (!hidden.contains(edge.dependent->oid)) {
      lines.push_back(absl::StrCat(DescribeDependent(context, edge),
                                   " depends on ",
                                   pg::DescribeObject(context, *edge.subject)));
      items.push_back(
        absl::StrCat("drop cascades to ", DescribeDependent(context, edge)));
    }
  }
  std::vector<GraphParts> graphs;
  std::vector<duckdb::CatalogEntry*> whole_graphs;
  for (const auto& edge : closure.graphs) {
    auto& graph = *edge.dependent;
    const duckdb::IdentifierEquality equals{
      graph.ParentCatalog().IsCaseSensitive()};
    const auto& elements =
      graph.Cast<duckdb::PropertyGraphCatalogEntry>().Elements();
    const auto parts =
      GraphPartsUsing(transaction, graph, elements, *edge.subject);
    const bool shown = Shown(transaction, graph);
    if (!shown) {
      hidden.insert(graph.oid);
    }
    if (parts.empty()) {
      if (!absl::c_linear_search(whole_graphs, &graph)) {
        whole_graphs.push_back(&graph);
        if (shown) {
          lines.push_back(
            absl::StrCat(pg::DescribeObject(context, graph), " depends on ",
                         pg::DescribeObject(context, *edge.subject)));
          items.push_back(absl::StrCat("drop cascades to ",
                                       pg::DescribeObject(context, graph)));
        }
      }
      continue;
    }
    auto known = absl::c_find_if(
      graphs, [&](const GraphParts& other) { return other.graph == &graph; });
    if (known == graphs.end()) {
      graphs.push_back({&graph, {}});
      known = graphs.end() - 1;
    }
    for (const auto& part : parts) {
      AddGraphPart(known->parts, part, equals);
      if (shown) {
        const auto description =
          GraphPartDescription(context, graph, elements, part, equals);
        lines.push_back(
          absl::StrCat(description, " depends on ",
                       pg::DescribeObject(context, *edge.subject)));
        items.push_back(absl::StrCat("drop cascades to ", description));
      }
    }
  }
  std::erase_if(graphs, [&](const GraphParts& graph) {
    return absl::c_linear_search(whole_graphs, graph.graph);
  });
  if (!cascade && (!closure.edges.empty() || !closure.graphs.empty())) {
    if (!hidden.empty()) {
      lines.push_back(OthersDependOn(hidden.size(), subject));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", subject, " because other objects depend on it"),
      ERR_DETAIL(absl::StrJoin(lines, "\n")),
      ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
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
  for (auto* graph : whole_graphs) {
    DropDependents(transaction, *graph, true);
    graph->ParentSchema(transaction).Cast<Schema>().Drop(transaction, *graph);
  }
  for (const auto& [graph, parts] : graphs) {
    RemoveGraphParts(transaction, *graph, parts);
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

bool ReferencesEntry(duckdb::CatalogTransaction transaction,
                     duckdb::CatalogEntry& graph,
                     const duckdb::CatalogEntry& subject,
                     const duckdb::ParsedExpression& expression) {
  const auto kind = KindOf(subject.type);
  const auto refers = [&](const duckdb::QualifiedName& name) {
    const auto found = Resolve(transaction, graph, subject.type, name);
    return found && found->oid == subject.oid;
  };
  bool found = false;
  const auto visit = [&](const duckdb::ParsedExpression& expr,
                         const auto& self) -> void {
    switch (expr.GetExpressionClass()) {
      case duckdb::ExpressionClass::FUNCTION: {
        const auto& function = expr.Cast<duckdb::FunctionExpression>();
        found =
          found ||
          (kind == Kind::Function && refers(function.GetQualifiedName())) ||
          (kind == Kind::Sequence && refers(SequenceArgument(function)));
        break;
      }
      case duckdb::ExpressionClass::TYPE:
        found =
          found ||
          (kind == Kind::Type &&
           refers(expr.Cast<duckdb::TypeExpression>().GetQualifiedName()));
        break;
      case duckdb::ExpressionClass::CAST:
        self(expr.Cast<duckdb::CastExpression>().TargetType(), self);
        break;
      default:
        break;
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      expr, [&](const duckdb::ParsedExpression& child) { self(child, self); });
  };
  visit(expression, visit);
  return found;
}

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
  irs::containers::FlatHashSet<duckdb::idx_t> seen;
  for (const auto& edge : DirectDependents(transaction, table)) {
    auto& dependent = *edge.dependent;
    if (!seen.insert(dependent.oid).second) {
      continue;
    }
    ColumnRewriter rewriter{transaction, dependent, table, old_column,
                            new_column};
    auto& schema = dependent.ParentSchema(transaction).Cast<Schema>();
    if (dependent.type == duckdb::CatalogType::INDEX_ENTRY) {
      auto info = dependent.GetInfo();
      auto& index = info->Cast<duckdb::CreateIndexInfo>();
      const duckdb::IdentifierEquality equals{
        table.ParentCatalog().IsCaseSensitive()};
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
      auto info = dependent.GetInfo();
      auto& trigger = info->Cast<duckdb::CreateTriggerInfo>();
      rewriter.VisitTrigger(trigger, false);
      if (rewriter.uncertain) {
        RefuseColumnRename(transaction, table, old_column, dependent);
      }
      if (rewriter.changed) {
        ReplaceTrigger(transaction, dependent, trigger);
      }
      continue;
    }
    if (dependent.type == duckdb::CatalogType::PROPERTY_GRAPH_ENTRY) {
      auto info = dependent.GetInfo();
      rewriter.VisitGraph(info->Cast<duckdb::CreatePropertyGraphInfo>());
      if (rewriter.changed) {
        schema.Alter(transaction, *info->GetAlterInfo());
      }
      continue;
    }
    if (dependent.type == duckdb::CatalogType::VIEW_ENTRY) {
      auto info = dependent.GetInfo();
      auto& view = info->Cast<duckdb::CreateViewInfo>();
      rewriter.Visit(*view.query->node);
      if (rewriter.uncertain) {
        RefuseColumnRename(transaction, table, old_column, dependent);
      }
      const duckdb::IdentifierEquality equals{
        table.ParentCatalog().IsCaseSensitive()};
      const bool renames_output =
        view.aliases.empty() &&
        absl::c_any_of(view.names, [&](const duckdb::Identifier& name) {
          return equals(name, old_column);
        });
      if (rewriter.changed || renames_output) {
        if (view.aliases.empty()) {
          view.aliases = view.names;
        }
        schema.Alter(transaction, *info->GetAlterInfo());
      }
      continue;
    }
    if (dependent.type != duckdb::CatalogType::TABLE_MACRO_ENTRY) {
      continue;
    }
    auto info = dependent.GetInfo();
    for (auto& macro : info->Cast<duckdb::CreateMacroInfo>().macros) {
      rewriter.Visit(*macro->Cast<duckdb::TableMacroFunction>().query_node);
    }
    if (rewriter.uncertain) {
      RefuseColumnRename(transaction, table, old_column, dependent);
    }
    if (rewriter.changed) {
      schema.Alter(transaction, *info->GetAlterInfo());
    }
  }
}

bool FollowTriggerColumnRename(duckdb::CatalogTransaction transaction,
                               duckdb::CatalogEntry& trigger,
                               duckdb::CreateTriggerInfo& info,
                               duckdb::CatalogEntry& table,
                               const duckdb::Identifier& old_column,
                               const duckdb::Identifier& new_column) {
  ColumnRewriter rewriter{transaction, trigger, table, old_column, new_column};
  rewriter.VisitTrigger(info, true);
  if (rewriter.uncertain) {
    RefuseColumnRename(transaction, table, old_column, trigger);
  }
  return rewriter.changed;
}

void DropColumnReaders(duckdb::CatalogTransaction transaction,
                       duckdb::TableCatalogEntry& table,
                       std::span<const duckdb::LogicalIndex> columns,
                       bool cascade) {
  std::vector<duckdb::CatalogEntry*> readers;
  std::vector<std::string> lines;
  irs::containers::FlatHashSet<duckdb::idx_t> hidden;
  std::vector<GraphParts> graphs;
  auto& context = transaction.GetContext();
  const duckdb::IdentifierEquality equals{
    table.ParentCatalog().IsCaseSensitive()};
  for (const auto column : columns) {
    const auto& name = table.GetColumns().GetColumn(column).Name();
    const auto column_description = pg::DescribeObject(
      context, table, static_cast<int32_t>(column.index + 1));
    irs::containers::FlatHashSet<duckdb::idx_t> seen;
    for (const auto& edge : DirectDependents(transaction, table)) {
      auto& dependent = *edge.dependent;
      if (!seen.insert(dependent.oid).second) {
        continue;
      }
      if (dependent.type == duckdb::CatalogType::PROPERTY_GRAPH_ENTRY) {
        const auto& elements =
          dependent.Cast<duckdb::PropertyGraphCatalogEntry>().Elements();
        const auto parts =
          GraphPartsUsingColumn(transaction, dependent, elements, table, name);
        if (parts.empty()) {
          continue;
        }
        auto graph = absl::c_find_if(graphs, [&](const GraphParts& known) {
          return known.graph == &dependent;
        });
        if (graph == graphs.end()) {
          graphs.push_back({&dependent, {}});
          graph = graphs.end() - 1;
        }
        const bool shown = Shown(transaction, dependent);
        for (const auto& part : parts) {
          AddGraphPart(graph->parts, part, equals);
          if (shown) {
            lines.push_back(absl::StrCat(
              GraphPartDescription(context, dependent, elements, part, equals),
              " depends on ", column_description));
          }
        }
        if (!shown) {
          hidden.insert(dependent.oid);
        }
        continue;
      }
      ColumnRewriter reads{transaction, dependent, table, name, name};
      if (dependent.type == duckdb::CatalogType::VIEW_ENTRY) {
        auto info = dependent.GetInfo();
        reads.Visit(*info->Cast<duckdb::CreateViewInfo>().query->node);
      } else if (dependent.type == duckdb::CatalogType::TABLE_MACRO_ENTRY) {
        auto info = dependent.GetInfo();
        for (auto& macro : info->Cast<duckdb::CreateMacroInfo>().macros) {
          reads.Visit(*macro->Cast<duckdb::TableMacroFunction>().query_node);
        }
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
      lines.push_back(absl::StrCat(pg::DescribeObject(context, dependent),
                                   " depends on ", column_description));
    }
  }
  if (readers.empty() && graphs.empty()) {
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
  for (const auto& [graph, parts] : graphs) {
    if (!hidden.contains(graph->oid)) {
      const auto& elements =
        graph->Cast<duckdb::PropertyGraphCatalogEntry>().Elements();
      for (const auto& part : parts) {
        ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
          ERR_MSG(
            "drop cascades to ",
            GraphPartDescription(context, *graph, elements, part, equals))));
      }
    }
    RemoveGraphParts(transaction, *graph, parts);
  }
  if (!hidden.empty()) {
    ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
      ERR_MSG("drop cascades to ", OtherObjects(hidden.size()))));
  }
}

void DropGraphReaders(duckdb::CatalogTransaction transaction,
                      duckdb::CatalogEntry& graph,
                      const duckdb::AlterPropertyGraphInfo& info) {
  DropBrokenGraphReaders(
    transaction, graph,
    info.definition->Cast<duckdb::CreatePropertyGraphInfo>().elements,
    info.cascade);
}

std::string GraphPartUsingColumn(duckdb::CatalogTransaction transaction,
                                 duckdb::TableCatalogEntry& table,
                                 const duckdb::Identifier& column) {
  for (const auto& edge : DirectDependents(transaction, table)) {
    auto& graph = *edge.dependent;
    if (graph.type != duckdb::CatalogType::PROPERTY_GRAPH_ENTRY) {
      continue;
    }
    const auto& elements =
      graph.Cast<duckdb::PropertyGraphCatalogEntry>().Elements();
    const auto parts =
      GraphPartsUsingColumn(transaction, graph, elements, table, column);
    if (!parts.empty()) {
      return GraphPartDescription(
        transaction.GetContext(), graph, elements, parts.front(),
        duckdb::IdentifierEquality{table.ParentCatalog().IsCaseSensitive()});
    }
  }
  return {};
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
