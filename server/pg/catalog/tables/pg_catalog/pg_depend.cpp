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

#include <absl/algorithm/container.h>

#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/macro_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/dependency.hpp>
#include <iresearch/parser/constraints/list.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/subquery_expression.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>

#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/catalog/utils/property_graph.h"

using irs::pg::TypeArrayOid;

namespace sdb::pg {
namespace {

bool NamesSequence(const duckdb::ParsedExpression& expression,
                   const duckdb::Identifier& sequence) {
  if (const auto argument = NextvalArgument(expression)) {
    return duckdb::QualifiedName::Parse(*argument,
                                        duckdb::IdentifierCaseMode::LOWERCASE)
             .Name() == sequence;
  }
  bool named = false;
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expression, [&](const duckdb::ParsedExpression& child) {
      named = named || NamesSequence(child, sequence);
    });
  return named;
}

struct RuleScope {
  size_t parent;
  std::vector<const duckdb::BaseTableRef*> tables;
  std::vector<const duckdb::ColumnRefExpression*> columns;
  std::vector<const duckdb::StarExpression*> stars;
  std::vector<const duckdb::Identifier*> joined;
};

constexpr size_t kNoScope = std::numeric_limits<size_t>::max();

void CollectRule(duckdb::QueryNode& node, std::vector<RuleScope>& scopes,
                 size_t scope);

void CollectExpression(duckdb::ParsedExpression& expression,
                       std::vector<RuleScope>& scopes, size_t scope) {
  const auto expression_class = expression.GetExpressionClass();
  if (expression_class == duckdb::ExpressionClass::COLUMN_REF) {
    scopes[scope].columns.emplace_back(
      &expression.Cast<duckdb::ColumnRefExpression>());
  } else if (expression_class == duckdb::ExpressionClass::STAR) {
    scopes[scope].stars.emplace_back(
      &expression.Cast<duckdb::StarExpression>());
  } else if (expression_class == duckdb::ExpressionClass::SUBQUERY) {
    scopes.push_back({.parent = scope});
    CollectRule(
      *expression.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node,
      scopes, scopes.size() - 1);
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expression, [&](duckdb::ParsedExpression& child) {
      CollectExpression(child, scopes, scope);
    });
}

void CollectRule(duckdb::QueryNode& node, std::vector<RuleScope>& scopes,
                 size_t scope) {
  duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
    node,
    [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
      CollectExpression(*child, scopes, scope);
    },
    [&](duckdb::TableRef& ref) {
      if (ref.type == duckdb::TableReferenceType::BASE_TABLE) {
        scopes[scope].tables.emplace_back(&ref.Cast<duckdb::BaseTableRef>());
      } else if (ref.type == duckdb::TableReferenceType::JOIN) {
        irs::containers::ReserveMore(
          scopes[scope].joined,
          ref.Cast<duckdb::JoinRef>().using_columns.size());
        for (const auto& column : ref.Cast<duckdb::JoinRef>().using_columns) {
          scopes[scope].joined.emplace_back(&column);
        }
      }
    });
}

const duckdb::Identifier& Qualifier(const duckdb::BaseTableRef& table) {
  return table.alias.empty() ? table.GetQualifiedName().Name() : table.alias;
}

constexpr SystemIndex kIndexes[] = {
  {kPgDependSql["objid"], SystemLookup::Dependents},
  {kPgDependSql["refobjid"], SystemLookup::Dependents},
};

struct Dependency {
  duckdb::idx_t classid;
  duckdb::idx_t objid;
  int32_t objsubid;
  duckdb::idx_t refclassid;
  duckdb::idx_t refobjid;
  int32_t refobjsubid;
  char deptype;
};

class PgDepend final : public SystemTableScan<kPgDependSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 100000;

  static constexpr std::tuple kSources{
    CatalogSource{kSchemaObjectTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr auto kDependency = Shape<kSql, const Dependency>(
    Col<"classid">(&Dependency::classid), Col<"objid">(&Dependency::objid),
    Col<"objsubid">(&Dependency::objsubid),
    Col<"refclassid">(&Dependency::refclassid),
    Col<"refobjid">(&Dependency::refobjid),
    Col<"refobjsubid">(&Dependency::refobjsubid),
    Col<"deptype">(&Dependency::deptype));

  void Row(duckdb::TableCatalogEntry& table) {
    Namespace(table);
    RowType(table);
    for (const auto& constraint : table.GetConstraints()) {
      if (IsPgConstraint(constraint)) {
        Constraint(table, *constraint);
      }
    }
    for (const auto& column : table.GetColumns().Logical()) {
      if (HasAttrdef(column)) {
        Attrdef(table, column);
      }
    }
    if (!Allows<"deptype">('n') && !Allows<"deptype">('a')) {
      return;
    }
    irs::containers::FlatHashSet<duckdb::idx_t> sequences;
    ScanSubjects(table, [&](duckdb::CatalogEntry& object,
                            const duckdb::DependencyDependentFlags&) {
      if (object.type == duckdb::CatalogType::TYPE_ENTRY) {
        ColumnTypes(table, object);
      } else if (object.type == duckdb::CatalogType::SEQUENCE_ENTRY &&
                 sequences.insert(object.oid).second) {
        Sequence(table, object);
      }
    });
    for (const auto& owned : catalog::OwnedEntries(Transaction(), table)) {
      if (owned.get().type == duckdb::CatalogType::SEQUENCE_ENTRY &&
          sequences.insert(owned.get().oid).second) {
        Sequence(table, owned);
      }
    }
    if (Triggered(table)) {
      table.ScanTriggers(Transaction(), [&](duckdb::CatalogEntry& trigger) {
        Trigger(table, trigger.Cast<duckdb::TriggerCatalogEntry>());
      });
    }
  }

  void Row(const duckdb::TriggerCatalogEntry& trigger) {
    if (!Allows<"deptype">('a') && !Allows<"deptype">('n')) {
      return;
    }
    Trigger(TriggerTable(Transaction(), trigger), trigger);
  }

  void Row(duckdb::ViewCatalogEntry& view) {
    Namespace(view);
    Depend(kPgRewriteTable, view.rule_oid, 0, kPgClassTable, view.oid, 0, 'i');
    RowType(view);
    if (!Allows<"deptype">('n')) {
      return;
    }
    std::vector<RuleScope> scopes{{.parent = kNoScope}};
    CollectRule(*view.query->node, scopes, 0);
    std::vector<duckdb::CatalogEntry*> relations;
    ScanSubjects(view, [&](duckdb::CatalogEntry& object,
                           const duckdb::DependencyDependentFlags&) {
      if (object.type == duckdb::CatalogType::TABLE_ENTRY ||
          object.type == duckdb::CatalogType::VIEW_ENTRY) {
        relations.push_back(&object);
      } else {
        Reference(kPgRewriteTable, view.rule_oid, object, 'n');
      }
    });
    for (auto* relation : relations) {
      if (Shows(*relation)) {
        RuleRelation(view, *relation, scopes, relations);
      }
    }
  }

  void Row(duckdb::MacroCatalogEntry& macro) {
    for (const auto& overload : macro.macros) {
      if (ShowsOverload(macro, *overload)) {
        Depend(kPgProcTable, macro.OverloadOid(*overload), 0, kPgNamespaceTable,
               macro.ParentSchemaOid(), 0, 'n');
      }
    }
    if (!Allows<"deptype">('n')) {
      return;
    }
    ScanSubjects(macro, [&](duckdb::CatalogEntry& object,
                            const duckdb::DependencyDependentFlags&) {
      for (const auto& overload : macro.macros) {
        if (ShowsOverload(macro, *overload)) {
          Reference(kPgProcTable, macro.OverloadOid(*overload), object, 'n');
        }
      }
    });
  }

  void Row(duckdb::IndexCatalogEntry& index) {
    if (!Allows<"deptype">('n') && !Allows<"deptype">('a')) {
      return;
    }
    ScanSubjects(index, [&](duckdb::CatalogEntry& object,
                            const duckdb::DependencyDependentFlags&) {
      if (object.oid != index.table_oid) {
        Reference(kPgClassTable, index.oid, object, 'n');
        return;
      }
      std::vector<int32_t> attnums;
      if (object.type == duckdb::CatalogType::TABLE_ENTRY) {
        const auto& table = object.Cast<duckdb::TableCatalogEntry>();
        const auto collect = [&](const duckdb::ParsedExpression& expression) {
          for (const auto attnum : ExpressionAttnums(table, expression)) {
            if (!absl::c_contains(attnums, attnum)) {
              attnums.push_back(attnum);
            }
          }
        };
        for (const auto& expression : index.parsed_expressions) {
          collect(*expression);
        }
        if (index.where_clause) {
          collect(*index.where_clause);
        }
      } else {
        irs::containers::ReserveMore(attnums, index.column_ids.size());
        for (const auto column : index.column_ids) {
          attnums.push_back(static_cast<int32_t>(column + 1));
        }
      }
      for (const auto attnum : attnums) {
        Depend(kPgClassTable, index.oid, 0, kPgClassTable, object.oid, attnum,
               'a');
      }
      if (absl::c_none_of(index.parsed_expressions, [](const auto& expression) {
            return expression->GetExpressionClass() ==
                   duckdb::ExpressionClass::COLUMN_REF;
          })) {
        Depend(kPgClassTable, index.oid, 0, kPgClassTable, object.oid, 0, 'a');
      }
    });
  }

  void Row(duckdb::SequenceCatalogEntry& sequence) {
    Namespace(sequence);
    if (!Allows<"deptype">('a')) {
      return;
    }
    const auto owner = catalog::OwnerOf(Transaction(), sequence);
    if (!owner || owner->type != duckdb::CatalogType::TABLE_ENTRY ||
        !Shows(*owner)) {
      return;
    }
    const auto& table = owner->Cast<duckdb::TableCatalogEntry>();
    const auto& owner_column = sequence.owner_column;
    int32_t attnum = 0;
    for (const auto& column : table.GetColumns().Logical()) {
      if (owner_column.IsValid()
            ? owner_column.GetIndex() == column.CatalogOid()
            : (HasDefault(column) || column.Generated()) &&
                NamesSequence(DefaultExpression(column), sequence.name)) {
        attnum = Attnum(column);
        break;
      }
    }
    Depend(kPgClassTable, sequence.oid, 0, kPgClassTable, table.oid, attnum,
           'a');
  }

  void Row(const duckdb::TypeCatalogEntry& type) {
    Namespace(type);
    Depend(kPgTypeTable, TypeArrayOid(type.oid), 0, kPgTypeTable, type.oid, 0,
           'i');
    if (type.IsDomain()) {
      const auto& domain = *type.domain_info;
      if (Allows<"deptype">('a')) {
        for (const auto& constraint : domain.constraints) {
          if (IsPgConstraint(constraint)) {
            Depend(kPgConstraintTable, constraint->oid, 0, kPgTypeTable,
                   type.oid, 0, 'a');
          }
        }
      }
      const auto base =
        domain.base_domain_oid
          ? static_cast<uint32_t>(domain.base_domain_oid)
          : irs::pg::CatalogTypeOid(
              duckdb::TypeCatalogEntry::WithoutDomain(type.user_type));
      if (Allows<"deptype">('n') && base >= irs::pg::kMaxSystem) {
        Depend(kPgTypeTable, type.oid, 0, kPgTypeTable, base, 0, 'n');
      }
    } else if (duckdb::StructType::IsStruct(type.user_type)) {
      Depend(kPgClassTable, type.oid, 0, kPgTypeTable, type.oid, 0, 'i');
    }
  }

  void Row(duckdb::PropertyGraphCatalogEntry& graph) {
    Namespace(graph);
    if (!Allows<"deptype">('n') && !Allows<"deptype">('a')) {
      return;
    }
    std::vector<duckdb::CatalogEntry*> referenced;
    ScanSubjects(graph, [&](duckdb::CatalogEntry& object,
                            const duckdb::DependencyDependentFlags&) {
      if (object.type == duckdb::CatalogType::MACRO_ENTRY ||
          object.type == duckdb::CatalogType::TYPE_ENTRY ||
          object.type == duckdb::CatalogType::SEQUENCE_ENTRY) {
        referenced.push_back(&object);
      }
    });
    for (const auto& label : graph.Labels()) {
      Depend(kPgPropgraphLabelTable, label.oid, 0, kPgClassTable, graph.oid, 0,
             'a');
    }
    for (const auto& property : graph.Properties()) {
      Depend(kPgPropgraphPropertyTable, property.oid, 0, kPgClassTable,
             graph.oid, 0, 'a');
    }
    for (const auto& element : graph.Elements()) {
      GraphElement(graph, element, referenced);
    }
  }

 private:
  duckdb::optional_ptr<duckdb::CatalogEntry> ShownElementTable(
    const duckdb::PropertyGraphElement& element) {
    auto table = ElementTable(Context(), element);
    return table && Shows(*table) ? table : nullptr;
  }

  void GraphColumns(duckdb::idx_t classid, duckdb::idx_t objid,
                    duckdb::CatalogEntry& table,
                    std::span<const int16_t> attnums) {
    for (const auto attnum : attnums) {
      Depend(classid, objid, 0, kPgClassTable, table.oid, attnum, 'n');
    }
  }

  void GraphEndpoint(const duckdb::PropertyGraphCatalogEntry& graph,
                     const duckdb::PropertyGraphElement& edge,
                     duckdb::optional_ptr<duckdb::CatalogEntry> table,
                     const duckdb::PropertyGraphEndpoint& endpoint) {
    const auto& vertex = FindGraphElement(graph, endpoint.vertex);
    Depend(kPgPropgraphElementTable, edge.oid, 0, kPgPropgraphElementTable,
           vertex.oid, 0, 'n');
    if (table) {
      GraphColumns(kPgPropgraphElementTable, edge.oid, *table,
                   ElementAttnums(Context(), *table, endpoint.key));
    }
    if (auto vertex_table = ShownElementTable(vertex)) {
      GraphColumns(
        kPgPropgraphElementTable, edge.oid, *vertex_table,
        ElementAttnums(Context(), *vertex_table, endpoint.references));
    }
  }

  void GraphElement(duckdb::PropertyGraphCatalogEntry& graph,
                    const duckdb::PropertyGraphElement& element,
                    std::span<duckdb::CatalogEntry* const> referenced) {
    Depend(kPgPropgraphElementTable, element.oid, 0, kPgClassTable, graph.oid,
           0, 'a');
    auto table = ShownElementTable(element);
    if (table) {
      Depend(kPgPropgraphElementTable, element.oid, 0, kPgClassTable,
             table->oid, 0, 'n');
      GraphColumns(kPgPropgraphElementTable, element.oid, *table,
                   ElementAttnums(Context(), *table, element.key));
    }
    if (element.kind == duckdb::PropertyGraphElementKind::EDGE) {
      GraphEndpoint(graph, element, table, element.source);
      GraphEndpoint(graph, element, table, element.destination);
    }
    for (const auto& label : element.labels) {
      Depend(kPgPropgraphElementLabelTable, label.oid, 0,
             kPgPropgraphLabelTable, GraphNameOid(graph.Labels(), label.name),
             0, 'a');
      Depend(kPgPropgraphElementLabelTable, label.oid, 0,
             kPgPropgraphElementTable, element.oid, 0, 'a');
      for (const auto& property : label.properties) {
        Depend(kPgPropgraphLabelPropertyTable, property.oid, 0,
               kPgPropgraphPropertyTable,
               GraphNameOid(graph.Properties(), property.name), 0, 'a');
        Depend(kPgPropgraphLabelPropertyTable, property.oid, 0,
               kPgPropgraphElementLabelTable, label.oid, 0, 'a');
        if (table) {
          GraphColumns(
            kPgPropgraphLabelPropertyTable, property.oid, *table,
            ExpressionColumns(Context(), *table, *property.expression));
        }
        for (auto* subject : referenced) {
          if (catalog::ReferencesEntry(Transaction(), graph, *subject,
                                       *property.expression)) {
            Reference(kPgPropgraphLabelPropertyTable, property.oid, *subject,
                      'n');
          }
        }
      }
    }
  }

  void Depend(duckdb::idx_t classid, duckdb::idx_t objid, int32_t objsubid,
              duckdb::idx_t refclassid, duckdb::idx_t refobjid,
              int32_t refobjsubid, char deptype) {
    Emit<kDependency>(
      {classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype});
  }

  void Namespace(const duckdb::CatalogEntry& entry) {
    Depend(duckdb::ObjectKindOf(entry.type).pg_class, entry.oid, 0,
           kPgNamespaceTable, entry.ParentSchemaOid(), 0, 'n');
  }

  void RowType(const duckdb::CatalogEntry& relation) {
    const auto row = RowTypeOid(relation);
    SDB_ASSERT(row != irs::pg::kInvalidOid);
    Depend(kPgTypeTable, row, 0, kPgClassTable, relation.oid, 0, 'i');
    Depend(kPgTypeTable, TypeArrayOid(row), 0, kPgTypeTable, row, 0, 'i');
  }

  void Reference(duckdb::idx_t classid, duckdb::idx_t objid,
                 const duckdb::CatalogEntry& object, char deptype) {
    using enum duckdb::CatalogType;
    if (object.type == SCHEMA_ENTRY || object.type == DATABASE_ENTRY ||
        !Shows(object)) {
      return;
    }
    if (object.type == MACRO_ENTRY || object.type == TABLE_MACRO_ENTRY) {
      const auto& macro = object.Cast<duckdb::MacroCatalogEntry>();
      for (const auto& overload : macro.macros) {
        if (ShowsOverload(macro, *overload)) {
          Depend(classid, objid, 0, kPgProcTable, macro.OverloadOid(*overload),
                 0, deptype);
        }
      }
      return;
    }
    Depend(classid, objid, 0, duckdb::ObjectKindOf(object.type).pg_class,
           object.oid, 0, deptype);
  }

  void Trigger(const duckdb::TableCatalogEntry& table,
               const duckdb::TriggerCatalogEntry& trigger) {
    Depend(kPgTriggerTable, trigger.oid, 0, kPgClassTable, table.oid, 0, 'a');
    for (const auto& column : trigger.columns) {
      if (table.GetColumns().ColumnExists(column)) {
        Depend(kPgTriggerTable, trigger.oid, 0, kPgClassTable, table.oid,
               Attnum(table.GetColumns().GetColumn(column)), 'n');
      }
    }
  }

  bool HasColumn(duckdb::CatalogEntry& relation,
                 const duckdb::Identifier& column) {
    if (relation.type == duckdb::CatalogType::TABLE_ENTRY) {
      return relation.Cast<duckdb::TableCatalogEntry>().ColumnExists(column);
    }
    const auto columns =
      ViewColumns(Context(), relation.Cast<duckdb::ViewCatalogEntry>());
    return columns && absl::c_linear_search(columns->names, column);
  }

  void RuleRelation(const duckdb::ViewCatalogEntry& view,
                    duckdb::CatalogEntry& relation,
                    std::span<const RuleScope> scopes,
                    std::span<duckdb::CatalogEntry* const> relations) {
    const auto names = [&](const duckdb::CatalogEntry& entry,
                           const duckdb::BaseTableRef* table) {
      const auto& name = table->GetQualifiedName();
      return name.Name() == entry.name &&
             (name.Schema().empty() ||
              name.Schema() == entry.ParentSchema(Transaction()).name);
    };
    const auto names_relation = [&](const duckdb::BaseTableRef* table) {
      return names(relation, table);
    };
    const auto named = [&](const RuleScope& scope) {
      return absl::c_any_of(scope.tables, names_relation);
    };
    if (absl::c_none_of(scopes, named)) {
      return;
    }
    const auto has = [&](const duckdb::BaseTableRef* table,
                         const duckdb::Identifier& column) {
      return absl::c_any_of(relations, [&](duckdb::CatalogEntry* entry) {
        return names(*entry, table) && HasColumn(*entry, column);
      });
    };
    const auto qualified = [&](size_t scope,
                               const duckdb::Identifier& qualifier) {
      for (; scope != kNoScope; scope = scopes[scope].parent) {
        const auto& tables = scopes[scope].tables;
        const auto it =
          absl::c_find_if(tables, [&](const duckdb::BaseTableRef* table) {
            return Qualifier(*table) == qualifier;
          });
        if (it != tables.end()) {
          return names_relation(*it);
        }
      }
      return false;
    };
    const auto unqualified = [&](size_t scope,
                                 const duckdb::Identifier& column) {
      for (; scope != kNoScope; scope = scopes[scope].parent) {
        const auto& tables = scopes[scope].tables;
        const auto binds = [&](const duckdb::BaseTableRef* table) {
          return has(table, column);
        };
        if (absl::c_any_of(tables, binds)) {
          return absl::c_any_of(tables, [&](const duckdb::BaseTableRef* table) {
            return names_relation(table) && binds(table);
          });
        }
      }
      return false;
    };
    bool star = false;
    for (size_t scope = 0; scope < scopes.size() && !star; ++scope) {
      star = absl::c_any_of(
        scopes[scope].stars, [&](const duckdb::StarExpression* reference) {
          return reference->RelationName().empty()
                   ? named(scopes[scope])
                   : qualified(scope, reference->RelationName());
        });
    }
    const auto referenced = [&](const duckdb::Identifier& column) {
      if (star) {
        return true;
      }
      for (size_t scope = 0; scope < scopes.size(); ++scope) {
        if (absl::c_any_of(
              scopes[scope].joined, [&](const duckdb::Identifier* name) {
                return *name == column && unqualified(scope, column);
              })) {
          return true;
        }
        for (const auto* reference : scopes[scope].columns) {
          const auto& parts = reference->ColumnNames();
          if (parts.back() == column &&
              (parts.size() < 2 ? unqualified(scope, column)
                                : qualified(scope, parts[parts.size() - 2]))) {
            return true;
          }
        }
      }
      return false;
    };
    bool any = false;
    const auto depend = [&](int32_t attnum) {
      any = true;
      Depend(kPgRewriteTable, view.rule_oid, 0, kPgClassTable, relation.oid,
             attnum, 'n');
    };
    if (relation.type == duckdb::CatalogType::TABLE_ENTRY) {
      for (const auto& column :
           relation.Cast<duckdb::TableCatalogEntry>().GetColumns().Logical()) {
        if (referenced(column.Name())) {
          depend(Attnum(column));
        }
      }
    } else if (auto& target = relation.Cast<duckdb::ViewCatalogEntry>();
               const auto columns = ViewColumns(Context(), target)) {
      for (size_t i = 0; i < columns->types.size(); ++i) {
        if (referenced(columns->names[i])) {
          depend(static_cast<int32_t>(i + 1));
        }
      }
    }
    if (!any) {
      Depend(kPgRewriteTable, view.rule_oid, 0, kPgClassTable, relation.oid, 0,
             'n');
    }
  }

  template<typename R>
  void Columns(duckdb::idx_t constraint, const duckdb::TableCatalogEntry& table,
               const R& attnums, char deptype) {
    for (const auto attnum : attnums) {
      Depend(kPgConstraintTable, constraint, 0, kPgClassTable, table.oid,
             attnum, deptype);
    }
  }

  void Constraint(const duckdb::TableCatalogEntry& table,
                  const duckdb::Constraint& constraint) {
    using enum duckdb::ConstraintType;
    switch (constraint.type) {
      case FOREIGN_KEY:
        ForeignKey(table, constraint.Cast<duckdb::ForeignKeyConstraint>());
        return;
      case UNIQUE: {
        const auto& unique = constraint.Cast<duckdb::UniqueConstraint>();
        if (Allows<"deptype">('a')) {
          Columns(constraint.oid, table, KeyAttnums(table.GetColumns(), unique),
                  'a');
        }
        Depend(kPgClassTable, unique.index_oid, 0, kPgConstraintTable,
               constraint.oid, 0, 'i');
        return;
      }
      case CHECK: {
        if (!Allows<"deptype">('a') && !Allows<"deptype">('n')) {
          return;
        }
        const auto attnums = ExpressionAttnums(
          table, *constraint.Cast<duckdb::CheckConstraint>().expression);
        if (attnums.empty()) {
          Depend(kPgConstraintTable, constraint.oid, 0, kPgClassTable,
                 table.oid, 0, 'a');
        }
        Columns(constraint.oid, table, attnums, 'a');
        Columns(constraint.oid, table, attnums, 'n');
        return;
      }
      case NOT_NULL:
        Depend(kPgConstraintTable, constraint.oid, 0, kPgClassTable, table.oid,
               Attnum(table.GetColumn(
                 constraint.Cast<duckdb::NotNullConstraint>().index)),
               'a');
        return;
      case INVALID:
        return;
    }
  }

  void ForeignKey(const duckdb::TableCatalogEntry& table,
                  const duckdb::ForeignKeyConstraint& fk) {
    if (Allows<"deptype">('a')) {
      Columns(fk.oid, table, Attnums(table.GetColumns(), fk.info.fk_keys), 'a');
    }
    if (!Allows<"deptype">('n')) {
      return;
    }
    const auto& target = ReferencedTable(Transaction(), table, fk);
    if (!Shows(target)) {
      return;
    }
    const auto referenced = Attnums(target.GetColumns(), fk.info.pk_keys);
    if (const auto* key = ReferencedKey(target, referenced)) {
      Depend(kPgConstraintTable, fk.oid, 0, kPgClassTable, key->index_oid, 0,
             'n');
    }
    Columns(fk.oid, target, referenced, 'n');
  }

  void Attrdef(const duckdb::TableCatalogEntry& table,
               const duckdb::ColumnDefinition& column) {
    if (!column.Generated()) {
      Depend(kPgAttrdefTable, column.CatalogOid(), 0, kPgClassTable, table.oid,
             Attnum(column), 'a');
      return;
    }
    Depend(kPgAttrdefTable, column.CatalogOid(), 0, kPgClassTable, table.oid,
           Attnum(column), 'i');
    if (!Allows<"deptype">('n')) {
      return;
    }
    for (const auto attnum :
         ExpressionAttnums(table, column.GeneratedExpression())) {
      Depend(kPgAttrdefTable, column.CatalogOid(), 0, kPgClassTable, table.oid,
             attnum, 'n');
    }
  }

  void ColumnTypes(const duckdb::TableCatalogEntry& table,
                   const duckdb::CatalogEntry& type) {
    if (!Shows(type)) {
      return;
    }
    for (const auto& column : table.GetColumns().Logical()) {
      const auto oid = irs::pg::CatalogTypeOid(column.Type());
      if (oid == type.oid || oid == TypeArrayOid(type.oid)) {
        Depend(kPgClassTable, table.oid, Attnum(column), kPgTypeTable, oid, 0,
               'n');
      }
    }
  }

  void Sequence(const duckdb::TableCatalogEntry& table,
                const duckdb::CatalogEntry& sequence) {
    if (!Shows(sequence)) {
      return;
    }
    for (const auto& column : table.GetColumns().Logical()) {
      if ((HasDefault(column) || column.Generated()) && HasAttrdef(column) &&
          NamesSequence(DefaultExpression(column), sequence.name)) {
        Depend(kPgAttrdefTable, column.CatalogOid(), 0, kPgClassTable,
               sequence.oid, 0, 'n');
      }
    }
  }
};

}  // namespace

SystemTable gPgDepend = SystemTableOf<PgDepend>();

}  // namespace sdb::pg
