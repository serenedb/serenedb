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

#include <span>
#include <vector>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/mapping.hpp"

using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr Kind kDependents[] = {
  Kind::Table,      Kind::View,    Kind::Index,
  Kind::Sequence,   Kind::Type,    Kind::Function,
  Kind::Dictionary, Kind::Trigger, Kind::PropertyGraph,
};

constexpr SystemIndex kIndexes[] = {
  {kPgDependSql["objid"], SystemLookup::Object},
  {kPgDependSql["refobjid"], SystemLookup::Dependents},
};

struct Address {
  duckdb::idx_t classid = 0;
  Oid objid = 0;
  int32_t objsubid = 0;
};

struct Dependency {
  Address dependent;
  Address referenced;
  char deptype = 'n';
};

class PgDepend final : public SystemTableScan<kPgDependSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 100000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kDependents,
    .indexes = kIndexes,
  }};

  static constexpr auto kDependency = Shape<kSql, const Dependency>(
    Col<"classid">([](const auto& row) { return row.dependent.classid; }),
    Col<"objid">([](const auto& row) { return row.dependent.objid; }),
    Col<"objsubid">([](const auto& row) { return row.dependent.objsubid; }),
    Col<"refclassid">([](const auto& row) { return row.referenced.classid; }),
    Col<"refobjid">([](const auto& row) { return row.referenced.objid; }),
    Col<"refobjsubid">([](const auto& row) { return row.referenced.objsubid; }),
    Col<"deptype">(&Dependency::deptype));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    const auto self = Namespace(object);
    RowType(object, table.row_type, table.array_type);
    int32_t attnum = 0;
    for (const auto& column : table.columns) {
      const Address place{self.classid, self.objid, ++attnum};
      ColumnType(place, column.type);
      if (!HasAttrdef(column)) {
        continue;
      }
      const Address attrdef{kPgAttrdefTable, column.oid};
      Depend(attrdef, place, column.IsGenerated() ? 'i' : 'a');
      if (Allows<"deptype">('n')) {
        if (!column.IsGenerated()) {
          ColumnType(attrdef, column.type);
        }
        References(attrdef, catalog::UsesOf(*column.value), 'n');
        for (const auto used : AttnumsIn(table, *column.value)) {
          Depend(attrdef, {self.classid, self.objid, used}, 'n');
        }
      }
    }
    for (const auto& constraint : table.constraints) {
      Constrain(self, table, constraint);
    }
  }

  void Row(const Object& object, const catalog::ViewDefinition& view) {
    const auto self = Namespace(object);
    const Address rule{kPgRewriteTable, view.rule};
    Depend(rule, self, 'i');
    RowType(object, view.row_type, view.array_type);
    if (Allows<"deptype">('n')) {
      int32_t attnum = 0;
      for (const auto& column : view.columns) {
        ColumnType({self.classid, self.objid, ++attnum}, column.type);
      }
      References(rule, catalog::UsesOf(*view.query), 'n');
    }
  }

  void Row(const Object& object, const catalog::FunctionDefinition&) {
    UsedBy(Namespace(object), object);
  }

  void Row(const Object& object, const catalog::DictionaryDefinition&) {
    UsedBy(Namespace(object), object);
  }

  void Row(const Object& object, const catalog::IndexDefinition& index) {
    const auto self = AddressOf(object);
    const auto relation = object.header.parent;
    std::vector<Oid> own;
    std::vector<Oid> others;
    for (const auto& use : catalog::UsesOf(object)) {
      if (use.referenced == relation || use.part != 0) {
        continue;
      }
      (IsColumn(use.referenced) ? own : others).push_back(use.referenced);
    }
    const auto& table = View().Get(relation);
    for (const auto column : own) {
      if (const auto attnum = AttnumOf(table, column)) {
        Depend(self, {kPgClassTable, relation, attnum}, 'a');
      }
    }
    if (absl::c_none_of(index.keys, [](const catalog::IndexKey& key) {
          return key.column != 0;
        })) {
      Depend(self, {kPgClassTable, relation, 0}, 'a');
    }
    References(self, others, 'n');
  }

  void Row(const Object& object, const catalog::SequenceDefinition& sequence) {
    const auto self = Namespace(object);
    if (sequence.table == 0 || !Allows<"deptype">('a')) {
      return;
    }
    const auto& table = View().Get(sequence.table);
    if (Sees(table)) {
      Depend(self,
             {kPgClassTable, sequence.table, AttnumOf(table, sequence.column)},
             'a');
    }
  }

  void Row(const Object& object, const catalog::TypeDefinition& type) {
    const auto self = Namespace(object);
    Depend({kPgTypeTable, type.array_type}, self, 'i');
    if (!type.domain) {
      if (IsComposite(object)) {
        Depend({kPgClassTable, self.objid}, self, 'i');
      }
      References(self, catalog::UsesOf(type.type), 'n');
      return;
    }
    const auto& domain = *type.domain;
    if (domain.not_null_oid != 0) {
      Depend({kPgConstraintTable, domain.not_null_oid}, self, 'a');
    }
    for (const auto& check : domain.checks) {
      const Address constraint{kPgConstraintTable, check.oid};
      Depend(constraint, self, 'a');
      References(constraint, catalog::UsesOf(*check.expression), 'n');
    }
    ColumnType(self, type.type);
    if (domain.default_value) {
      References(self, catalog::UsesOf(*domain.default_value), 'n');
    }
  }

  void Row(const Object& object, const catalog::TriggerDefinition& trigger) {
    const Address self{kPgTriggerTable, object.header.oid};
    const auto relation = object.header.parent;
    Depend(self, {kPgClassTable, relation, 0}, 'a');
    if (!Allows<"deptype">('n')) {
      return;
    }
    const auto& table = View().Get(relation);
    for (const auto column : trigger.columns) {
      Depend(self, {kPgClassTable, relation, AttnumOf(table, column)}, 'n');
    }
    References(self, catalog::UsesOf(*trigger.body), 'n');
  }

  void Row(const Object& object,
           const catalog::PropertyGraphDefinition& graph) {
    const auto self = Namespace(object);
    for (const auto& label : graph.labels) {
      Depend({kPgPropgraphLabelTable, label.oid}, self, 'a');
    }
    for (const auto& property : graph.properties) {
      const Address place{kPgPropgraphPropertyTable, property.oid};
      Depend(place, self, 'a');
      ColumnType(place, property.type);
    }
    for (const auto& element : graph.elements) {
      Element(self, graph, element);
    }
  }

 private:
  static Address AddressOf(const Object& object) {
    return {catalog::RightsOf(object.header.kind).pg_class, object.header.oid};
  }

  void Depend(Address dependent, Address referenced, char deptype) {
    Emit<kDependency>({dependent, referenced, deptype});
  }

  Address Namespace(const Object& object) {
    const auto self = AddressOf(object);
    Depend(self, {kPgNamespaceTable, object.header.parent}, 'n');
    return self;
  }

  void RowType(const Object& relation, Oid row_type, Oid array_type) {
    const Address type{kPgTypeTable, row_type};
    Depend(type, {kPgClassTable, relation.header.oid}, 'i');
    Depend({kPgTypeTable, array_type}, type, 'i');
  }

  void ColumnType(Address dependent, const duckdb::LogicalType& type) {
    if (!Allows<"deptype">('n')) {
      return;
    }
    const auto uses = catalog::UsesOf(type);
    if (uses.empty()) {
      return;
    }
    if (const auto oid = irs::pg::CatalogTypeOid(type);
        oid >= irs::pg::kMaxSystem && uses.size() == 1) {
      if (Sees(*View().Holding(uses.front()))) {
        Depend(dependent, {kPgTypeTable, oid}, 'n');
      }
      return;
    }
    References(dependent, uses, 'n');
  }

  bool IsColumn(Oid oid) const {
    return static_cast<bool>(View().HoldingColumn(oid));
  }

  void UsedBy(Address dependent, const Object& object) {
    if (!Allows<"deptype">('n')) {
      return;
    }
    std::vector<Oid> uses;
    for (const auto& use : catalog::UsesOf(object)) {
      if (use.referenced != object.header.parent &&
          use.referenced != object.header.oid) {
        uses.push_back(use.referenced);
      }
    }
    References(dependent, uses, 'n');
  }

  void References(Address dependent, std::span<const Oid> uses, char deptype) {
    for (const auto used : uses) {
      const auto& object = View().Holding(used);
      if (!object || !Sees(*object)) {
        continue;
      }
      if (used != object->header.oid) {
        const auto own = catalog::OwnTypesOf(*object);
        if (used == own.type || used == own.array) {
          Depend(dependent, {kPgTypeTable, used}, deptype);
        }
        continue;
      }
      const auto referenced = AddressOf(*object);
      switch (object->header.kind) {
        case Kind::Table:
        case Kind::View:
          Relation(dependent, *object, uses, deptype);
          break;
        case Kind::PropertyGraph:
          Graph(dependent, *object, uses, deptype);
          break;
        case Kind::Role:
        case Kind::Database:
        case Kind::Schema:
        case Kind::Tablespace:
          break;
        default:
          if (referenced.classid != 0) {
            Depend(dependent, referenced, deptype);
          }
          break;
      }
    }
  }

  void Relation(Address dependent, const Object& relation,
                std::span<const Oid> uses, char deptype) {
    auto referenced = AddressOf(relation);
    bool any = false;
    ForEachColumn(relation, [&](const auto& column) {
      ++referenced.objsubid;
      if (absl::c_binary_search(uses, column.oid)) {
        any = true;
        Depend(dependent, referenced, deptype);
      }
    });
    if (!any) {
      referenced.objsubid = 0;
      Depend(dependent, referenced, deptype);
    }
  }

  void Graph(Address dependent, const Object& object, std::span<const Oid> uses,
             char deptype) {
    Depend(dependent, AddressOf(object), deptype);
    const auto depend_on_used = [&](duckdb::idx_t classid, const auto& parts) {
      for (const auto& part : parts) {
        if (absl::c_binary_search(uses, part.oid)) {
          Depend(dependent, {classid, part.oid}, deptype);
        }
      }
    };
    const auto& graph = object.As<catalog::PropertyGraphDefinition>();
    depend_on_used(kPgPropgraphLabelTable, graph.labels);
    depend_on_used(kPgPropgraphPropertyTable, graph.properties);
  }

  void Constrain(Address table, const catalog::TableDefinition& definition,
                 const Constraint& constraint) {
    const Address self{kPgConstraintTable, constraint.oid};
    const auto on = [&](Address relation, const auto& attnums, char deptype) {
      for (const auto attnum : attnums) {
        Depend(self, {relation.classid, relation.objid, attnum}, deptype);
      }
    };
    if (constraint.type != Constraint::Type::Check) {
      on(table, _attnums.Of(definition, constraint.columns), 'a');
    }
    switch (constraint.type) {
      using enum Constraint::Type;
      case NotNull:
        break;
      case Unique:
      case Primary:
        Depend({kPgClassTable, constraint.index}, self, 'i');
        break;
      case Check: {
        const auto attnums = AttnumsIn(definition, *constraint.check);
        if (attnums.empty()) {
          Depend(self, table, 'a');
        }
        on(table, attnums, 'a');
        on(table, attnums, 'n');
        References(self, catalog::UsesOf(*constraint.check), 'n');
        break;
      }
      case Foreign: {
        const auto& target = View().Get(constraint.referenced_table);
        if (!Allows<"deptype">('n') || !Sees(target)) {
          break;
        }
        const auto& other = target.As<catalog::TableDefinition>();
        if (const auto* key =
              catalog::PartWith(other.constraints, constraint.referenced_key)) {
          Depend(self, {kPgClassTable, key->index}, 'n');
        }
        on(AddressOf(target), AttnumsOf(other, constraint.referenced_columns),
           'n');
        break;
      }
    }
  }

  const Object* Shown(Oid relation) {
    const auto& object = View().Find(relation);
    return object && Sees(*object) ? object.get() : nullptr;
  }

  void Columns(Address dependent, const Object* relation,
               std::span<const Oid> columns) {
    if (!relation) {
      return;
    }
    for (const auto column : columns) {
      if (const auto attnum = _attnums.Of(*relation, column)) {
        Depend(dependent, {kPgClassTable, relation->header.oid, attnum}, 'n');
      }
    }
  }

  void Element(Address graph, const catalog::PropertyGraphDefinition& owner,
               const catalog::GraphElement& element) {
    const Address self{kPgPropgraphElementTable, element.oid};
    Depend(self, graph, 'a');
    auto columns = element.key;
    std::vector<Oid> relations{element.table};
    std::vector<Oid> vertices;
    if (element.edge) {
      for (const auto* endpoint : {&element.source, &element.destination}) {
        columns.append_range(endpoint->key);
        columns.append_range(endpoint->references);
        relations.push_back(ElementOf(owner, endpoint->element).table);
        vertices.push_back(endpoint->element);
      }
    }
    absl::c_sort(columns);
    irs::containers::SortUnique(relations);
    irs::containers::SortUnique(vertices);
    for (const auto oid : relations) {
      if (const auto* relation = Shown(oid)) {
        Relation(self, *relation, columns, 'n');
      }
    }
    for (const auto vertex : vertices) {
      Depend(self, {kPgPropgraphElementTable, vertex}, 'n');
    }
    const auto* table = Shown(element.table);
    for (const auto& label : element.labels) {
      const Address place{kPgPropgraphElementLabelTable, label.oid};
      Depend(place, {kPgPropgraphLabelTable, label.label}, 'a');
      Depend(place, self, 'a');
      for (const auto& property : label.properties) {
        const Address used{kPgPropgraphLabelPropertyTable, property.oid};
        Depend(used, {kPgPropgraphPropertyTable, property.property}, 'a');
        Depend(used, place, 'a');
        const auto uses = catalog::UsesOf(*property.expression);
        Columns(used, table, uses);
        References(used, uses, 'n');
      }
    }
  }

  Attnums _attnums;
};

}  // namespace

constinit const SystemTable gPgDepend = SystemTableOf<PgDepend>();

}  // namespace sdb::pg
