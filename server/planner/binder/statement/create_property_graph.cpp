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

#include "server/parser/info/create_property_graph.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/catalog/version.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/info/alter_property_graph.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/remote/source.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Constraint;
using sdb::catalog::GraphElement;
using sdb::catalog::GraphElementLabel;
using sdb::catalog::GraphEndpoint;
using sdb::catalog::GraphLabel;
using sdb::catalog::GraphProperty;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::PropertyGraphDefinition;
using sdb::catalog::StoredExpression;
using sdb::catalog::TableDefinition;

namespace {

constexpr std::string_view kCreateGraph = "CREATE_PROPERTY_GRAPH";
constexpr std::string_view kAlterGraph = "ALTER_PROPERTY_GRAPH";

struct GraphColumn {
  Oid oid = 0;
  std::string_view name;
  const LogicalType* type = nullptr;
};

struct ElementTable {
  const Object* object = nullptr;
  std::vector<GraphColumn> columns;

  const GraphColumn* Find(std::string_view name) const {
    const auto it = absl::c_find_if(
      columns, [&](const GraphColumn& column) { return column.name == name; });
    return it == columns.end() ? nullptr : &*it;
  }

  const GraphColumn& Require(const Identifier& name) const {
    const auto* column = Find(name.GetIdentifierName());
    if (!column) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", name, "\" of relation \"",
                              object->header.name, "\" does not exist"));
    }
    return *column;
  }
};

struct DraftProperty {
  std::string name;
  StoredExpression expression;
  std::string text;
  LogicalType type;
  Oid oid = 0;
};

struct DraftLabel {
  std::string name;
  std::vector<DraftProperty> properties;
  Oid oid = 0;
};

struct DraftElement {
  GraphElement graph;
  ElementTable table;
  std::vector<DraftLabel> labels;
};

std::string_view KindWithArticle(bool edge) {
  return edge ? "an edge" : "a vertex";
}

ElementTable DescribeElementTable(const Object& object) {
  ElementTable table{.object = &object};
  sdb::catalog::ForEachColumn(object, [&](const auto& column) {
    table.columns.push_back(
      {.oid = column.oid, .name = column.name, .type = &column.type});
  });
  return table;
}

std::vector<Oid> ResolveKeyColumns(const ElementTable& table,
                                   std::span<const Identifier> names) {
  std::vector<Oid> columns;
  columns.reserve(names.size());
  for (const auto& name : names) {
    const auto oid = table.Require(name).oid;
    if (absl::c_linear_search(columns, oid)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("graph key columns list must not contain duplicates"));
    }
    columns.push_back(oid);
  }
  return columns;
}

std::vector<Oid> PrimaryKeyOf(const Object& object) {
  const auto* table = object.If<TableDefinition>();
  if (!table) {
    return {};
  }
  const auto it =
    absl::c_find_if(table->constraints, [](const Constraint& constraint) {
      return constraint.type == Constraint::Type::Primary;
    });
  return it == table->constraints.end() ? std::vector<Oid>{} : it->columns;
}

void RefuseWholeRow(const ParsedExpression& stored, const Object& relation) {
  const auto& header = relation.header;
  ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
    stored, [&](const ColumnRefExpression& reference) {
      if (reference.column == header.oid) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("whole-row reference to table \"", header.name,
                                "\" is not supported in property definition "
                                "expressions"));
      }
    });
}

std::string PropertyNameOf(const PropertyGraphProperty& property) {
  if (!property.name.empty()) {
    return property.name.GetIdentifierName();
  }
  if (property.expression->GetExpressionClass() !=
      ExpressionClass::COLUMN_REF) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("property name required"));
  }
  return downCast<ColumnRefExpression>(*property.expression)
    .GetColumnName()
    .GetIdentifierName();
}

template<typename Part>
class KeptParts {
 public:
  using Parts = std::vector<Part> PropertyGraphDefinition::*;

  KeptParts(PropertyGraphDefinition& after,
            const PropertyGraphDefinition* before, Parts parts)
    : _parts{after.*parts} {
    if (before) {
      _before.reserve((before->*parts).size());
      for (const auto& part : before->*parts) {
        _before.try_emplace(part.name, &part);
      }
    }
  }

  Oid OidOf(std::string_view name, const auto& make) {
    const auto [it, added] = _oids.try_emplace(name, 0);
    if (added) {
      const auto known = _before.find(name);
      it->second =
        _parts.emplace_back(known == _before.end() ? make() : *known->second)
          .oid;
    }
    return it->second;
  }

 private:
  std::vector<Part>& _parts;
  irs::containers::FlatHashMap<std::string_view, const Part*> _before;
  irs::containers::FlatHashMap<std::string_view, Oid> _oids;
};

class GraphDraft {
 public:
  GraphDraft(Binder& binder, const Object& graph, bool session)
    : _binder{binder},
      _graph{graph},
      _printer{binder.View(), binder.GetLookup().Scope().place},
      _change{binder.context, binder.GetRunScope().get()},
      _session{session} {}

  const Object* SessionObject() const { return _session_object; }
  std::vector<Oid> TakeDropped() { return std::move(_dropped); }

  void Load(const PropertyGraphDefinition& definition) {
    const auto labels = sdb::catalog::ByOid(definition.labels);
    const auto properties = sdb::catalog::ByOid(definition.properties);
    _before = &definition;
    for (const auto& stored : definition.elements) {
      auto& element = _elements.emplace_back(DraftElement{
        .graph = stored,
        .table = DescribeElementTable(_binder.View().Get(stored.table)),
      });
      element.graph.labels.clear();
      for (const auto& label : stored.labels) {
        auto& loaded = element.labels.emplace_back(DraftLabel{
          .name = labels.at(label.label)->name,
          .oid = label.oid,
        });
        for (const auto& property : label.properties) {
          const auto& known = *properties.at(property.property);
          loaded.properties.push_back({
            .name = known.name,
            .expression = property.expression,
            .text = _printer.Expression(*property.expression),
            .type = known.type,
            .oid = property.oid,
          });
        }
      }
    }
  }

  void Add(const PropertyGraphElement& parsed) {
    const ObjectName name{parsed.table};
    const auto found = FindTarget(_binder, {
                                             .type = ObjectType::Table,
                                             .any_relation = true,
                                             .name = name,
                                             .use = AclMode::Own,
                                           });
    if (found.server) {
      sdb::catalog::ThrowRemoteCannot(*found.server,
                                      "use tables as property graph elements");
    }
    const auto& object = *found.object;
    if (object.header.kind != Kind::Table && object.header.kind != Kind::View) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("\"", object.header.name, "\" is not a table or view"));
    }
    if (sdb::catalog::IsSession(object.header.oid) && !_session) {
      if (_before) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                        ERR_MSG("cannot add temporary element table to "
                                "non-temporary property graph"));
      }
      if (!_session_object) {
        _session_object = &object;
      }
    }
    const auto& alias = parsed.alias.GetIdentifierName();
    if (FindElement(alias)) {
      if (_before) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG("alias \"", alias, "\" already exists in property graph \"",
                  _graph.header.name, "\""));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_TABLE),
        ERR_MSG("alias \"", alias, "\" used more than once as element table"));
    }
    const bool edge = parsed.kind == PropertyGraphElementKind::EDGE;
    DraftElement element{
      .graph = {.oid = NewOid(),
                .alias = alias,
                .edge = edge,
                .table = object.header.oid},
      .table = DescribeElementTable(object),
    };
    ResolveKey(element, parsed);
    if (edge) {
      const auto& source = RequireVertex(element, parsed.source, "source");
      const auto& destination =
        RequireVertex(element, parsed.destination, "destination");
      ResolveEndpoint(element, element.graph.source, parsed.source, "SOURCE",
                      source);
      ResolveEndpoint(element, element.graph.destination, parsed.destination,
                      "DESTINATION", destination);
    }
    auto& added = _elements.emplace_back(std::move(element));
    AddLabels(added, parsed.labels);
  }

  void Alter(const AlterPropertyGraphInfo& info) {
    using enum AlterPropertyGraphAction;
    const bool edge = info.element_kind == PropertyGraphElementKind::EDGE;
    switch (info.action) {
      case ADD_ELEMENTS:
        for (const auto& element : info.elements) {
          Add(element);
        }
        return;
      case DROP_ELEMENTS:
        for (const auto& alias : info.names) {
          _dropped.push_back(RequireElement(alias, edge).graph.oid);
        }
        return;
      case ADD_LABELS:
        AddLabels(RequireElement(info.element, edge), info.labels);
        return;
      case DROP_LABEL: {
        auto& element = RequireElement(info.element, edge);
        _dropped.push_back(RequireLabel(element, info.label).oid);
        if (element.labels.size() == 1) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                          ERR_MSG("cannot drop the last label from element \"",
                                  info.element, "\""),
                          ERR_HINT("Every element must have at least one "
                                   "label."));
        }
        return;
      }
      case ADD_PROPERTIES: {
        auto& element = RequireElement(info.element, edge);
        auto& label = RequireLabel(element, info.label);
        for (const auto& property : info.properties) {
          const auto name = PropertyNameOf(property);
          if (absl::c_any_of(label.properties,
                             [&](const DraftProperty& existing) {
                               return existing.name == name;
                             })) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                            ERR_MSG("property \"", name, "\" already exists"));
          }
          label.properties.push_back(
            Bind(element.table, name, *property.expression));
        }
        return;
      }
      case DROP_PROPERTIES: {
        auto& element = RequireElement(info.element, edge);
        auto& label = RequireLabel(element, info.label);
        for (const auto& name : info.names) {
          const auto it = absl::c_find_if(label.properties,
                                          [&](const DraftProperty& property) {
                                            return property.name == name;
                                          });
          if (it != label.properties.end()) {
            _dropped.push_back(it->oid);
            label.properties.erase(it);
          } else {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
              ERR_MSG("property graph \"", _graph.header.name, "\" element \"",
                      info.element, "\" label \"", info.label,
                      "\" has no property \"", name, "\""));
          }
        }
        return;
      }
    }
  }

  std::shared_ptr<PropertyGraphDefinition> Build() {
    Validate();
    auto definition = std::make_shared<PropertyGraphDefinition>();
    KeptParts labels{*definition, _before, &PropertyGraphDefinition::labels};
    KeptParts properties{*definition, _before,
                         &PropertyGraphDefinition::properties};
    for (auto& element : _elements) {
      for (auto& label : element.labels) {
        GraphElementLabel stored{
          .oid = label.oid,
          .label = labels.OidOf(
            label.name,
            [&] { return GraphLabel{.oid = NewOid(), .name = label.name}; }),
        };
        for (auto& property : label.properties) {
          stored.properties.push_back({
            .oid = property.oid,
            .property = properties.OidOf(property.name,
                                         [&] {
                                           RequireUsage(_binder, property.type);
                                           return GraphProperty{
                                             .oid = NewOid(),
                                             .name = property.name,
                                             .type = property.type};
                                         }),
            .expression = std::move(property.expression),
          });
        }
        element.graph.labels.push_back(std::move(stored));
      }
      definition->elements.push_back(std::move(element.graph));
    }
    return definition;
  }

 private:
  Oid NewOid() const { return _change.NewOid(_session); }

  DraftElement* FindElement(std::string_view alias) {
    const auto it =
      absl::c_find_if(_elements, [&](const DraftElement& element) {
        return element.graph.alias == alias;
      });
    return it == _elements.end() ? nullptr : &*it;
  }

  DraftElement& RequireElement(const Identifier& alias, bool edge) {
    auto* element = FindElement(alias.GetIdentifierName());
    if (!element) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("property graph \"", _graph.header.name,
                              "\" has no element with alias \"", alias, "\""));
    }
    if (element->graph.edge != edge) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("element \"", alias, "\" of property graph \"",
                _graph.header.name, "\" is not ", KindWithArticle(edge)));
    }
    return *element;
  }

  DraftLabel& RequireLabel(DraftElement& element, const Identifier& name) {
    const auto it = absl::c_find_if(
      element.labels,
      [&](const DraftLabel& label) { return label.name == name; });
    if (it == element.labels.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("property graph \"", _graph.header.name, "\" element \"",
                element.graph.alias, "\" has no label \"", name, "\""));
    }
    return *it;
  }

  const DraftElement& RequireVertex(const DraftElement& edge,
                                    const PropertyGraphEndpoint& endpoint,
                                    std::string_view noun) {
    auto* vertex = FindElement(endpoint.vertex.GetIdentifierName());
    if (!vertex || vertex->graph.edge) {
      if (_before) {
        RequireElement(endpoint.vertex, false);
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG(noun, " vertex \"", endpoint.vertex, "\" of edge \"",
                edge.graph.alias, "\" does not exist"));
    }
    return *vertex;
  }

  void ResolveKey(DraftElement& element, const PropertyGraphElement& parsed) {
    if (!parsed.key.empty()) {
      element.graph.key = ResolveKeyColumns(element.table, parsed.key);
      return;
    }
    element.graph.key = PrimaryKeyOf(*element.table.object);
    if (element.graph.key.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("no key specified and no suitable primary key "
                              "exists for definition of element \"",
                              element.graph.alias, "\""));
    }
  }

  void ResolveEndpoint(const DraftElement& edge, GraphEndpoint& endpoint,
                       const PropertyGraphEndpoint& parsed,
                       std::string_view type, const DraftElement& vertex) {
    endpoint.element = vertex.graph.oid;
    if (!parsed.key.empty()) {
      if (parsed.key.size() != parsed.references.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG("mismatching number of columns in ", type,
                  " vertex definition of edge \"", edge.graph.alias, "\""));
      }
      endpoint.key = ResolveKeyColumns(edge.table, parsed.key);
      endpoint.references = ResolveKeyColumns(vertex.table, parsed.references);
    } else {
      InferEndpoint(edge, endpoint, type, vertex);
    }
    auto& casts = CastFunctionSet::Get();
    for (size_t i = 0; i != endpoint.key.size(); ++i) {
      const auto& key =
        *sdb::catalog::PartWith(edge.table.columns, endpoint.key[i])->type;
      const auto& reference =
        *sdb::catalog::PartWith(vertex.table.columns, endpoint.references[i])
           ->type;
      if (key != reference && casts.ImplicitCastCost(key, reference) < 0 &&
          casts.ImplicitCastCost(reference, key) < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("no equality operator exists for ", type,
                  " key comparison of edge \"", edge.graph.alias, "\""));
      }
    }
  }

  static void InferEndpoint(const DraftElement& edge, GraphEndpoint& endpoint,
                            std::string_view type, const DraftElement& vertex) {
    const Constraint* found = nullptr;
    if (const auto* table = edge.table.object->If<TableDefinition>()) {
      for (const auto& constraint : table->constraints) {
        if (constraint.type != Constraint::Type::Foreign ||
            constraint.referenced_table != vertex.graph.table) {
          continue;
        }
        if (found) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("more than one suitable foreign key exists "
                    "for ",
                    type, " key of edge \"", edge.graph.alias, "\""));
        }
        found = &constraint;
      }
    }
    if (!found) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("no ", type,
                              " key specified and no suitable foreign key "
                              "exists for definition of edge \"",
                              edge.graph.alias, "\""));
    }
    endpoint.key = found->columns;
    endpoint.references = found->referenced_columns;
  }

  void AddLabels(DraftElement& element,
                 std::span<const PropertyGraphLabel> labels) {
    for (const auto& parsed : labels) {
      auto name = parsed.name.empty() ? element.graph.alias
                                      : parsed.name.GetIdentifierName();
      if (absl::c_any_of(element.labels, [&](const DraftLabel& label) {
            return label.name == name;
          })) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                        ERR_MSG("label \"", name, "\" already exists"));
      }
      DraftLabel label{.name = std::move(name), .oid = NewOid()};
      if (parsed.all_columns) {
        for (const auto& column : element.table.columns) {
          label.properties.push_back(
            Bind(element.table, std::string{column.name},
                 ColumnRefExpression{Identifier{column.name}}));
        }
      } else {
        for (const auto& property : parsed.properties) {
          auto property_name = PropertyNameOf(property);
          if (absl::c_any_of(label.properties,
                             [&](const DraftProperty& existing) {
                               return existing.name == property_name;
                             })) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                            ERR_MSG("property \"", property_name,
                                    "\" specified more than once"));
          }
          label.properties.push_back(Bind(
            element.table, std::move(property_name), *property.expression));
        }
      }
      element.labels.push_back(std::move(label));
    }
  }

  DraftProperty Bind(const ElementTable& table, std::string name,
                     const ParsedExpression& parsed) {
    if (ExpressionBinder{_binder, _binder.context}.HasSetReturningFunction(
          parsed)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("set-returning functions are not allowed in "
                              "property definition expressions"));
    }
    const StoredIn in{
      .place = StoredPlace::PropertyExpression,
      .holder = _graph,
      .rows = table.object,
    };
    auto stored = StoreTree(_binder, in, parsed, _session_object);
    if (stored.types.front().id() == LogicalTypeId::SQLNULL) {
      stored = StoreTree(_binder, in,
                         CastExpression{LogicalType::VARCHAR, parsed.Copy()},
                         _session_object);
    }
    RefuseWholeRow(*stored.tree, *table.object);
    auto text = _printer.Expression(*stored.tree);
    return {
      .name = std::move(name),
      .expression = std::move(stored.tree),
      .text = std::move(text),
      .type = std::move(stored.types.front()),
      .oid = NewOid(),
    };
  }

  void Validate() const {
    irs::containers::FlatHashMap<std::string_view, const LogicalType*> types;
    if (_before) {
      for (const auto& property : _before->properties) {
        types.try_emplace(property.name, &property.type);
      }
    }
    for (const auto& element : _elements) {
      for (const auto& label : element.labels) {
        for (const auto& property : label.properties) {
          const auto [it, added] =
            types.try_emplace(property.name, &property.type);
          if (!added && *it->second != property.type) {
            const auto& names = _binder.GetLookup();
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_SYNTAX_ERROR),
              ERR_MSG("property \"", property.name, "\" data type mismatch: ",
                      sdb::catalog::TypeName(names, *it->second), " vs. ",
                      sdb::catalog::TypeName(names, property.type)),
              ERR_DETAIL("In a property graph, a property of the same name "
                         "has to have the same data type in each label."));
          }
        }
      }
    }
    for (const auto& element : _elements) {
      irs::containers::FlatHashMap<std::string_view, const DraftProperty*> seen;
      for (const auto& label : element.labels) {
        for (const auto& property : label.properties) {
          const auto [it, added] = seen.try_emplace(property.name, &property);
          if (added || it->second->text == property.text) {
            continue;
          }
          auto first = it->second->text;
          auto second = property.text;
          if (second < first) {
            std::swap(first, second);
          }
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("element \"", element.graph.alias, "\" property \"",
                    property.name, "\" expression mismatch: ", first, " vs. ",
                    second),
            ERR_DETAIL("In a property graph element, a property of the same "
                       "name has to have the same expression in each label."));
        }
      }
    }
    irs::containers::FlatHashMap<std::string_view,
                                 std::vector<std::string_view>>
      labels;
    for (const auto& element : _elements) {
      for (const auto& label : element.labels) {
        std::vector<std::string_view> names;
        names.reserve(label.properties.size());
        for (const auto& property : label.properties) {
          names.push_back(property.name);
        }
        absl::c_sort(names);
        const auto [it, added] =
          labels.try_emplace(label.name, std::move(names));
        if (added) {
          continue;
        }
        if (it->second.size() != names.size()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                          ERR_MSG("mismatching number of properties in "
                                  "definition of label \"",
                                  label.name, "\""));
        }
        if (it->second != names) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                          ERR_MSG("mismatching property names in definition "
                                  "of label \"",
                                  label.name, "\""));
        }
      }
    }
  }

  Binder& _binder;
  const Object& _graph;
  const sdb::catalog::Printer _printer;
  const Change _change;
  const bool _session;
  const PropertyGraphDefinition* _before = nullptr;
  const Object* _session_object = nullptr;
  std::vector<DraftElement> _elements;
  std::vector<Oid> _dropped;
};

NewObject MakeGraph(Binder& binder, const CreatePropertyGraphInfo& info,
                    NewPlace& place) {
  Change change{binder.context, binder.GetRunScope().get()};
  MakeTemporarySchema(change, place.in.schema);
  const bool session = place.in.temporary;
  Object graph{
    .header = NewHeader(change, Kind::PropertyGraph, change.NewOid(session),
                        place.in.schema, std::string{info.name.name}),
    .definition = std::make_shared<PropertyGraphDefinition>(),
  };
  GraphDraft draft{binder, graph, session};
  for (const auto& element : info.elements) {
    draft.Add(element);
  }
  graph.definition = draft.Build();
  place.session_object = draft.SessionObject();
  return {
    .object = std::move(graph),
    .on_conflict = info.on_conflict,
  };
}

}  // namespace

BoundStatement BindCreatePropertyGraph(Binder& binder,
                                       CreatePropertyGraphInfo& info) {
  auto place = WhereToCreate(binder, info);
  if (auto done = SendOrSkip(binder, kCreateGraph, info, place)) {
    return *std::move(done);
  }
  auto created = MakeIn(binder, place, "property graph", info.name.name,
                        [&] { return MakeGraph(binder, info, place); });
  created.notice = std::move(place.notice);
  return BindCreate(binder, kCreateGraph, std::move(created));
}

BoundStatement BindAlterPropertyGraph(Binder& binder,
                                      AlterPropertyGraphInfo& info) {
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kAlterGraph, found, info)) {
    return *std::move(elsewhere);
  }
  const auto& graph = *found.object;
  const auto oid = graph.header.oid;
  const bool session = sdb::catalog::IsSession(oid);
  const auto definition = sdb::catalog::WithoutGone(binder.View(), graph);
  GraphDraft draft{binder, graph, session};
  draft.Load(*definition);
  draft.Alter(info);
  if (const auto* used = draft.SessionObject(); used && !session) {
    ThrowUsesTemporary(
      binder, *used,
      absl::StrCat("property graph \"", graph.header.name, "\""));
  }
  std::shared_ptr<const PropertyGraphDefinition> after = draft.Build();
  return BindChange(
    binder, kAlterGraph,
    [oid, before = graph.definition, definition, after = std::move(after),
     dropped = draft.TakeDropped(), cascade = info.cascade](Change& change) {
      const auto& now = change.Get(oid);
      if (now.definition != before) {
        sdb::catalog::ThrowConcurrentUpdate(now.header.name);
      }
      if (!dropped.empty()) {
        const auto& kept = change.Put(now, definition);
        std::vector<sdb::catalog::Dropped> parts;
        parts.reserve(dropped.size());
        for (const auto part : dropped) {
          parts.push_back({.object = &kept, .part = part});
        }
        sdb::catalog::Drop(change, parts, cascade);
        return;
      }
      change.CheckReaders(change.Put(now, after));
    });
}

}  // namespace duckdb
