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

#include "server/catalog/statement/drop.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <compare>
#include <memory>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/describe.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kMaxReported = 100;

struct Order {
  Oid object = 0;
  int32_t kind = 0;
  int64_t position = 0;

  auto operator<=>(const Order&) const = default;
};

struct Dependent {
  Dropped what;
  bool goes_along = false;
  Order order;
};

struct DroppedKey {
  bool operator==(const DroppedKey&) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const DroppedKey& key) {
    return H::combine(std::move(state), key.object, key.part, key.default_only);
  }

  Oid object = 0;
  Oid part = 0;
  bool default_only = false;
};

DroppedKey KeyOf(const Dropped& what) {
  return {what.object->header.oid, what.part, what.default_only};
}

Order OrderOf(const Dropped& what) {
  const auto oid = what.object->header.oid;
  const auto* table = what.object->If<TableDefinition>();
  if (what.part == 0 || !table) {
    return {oid, 0, what.part};
  }
  const auto position = [&](const auto& parts) {
    return absl::c_find_if(
             parts, [&](const auto& part) { return part.oid == what.part; }) -
           parts.begin();
  };
  const auto column = position(table->columns);
  if (static_cast<size_t>(column) != table->columns.size()) {
    return what.default_only ? Order{oid, 2, column} : Order{oid, 1, -column};
  }
  return {oid, 3, position(table->constraints)};
}

template<typename Each>
void ForEachProvider(const PropertyGraphDefinition& graph, Oid part,
                     const Each& each) {
  if (!PartWith(graph.properties, part)) {
    each(part);
    return;
  }
  for (const auto& element : graph.elements) {
    for (const auto& label : element.labels) {
      for (const auto& provided : label.properties) {
        if (provided.property == part) {
          each(provided.oid);
        }
      }
    }
  }
}

struct GraphCut {
  struct Detached {
    Oid part = 0;
    Oid on = 0;
  };

  std::shared_ptr<PropertyGraphDefinition> after;
  std::vector<Oid> along;
  std::vector<Detached> detached;
};

GraphCut Cut(const PropertyGraphDefinition& before,
             const irs::containers::FlatHashSet<Oid>& gone) {
  GraphCut cut{std::make_shared<PropertyGraphDefinition>(before)};
  auto& graph = *cut.after;
  const auto lose = [&](Oid part) {
    if (!gone.contains(part)) {
      cut.along.push_back(part);
    }
  };
  const auto lose_label = [&](const GraphElementLabel& label) {
    lose(label.oid);
    for (const auto& property : label.properties) {
      lose(property.oid);
    }
  };
  std::erase_if(graph.elements, [&](const GraphElement& element) {
    if (!gone.contains(element.oid)) {
      const auto vertex = !element.edge ? 0
                          : gone.contains(element.source.element)
                            ? element.source.element
                          : gone.contains(element.destination.element)
                            ? element.destination.element
                            : 0;
      if (vertex == 0) {
        return false;
      }
      cut.detached.emplace_back(element.oid, vertex);
    }
    absl::c_for_each(element.labels, lose_label);
    return true;
  });
  irs::containers::FlatHashMap<std::pair<Oid, Oid>, Oid> lost;
  for (const auto& element : graph.elements) {
    for (const auto& label : element.labels) {
      if (gone.contains(label.oid)) {
        continue;
      }
      for (const auto& property : label.properties) {
        if (gone.contains(property.oid)) {
          lost.try_emplace(std::pair{label.label, property.property},
                           property.oid);
        }
      }
    }
  }
  irs::containers::FlatHashSet<Oid> used;
  for (auto& element : graph.elements) {
    std::erase_if(element.labels, [&](GraphElementLabel& label) {
      if (gone.contains(label.oid)) {
        lose_label(label);
        return true;
      }
      std::erase_if(label.properties, [&](const GraphLabelProperty& property) {
        if (gone.contains(property.oid)) {
          return true;
        }
        const auto on = lost.find(std::pair{label.label, property.property});
        if (on == lost.end()) {
          return false;
        }
        cut.detached.emplace_back(property.oid, on->second);
        return true;
      });
      used.insert(label.label);
      for (const auto& property : label.properties) {
        used.insert(property.property);
      }
      return false;
    });
  }
  const auto unused = [&](const auto& part) {
    if (used.contains(part.oid)) {
      return false;
    }
    lose(part.oid);
    return true;
  };
  std::erase_if(graph.labels, unused);
  std::erase_if(graph.properties, unused);
  return cut;
}

bool GoesAlong(const Object& referring, const Dropped& subject) {
  const auto oid = subject.object->header.oid;
  switch (referring.header.kind) {
    case Kind::Index:
      return referring.header.parent == oid || subject.part != 0;
    case Kind::Trigger:
      return referring.header.parent == oid && subject.part == 0;
    case Kind::Sequence: {
      const auto& sequence = referring.As<SequenceDefinition>();
      return sequence.table == oid &&
             (subject.part == 0 || sequence.column == subject.part);
    }
    case Kind::Job: {
      const auto* index = std::get_if<Oid>(&referring.As<JobDefinition>().work);
      return index && *index == oid;
    }
    case Kind::DefaultPrivileges:
    case Kind::Setting:
    case Kind::Membership:
      return true;
    default:
      return false;
  }
}

class Closure {
 public:
  Closure(const Change& change, std::span<const Dropped> targets,
          Oid replaced = 0)
    : _change{change}, _replaced{replaced} {
    for (const auto& target : targets) {
      if (target.object->header.kind == Kind::Database ||
          target.object->header.kind == Kind::Server) {
        _places.insert(target.object->header.oid);
      }
      Take(target);
    }
    for (const auto& target : targets) {
      Follow(target);
    }
    FollowGraphs();
    std::erase_if(cascades, [&](const Edge& edge) {
      const auto key = KeyOf(edge.what);
      return _along.contains(key) ||
             (key.part != 0 && (IsTaken({key.object}) || IsInTaken(edge.what)));
    });
  }

  struct Edge {
    Dropped what;
    Dropped on;
  };

  std::vector<Edge> cascades;
  std::vector<Dropped> taken;

  bool IsTaken(const DroppedKey& key) const { return _taken.contains(key); }

  const Dropped* SoleAlongObstacle() const {
    const auto& on = cascades.front().on;
    const auto key = KeyOf(on);
    const bool sole =
      on.object->If<PropertyGraphDefinition>() && _along.contains(key) &&
      absl::c_all_of(cascades,
                     [&](const Edge& edge) { return KeyOf(edge.on) == key; });
    return sole ? &on : nullptr;
  }

 private:
  bool IsInTaken(const Dropped& what) const {
    const auto* graph = what.object->If<PropertyGraphDefinition>();
    if (!graph) {
      return false;
    }
    const auto oid = what.object->header.oid;
    return absl::c_any_of(graph->elements, [&](const GraphElement& element) {
      return IsTaken({oid, element.oid}) &&
             absl::c_any_of(element.labels,
                            [&](const GraphElementLabel& label) {
                              return PartWith(label.properties, what.part);
                            });
    });
  }

  bool Take(const Dropped& what) {
    const auto key = KeyOf(what);
    if (IsTaken({key.object}) ||
        (key.default_only && IsTaken({key.object, key.part}))) {
      return false;
    }
    if (!_taken.insert(key).second) {
      return false;
    }
    taken.push_back(what);
    return true;
  }

  void Follow(const Dropped& subject) {
    if (subject.default_only) {
      return;
    }
    auto dependents = DependentsOf(subject);
    const auto& header = subject.object->header;
    if (header.kind == Kind::Tablespace && !dependents.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                      ERR_MSG("tablespace \"", header.name, "\" is not empty"));
    }
    for (auto& dependent : dependents) {
      if (dependent.goes_along) {
        _along.insert(KeyOf(dependent.what));
      }
      if (!Take(dependent.what)) {
        continue;
      }
      if (!dependent.goes_along) {
        cascades.emplace_back(dependent.what, subject);
      }
      Follow(dependent.what);
    }
  }

  void FollowGraphs() {
    for (bool grew = true; grew;) {
      grew = false;
      absl::btree_map<
        Oid, std::pair<const Object*, irs::containers::FlatHashSet<Oid>>>
        graphs;
      for (const auto& what : taken) {
        const auto oid = what.object->header.oid;
        if (what.part != 0 && what.object->If<PropertyGraphDefinition>() &&
            !IsTaken({oid})) {
          auto& [object, gone] = graphs[oid];
          object = what.object;
          gone.insert(what.part);
        }
      }
      for (const auto& [_, graph] : graphs) {
        const auto& [object, gone] = graph;
        const auto cut = Cut(object->As<PropertyGraphDefinition>(), gone);
        for (const auto part : cut.along) {
          const Dropped along{object, part};
          if (Take(along)) {
            _along.insert(KeyOf(along));
            Follow(along);
            grew = true;
          }
        }
        for (const auto& [part, on] : cut.detached) {
          const Dropped detached{object, part};
          if (Take(detached)) {
            cascades.emplace_back(detached, Dropped{object, on});
            Follow(detached);
            grew = true;
          }
        }
      }
    }
  }

  std::vector<Dependent> DependentsOf(const Dropped& subject) const {
    std::vector<Dependent> dependents;
    const auto& header = subject.object->header;
    if (header.oid != _replaced) {
      AppendOwn(dependents, subject);
    }
    const auto of = subject.part ? subject.part : header.oid;
    const auto& after = _change.After();
    after.ForEachReference(of, [&](const ReferenceKey& key) {
      if (key.object == header.oid || key.object == _replaced) {
        return;
      }
      const auto& referring = after.Get(key.object);
      auto dependent = DependentOf(subject, referring, key.part);
      const auto* graph = referring.If<PropertyGraphDefinition>();
      if (!graph || dependent.goes_along || key.part == 0) {
        dependents.push_back(std::move(dependent));
        return;
      }
      ForEachProvider(*graph, key.part, [&](Oid part) {
        dependents.push_back({{&referring, part}});
      });
    });
    for (auto& dependent : dependents) {
      dependent.order = OrderOf(dependent.what);
    }
    absl::c_stable_sort(dependents, [](const Dependent& a, const Dependent& b) {
      return a.order < b.order;
    });
    return dependents;
  }

  Dependent DependentOf(const Dropped& subject, const Object& referring,
                        Oid part) const {
    const auto& view = _change.After();
    if (GoesAlong(referring, subject) ||
        (referring.header.kind == Kind::Index && part != 0) ||
        (!_places.empty() && _places.contains(view.PlaceOf(referring)))) {
      return {{&referring}, true};
    }
    const auto oid = subject.object->header.oid;
    if (const auto* table = referring.If<TableDefinition>();
        table && part != 0) {
      const auto* column = ColumnOf(*table, part);
      return {{&referring, part,
               column && column->content == Column::Content::Default &&
                 !Uses(view, column->type, oid)}};
    }
    if (const auto* type = referring.If<TypeDefinition>();
        type && type->domain && referring.header.parent != oid && part != 0) {
      return {{&referring, part}};
    }
    return {{&referring}};
  }

  void AppendOwn(std::vector<Dependent>& to, const Dropped& subject) const {
    const auto* table = subject.object->If<TableDefinition>();
    const auto* dropped =
      table && subject.part ? ColumnOf(*table, subject.part) : nullptr;
    if (!dropped) {
      if (table && subject.part != 0) {
        for (const auto& constraint : table->constraints) {
          if (constraint.referenced_key == subject.part) {
            to.push_back({{subject.object, constraint.oid}});
          }
        }
      }
      return;
    }
    if (absl::c_any_of(table->sort, [&](const SortKey& key) {
          return Reads(*key.expression, dropped->oid);
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
        ERR_MSG("cannot drop column \"", dropped->name,
                "\" because it is part of the sort key of relation \"",
                subject.object->header.name, "\""));
    }
    for (const auto& constraint : table->constraints) {
      if (absl::c_linear_search(constraint.columns, dropped->oid) ||
          (constraint.check && Reads(*constraint.check, dropped->oid))) {
        to.push_back({{subject.object, constraint.oid}, true});
      }
    }
    for (const auto& column : table->columns) {
      if (column.oid != dropped->oid && column.value &&
          Reads(*column.value, dropped->oid)) {
        to.push_back({{subject.object, column.oid}});
      }
    }
  }

  const Change& _change;
  Oid _replaced;
  irs::containers::FlatHashSet<Oid> _places;
  irs::containers::FlatHashSet<DroppedKey> _taken;
  irs::containers::FlatHashSet<DroppedKey> _along;
};

std::string DescribeDropped(const Lookup& names, const Dropped& what) {
  if (!what.default_only) {
    return Describe(names, *what.object, what.part);
  }
  return absl::StrCat(
    "default value for ",
    Describe(names, *what.object,
             what.part == what.object->header.oid ? 0 : what.part));
}

std::string DescribeNeeded(const Lookup& names, const Dropped& on) {
  if (const auto* table = on.object->If<TableDefinition>()) {
    const auto key =
      absl::c_find_if(table->constraints, [&](const Constraint& constraint) {
        return constraint.IsKey() && constraint.oid == on.part;
      });
    if (key != table->constraints.end()) {
      return Describe(names, *on.object, key->index);
    }
  }
  return DescribeDropped(names, on);
}

struct Report {
  std::vector<std::string> lines;
  size_t objects = 0;
};

template<typename OfEdge, typename OfHidden>
Report ReportOf(const Change& change, const Closure& closure,
                const OfEdge& of_edge, const OfHidden& of_hidden) {
  Observer observer{change.View(), change.Role()};
  irs::containers::FlatHashSet<Oid> hidden;
  Report report;
  report.lines.reserve(std::min(closure.cascades.size(), kMaxReported) + 2);
  for (const auto& edge : closure.cascades) {
    if (!observer.Sees(*edge.what.object)) {
      hidden.insert(edge.what.object->header.oid);
    } else if (++report.objects <= kMaxReported) {
      report.lines.push_back(of_edge(edge));
    }
  }
  if (!hidden.empty()) {
    report.lines.push_back(of_hidden(hidden.size()));
  }
  if (report.objects > kMaxReported) {
    report.lines.push_back(
      absl::StrCat("and ", OtherObjects(report.objects - kMaxReported)));
  }
  report.objects += hidden.size();
  return report;
}

std::string DescribeObstacles(const Change& change, const Closure& closure,
                              std::string_view subject) {
  const auto& names = change.Names();
  const auto report = ReportOf(
    change, closure,
    [&](const Closure::Edge& edge) {
      return absl::StrCat(DescribeDropped(names, edge.what), " depends on ",
                          DescribeNeeded(names, edge.on));
    },
    [&](size_t hidden) {
      return absl::StrCat(OtherObjects(hidden),
                          hidden == 1 ? " depends on " : " depend on ",
                          subject);
    });
  return absl::StrJoin(report.lines, "\n");
}

void NoticeCascade(Change& change, const Closure& closure) {
  constexpr std::string_view kCascades = "drop cascades to ";
  const auto [lines, objects] = ReportOf(
    change, closure,
    [&](const Closure::Edge& edge) {
      return absl::StrCat(kCascades,
                          DescribeDropped(change.Names(), edge.what));
    },
    [&](size_t hidden) {
      return absl::StrCat(kCascades, OtherObjects(hidden));
    });
  if (lines.size() == 1) {
    change.Notice(lines.front());
  } else if (!lines.empty()) {
    change.Notice(absl::StrCat(kCascades, OtherObjects(objects)),
                  absl::StrJoin(lines, "\n"));
  }
}

Object Without(Object object, std::span<const Dropped> dropped) {
  irs::containers::FlatHashSet<Oid> gone;
  irs::containers::FlatHashSet<Oid> without_default;
  for (const auto& what : dropped) {
    (what.default_only ? without_default : gone).insert(what.part);
  }
  if (const auto* before = object.If<TableDefinition>()) {
    auto table = std::make_shared<TableDefinition>(*before);
    std::erase_if(table->columns, [&](const Column& column) {
      return gone.contains(column.oid);
    });
    for (auto& column : table->columns) {
      if (without_default.contains(column.oid)) {
        column.value.reset();
        column.content = Column::Content::Plain;
      }
    }
    std::erase_if(table->constraints, [&](const Constraint& constraint) {
      const bool drop = gone.contains(constraint.oid);
      if (drop) {
        gone.insert(constraint.index);
      }
      return drop;
    });
    object.definition = std::move(table);
  } else if (object.header.kind == Kind::Type) {
    auto type = std::make_shared<TypeDefinition>(object.As<TypeDefinition>());
    auto& domain = *type->domain;
    std::erase_if(domain.checks, [&](const DomainCheck& check) {
      return gone.contains(check.oid);
    });
    if (gone.contains(domain.not_null_oid)) {
      domain.not_null = false;
      domain.not_null_oid = 0;
      domain.not_null_name.clear();
    }
    if (without_default.contains(object.header.oid)) {
      domain.default_value.reset();
    }
    object.definition = std::move(type);
  } else {
    object.definition = Cut(object.As<PropertyGraphDefinition>(), gone).after;
  }
  std::erase_if(object.header.parts,
                [&](const Part& part) { return gone.contains(part.oid); });
  return object;
}

void Remove(Change& change, const Closure& closure, bool cascade) {
  irs::containers::FlatHashMap<Oid, std::vector<Dropped>> parts;
  for (const auto& dropped : closure.taken) {
    const auto oid = dropped.object->header.oid;
    if (dropped.part == 0) {
      change.Drop(oid);
    } else if (!closure.IsTaken({oid})) {
      parts[oid].push_back(dropped);
    }
  }
  for (const auto& [oid, dropped] : parts) {
    const auto& before = *change.Find(oid);
    if (before.header.kind == Kind::PropertyGraph) {
      change.BindReadersAgain(
        oid, DescribeDropped(change.Names(), dropped.front()), cascade);
    }
    auto after = Without(before, dropped);
    if (after.definition != before.definition ||
        after.header.parts.size() != before.header.parts.size()) {
      change.Put(std::move(after));
    }
  }
}

}  // namespace

std::shared_ptr<const PropertyGraphDefinition> WithoutGone(
  const CatalogView& view, const Object& graph) {
  auto definition =
    std::static_pointer_cast<const PropertyGraphDefinition>(graph.definition);
  if (!IsSession(graph.header.oid)) {
    return definition;
  }
  irs::containers::FlatHashSet<Oid> gone;
  for (const auto& use : UsesOf(graph)) {
    if (!view.Holding(use.referenced) && !view.HoldingColumn(use.referenced)) {
      ForEachProvider(*definition, use.part,
                      [&](Oid part) { gone.insert(part); });
    }
  }
  return gone.empty() ? definition : Cut(*definition, gone).after;
}

bool Uses(const CatalogView& view, const duckdb::LogicalType& type,
          Oid object) {
  return absl::c_any_of(UsesOf(type), [&](Oid used) {
    return used == object || view.VersionOf(used).ObjectOfPart(used) == object;
  });
}

void Drop(Change& change, std::span<const Dropped> targets, bool cascade) {
  const Closure closure{change, targets};
  const auto kind =
    targets.empty() ? Kind::None : targets.front().object->header.kind;
  if (cascade && kind != Kind::Secret) {
    NoticeCascade(change, closure);
  } else if (!closure.cascades.empty()) {
    const auto* along = closure.SoleAlongObstacle();
    const bool one = targets.size() == 1 || along;
    const auto subject =
      one ? DescribeDropped(change.Names(), along ? *along : targets.front())
          : std::string{"desired object(s)"};
    const auto hint = [&] -> std::string_view {
      switch (kind) {
        case Kind::Secret:
          return IsSession(targets.front().object->header.oid)
                   ? "Use CREATE OR REPLACE SECRET to change it, or ALTER "
                     "SERVER to use another one."
                   : "Use CREATE OR REPLACE PERSISTENT SECRET to change it, or "
                     "ALTER SERVER to use another one.";
        case Kind::Server:
          return "Use ALTER SERVER to change its options, or DROP ... CASCADE "
                 "to drop the dependent objects too.";
        default:
          return "Use DROP ... CASCADE to drop the dependent objects too.";
      }
    }();
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", subject, " because other objects depend on ",
              one ? "it" : "them"),
      ERR_DETAIL(DescribeObstacles(change, closure, one ? subject : "them")),
      ERR_HINT(hint));
  }
  Remove(change, closure, cascade);
}

void DropReplaced(Change& change, const Object& replaced,
                  std::span<const Dropped> targets) {
  const Closure closure{change, targets, replaced.header.oid};
  if (!closure.cascades.empty()) {
    const auto subject = Describe(change.Names(), replaced);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                    ERR_MSG("cannot replace ", subject,
                            " because other objects depend on it"),
                    ERR_DETAIL(DescribeObstacles(change, closure, subject)));
  }
  Remove(change, closure, false);
}

}  // namespace sdb::catalog
