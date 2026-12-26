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

#include "catalog/statement/drop.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <compare>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/es_alias.hpp"
#include "catalog/references.hpp"
#include "catalog/rights.hpp"
#include "catalog/statement/describe.hpp"

namespace sdb::catalog {
namespace {

struct Dependent {
  Dropped what;
  bool goes_along = false;
};

struct DroppedKey {
  Oid object = 0;
  Oid part = 0;
  bool default_only = false;

  auto operator<=>(const DroppedKey&) const = default;
};

DroppedKey KeyOf(const Dropped& what) {
  return {what.object->header.oid, what.part, what.default_only};
}

struct Order {
  Oid object = 0;
  int32_t kind = 0;
  int64_t position = 0;

  auto operator<=>(const Order&) const = default;
};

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
  if (ColumnOf(*table, what.part)) {
    const auto column = position(table->columns);
    return what.default_only ? Order{oid, 2, column} : Order{oid, 1, -column};
  }
  return {oid, 3, position(table->constraints)};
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
    std::erase_if(aliases, [&](const Object* alias) {
      return IsTaken({alias->header.oid});
    });
    std::erase_if(cascades, [&](const Edge& edge) {
      const auto key = KeyOf(edge.what);
      return _along.contains(key) || (key.part != 0 && IsTaken({key.object}));
    });
  }

  struct Edge {
    Dropped what;
    Dropped on;
  };

  std::vector<Edge> cascades;
  std::vector<Dropped> taken;
  std::vector<const Object*> aliases;

  bool IsTaken(const DroppedKey& key) const { return _taken.contains(key); }

 private:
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

  static bool IsAliasOf(const Object& view, const Dropped& subject) {
    return subject.part == 0 && subject.object->header.kind == Kind::Table &&
           ReadEsAlias(view);
  }

  bool KeepsAlias(const Object& alias) {
    if (absl::c_all_of(*ReadEsAlias(alias), [&](const EsAliasMember& member) {
          return IsTaken({member.table});
        })) {
      return false;
    }
    if (!absl::c_linear_search(aliases, &alias)) {
      aliases.push_back(&alias);
    }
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
      if (IsAliasOf(*dependent.what.object, subject)) {
        if (KeepsAlias(*dependent.what.object)) {
          continue;
        }
        dependent.goes_along = true;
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

  std::vector<Dependent> DependentsOf(const Dropped& subject) const {
    std::vector<Dependent> dependents;
    const auto& header = subject.object->header;
    if (header.oid != _replaced) {
      AppendOwn(dependents, subject);
    }
    const auto of = subject.part ? subject.part : header.oid;
    _change.View().ForEachReference(of, [&](const ReferenceKey& key) {
      const auto* referring = _change.Find(key.object);
      if (referring && key.object != header.oid && key.object != _replaced) {
        dependents.push_back(DependentOf(subject, *referring, key.part));
      }
    });
    absl::c_stable_sort(dependents, [](const Dependent& a, const Dependent& b) {
      return OrderOf(a.what) < OrderOf(b.what);
    });
    return dependents;
  }

  Dependent DependentOf(const Dropped& subject, const Object& referring,
                        Oid part) const {
    const auto& view = _change.View();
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
  absl::btree_set<DroppedKey> _taken;
  absl::btree_set<DroppedKey> _along;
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

template<typename OfEdge, typename OfHidden>
std::vector<std::string> LinesOf(const Change& change, const Closure& closure,
                                 const OfEdge& of_edge,
                                 const OfHidden& of_hidden) {
  Observer observer{change.View(), change.Role()};
  irs::containers::FlatHashSet<Oid> hidden;
  std::vector<std::string> lines;
  lines.reserve(closure.cascades.size() + 1);
  for (const auto& edge : closure.cascades) {
    if (observer.Sees(*edge.what.object)) {
      lines.push_back(of_edge(edge));
    } else {
      hidden.insert(edge.what.object->header.oid);
    }
  }
  if (!hidden.empty()) {
    lines.push_back(of_hidden(hidden.size()));
  }
  return lines;
}

std::string DescribeObstacles(const Change& change, const Closure& closure,
                              std::string_view subject) {
  const auto& names = change.Names();
  return absl::StrJoin(
    LinesOf(
      change, closure,
      [&](const Closure::Edge& edge) {
        return absl::StrCat(DescribeDropped(names, edge.what), " depends on ",
                            DescribeNeeded(names, edge.on));
      },
      [&](size_t hidden) {
        return absl::StrCat(OtherObjects(hidden),
                            hidden == 1 ? " depends on " : " depend on ",
                            subject);
      }),
    "\n");
}

void NoticeCascade(Change& change, const Closure& closure) {
  constexpr std::string_view kCascades = "drop cascades to ";
  const auto lines = LinesOf(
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
    change.Notice(absl::StrCat(kCascades, OtherObjects(lines.size())),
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
  }
  std::erase_if(object.header.parts,
                [&](const Part& part) { return gone.contains(part.oid); });
  return object;
}

void Remove(Change& change, const Closure& closure) {
  for (const auto* alias : closure.aliases) {
    change.Put(*alias, WithoutTables(*alias, [&](Oid table) {
      return closure.IsTaken({table});
    }));
  }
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
    auto after = Without(before, dropped);
    if (after.definition != before.definition ||
        after.header.parts.size() != before.header.parts.size()) {
      change.Put(std::move(after));
    }
  }
}

}  // namespace

bool Reads(const duckdb::ParsedExpression& expression, Oid column) {
  return absl::c_binary_search(UsesOf(expression), column);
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
    const bool one = targets.size() == 1;
    const auto subject = one ? DescribeDropped(change.Names(), targets.front())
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
  Remove(change, closure);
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
  Remove(change, closure);
}

}  // namespace sdb::catalog
