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

#include "server/catalog/definition/place_script.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <cstddef>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/sequence.hpp"
#include "server/parser/info/alter_role.hpp"

namespace sdb::catalog {
namespace {

constexpr NameSet kInSchema[] = {
  NameSet::Types,        NameSet::Relations, NameSet::Functions,
  NameSet::Dictionaries, NameSet::Jobs,
};

constexpr Kind kOutside[] = {
  Kind::Role,
  Kind::Tablespace,
  Kind::Secret,
  Kind::Server,
};

std::vector<const Object*> ObjectsOf(
  const CatalogView& view, Oid place,
  absl::FunctionRef<bool(const Object&)> wanted) {
  std::vector<const Object*> objects;
  const auto add = [&](std::string_view, const ObjectPtr& object) {
    if (wanted(*object)) {
      objects.push_back(object.get());
    }
  };
  const auto add_schema = [&](std::string_view, const ObjectPtr& schema) {
    const auto before = objects.size();
    objects.push_back(schema.get());
    for (const auto set : kInSchema) {
      const auto first = objects.size();
      view.ForEachIn(schema->header.oid, set, add);
      const auto last = objects.size();
      for (auto i = first; set == NameSet::Relations && i < last; ++i) {
        view.ForEachIn(objects[i]->header.oid, NameSet::Triggers, add);
      }
    }
    if (objects.size() == before + 1 && !wanted(*schema)) {
      objects.pop_back();
    }
  };
  const auto& home = view.Find(place);
  if (home->header.kind == Kind::Schema) {
    add_schema(home->header.name, home);
  } else {
    view.ForEachIn(place, NameSet::Schemas, add_schema);
    view.ForEachIn(place, NameSet::Subscriptions, add);
  }
  return objects;
}

bool IsMadeLater(const Object& object, Oid used) {
  if (const auto* sequence = object.If<SequenceDefinition>()) {
    return used == sequence->table;
  }
  const auto* table = object.If<TableDefinition>();
  return table &&
         absl::c_any_of(table->constraints, [&](const Constraint& constraint) {
           return constraint.type == Constraint::Type::Foreign &&
                  constraint.referenced_table == used;
         });
}

bool IsText(const Object& object) {
  const auto* function = object.If<FunctionDefinition>();
  return function && std::holds_alternative<std::string>(function->body);
}

bool BindsTexts(const Object& object) {
  switch (object.header.kind) {
    case Kind::View:
    case Kind::PropertyGraph:
    case Kind::Index:
    case Kind::Trigger:
    case Kind::Job:
      return true;
    case Kind::Function:
      return !IsText(object);
    default:
      return false;
  }
}

class Needs final {
 public:
  Needs(const CatalogView& view,
        absl::FunctionRef<std::vector<Oid>(const Object&)> uses_of_text)
    : _view{view}, _uses_of_text{uses_of_text} {}

  std::vector<Oid> Of(const Object& object) {
    std::vector<Oid> needs;
    const auto add = [&](Oid referenced) -> const Object* {
      const auto& used = _view.Holding(referenced);
      if (!used || IsMadeLater(object, used->header.oid)) {
        return nullptr;
      }
      needs.push_back(used->header.oid);
      return used.get();
    };
    for (const auto& use : UsesOf(object)) {
      const auto* used = add(use.referenced);
      if (used && IsText(*used)) {
        absl::c_for_each(InText(*used), add);
      }
    }
    return needs;
  }

 private:
  const std::vector<Oid>& InText(const Object& function) {
    const auto [it, is_new] = _in_text.try_emplace(function.header.oid);
    if (is_new) {
      it->second = _uses_of_text(function);
    }
    return it->second;
  }

  const CatalogView& _view;
  absl::FunctionRef<std::vector<Oid>(const Object&)> _uses_of_text;
  irs::containers::FlatHashMap<Oid, std::vector<Oid>> _in_text;
};

std::vector<const Object*> InOrderOfUse(Needs& needs,
                                        std::vector<const Object*> objects) {
  const auto place = [](const Object& object) {
    const auto& header = object.header;
    return std::tuple{header.kind != Kind::Schema, !IsText(object),
                      BindsTexts(object), header.oid};
  };
  absl::c_sort(objects, [&](const Object* a, const Object* b) {
    return place(*a) < place(*b);
  });
  irs::containers::FlatHashMap<Oid, const Object*> left;
  left.reserve(objects.size());
  for (const auto* object : objects) {
    left.emplace(object->header.oid, object);
  }

  struct Visited {
    const Object* object;
    std::vector<Oid> needs;
    size_t next = 0;
  };
  std::vector<const Object*> ordered;
  ordered.reserve(objects.size());
  std::vector<Visited> stack;
  const auto visit = [&](Oid oid) {
    if (const auto it = left.find(oid); it != left.end()) {
      stack.push_back({it->second, needs.Of(*it->second)});
      left.erase(it);
    }
  };
  for (const auto* object : objects) {
    visit(object->header.oid);
    while (!stack.empty()) {
      auto& top = stack.back();
      if (top.next == top.needs.size()) {
        ordered.push_back(top.object);
        stack.pop_back();
      } else {
        visit(top.needs[top.next++]);
      }
    }
  }
  return ordered;
}

std::vector<const Object*> NeededBy(const CatalogView& view,
                                    std::span<const Object* const> objects) {
  irs::containers::FlatHashSet<Oid> seen;
  std::vector<const Object*> needed;
  const auto add = [&](const Object& object) {
    const Object defined{
      .header = {.oid = object.header.oid, .kind = object.header.kind},
      .definition = object.definition,
    };
    for (const auto& use : UsesOf(defined)) {
      const auto& used = view.Holding(use.referenced);
      if (used && absl::c_linear_search(kOutside, used->header.kind) &&
          seen.insert(used->header.oid).second) {
        needed.push_back(used.get());
      }
    }
  };
  for (const auto* object : objects) {
    add(*object);
  }
  for (size_t i = 0; i < needed.size(); ++i) {
    add(*needed[i]);
  }
  absl::c_sort(needed, [](const Object* a, const Object* b) {
    return std::tie(a->header.kind, a->header.name) <
           std::tie(b->header.kind, b->header.name);
  });
  return needed;
}

bool NeedsRows(const CatalogView& view, Needs& needs, const Object& object,
               const irs::containers::FlatHashSet<Oid>& late) {
  const auto& header = object.header;
  if (header.kind == Kind::Index &&
      view.Get(header.parent).header.kind == Kind::View) {
    return true;
  }
  return !late.empty() && header.kind != Kind::Table &&
         absl::c_any_of(needs.Of(object),
                        [&](Oid needed) { return late.contains(needed); });
}

bool DividesIntegers(const Object& object) {
  if (const auto* function = object.If<FunctionDefinition>()) {
    return function->integer_division;
  }
  const auto* job = object.If<JobDefinition>();
  return job && job->integer_division;
}

void AddStatements(std::string& script, const Object& object,
                   std::string_view statements) {
  if (statements.empty() || !DividesIntegers(object)) {
    absl::StrAppend(&script, statements);
    return;
  }
  absl::StrAppend(&script, "SET integer_division = true;\n", statements,
                  "SET integer_division = false;\n");
}

std::string SetPath(std::string path) {
  const duckdb::SettingChange change{"search_path", std::move(path)};
  return absl::StrCat(change.ToString(), ";\n");
}

}  // namespace

PlaceScript ScriptOf(
  const Printer& printer, const SearchPath& path, Oid place,
  absl::FunctionRef<bool(const Object&)> wanted,
  absl::FunctionRef<std::vector<Oid>(const Object&)> uses_of_text) {
  const auto& view = printer.View();
  Needs needs{view, uses_of_text};
  const auto objects = InOrderOfUse(needs, ObjectsOf(view, place, wanted));
  const auto set_path = SetPath(ToString(path));
  PlaceScript script{
    .head = absl::StrCat(set_path, "SET check_function_bodies = false;\n",
                         "SET integer_division = false;\n"),
  };
  for (const auto* object : NeededBy(view, objects)) {
    absl::StrAppend(
      &script.before_rows, script.before_rows.empty() ? "-- Needs:\n" : "",
      "-- ", absl::StrReplaceAll(printer.Create(*object), {{"\n", "\n-- "}}),
      ";\n");
  }
  irs::containers::FlatHashSet<Oid> late;
  for (const auto* object : objects) {
    const auto& header = object->header;
    if (header.kind == Kind::Schema) {
      if (header.oid != place && header.name != kPublicSchema) {
        absl::StrAppend(&script.before_rows, "CREATE SCHEMA IF NOT EXISTS ",
                        printer.Name(*object), ";\n");
      }
    } else if (const auto text = printer.Create(*object, Script::BeforeRows);
               !text.empty()) {
      const bool is_late = NeedsRows(view, needs, *object, late);
      if (is_late) {
        late.insert(header.oid);
      }
      AddStatements(is_late ? script.after_rows : script.before_rows, *object,
                    absl::StrCat(text, ";\n"));
    }
    if (header.oid != place) {
      auto statements = printer.AfterRows(*object);
      if (const auto* job = object->If<JobDefinition>();
          job && std::holds_alternative<std::string>(job->work)) {
        statements =
          absl::StrCat(SetPath(job->search_path), statements, set_path);
      }
      AddStatements(script.after_rows, *object, statements);
      absl::StrAppend(&script.after_rows, printer.Comments(*object));
    }
    if (header.kind == Kind::Table) {
      script.tables.push_back(object);
    } else if (const auto* sequence = object->If<SequenceDefinition>()) {
      const auto value = object->RunningAs<Counter>().Value();
      if (value.called || value.last != sequence->start) {
        absl::StrAppend(&script.after_rows, "SELECT setval(",
                        duckdb::SQLString::ToString(printer.Name(*object)),
                        ", ", value.last, value.called ? ", true" : ", false",
                        ");\n");
      }
    }
  }
  return script;
}

}  // namespace sdb::catalog
