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

#include "server/catalog/statement/change.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <exception>
#include <ranges>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition/dependents.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/function/type_constructor.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/graph_table_resolution.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"

namespace sdb::catalog {
namespace {

bool SameLayout(const TableDefinition& before, const TableDefinition& after) {
  const auto keys_of = [](const TableDefinition& table) {
    std::vector<Oid> keys;
    for (const auto& constraint : table.constraints) {
      if (constraint.IsKey() || constraint.type == Constraint::Type::Foreign) {
        keys.push_back(constraint.oid);
      }
    }
    return keys;
  };
  return keys_of(before) == keys_of(after) &&
         absl::c_equal(before.columns, after.columns,
                       [](const Column& a, const Column& b) {
                         return a.storage == b.storage && a.type == b.type &&
                                a.compression == b.compression &&
                                a.compression_level == b.compression_level;
                       });
}

std::shared_ptr<const TableDefinition> TableOf(const Object* object) {
  return object
           ? std::static_pointer_cast<const TableDefinition>(object->definition)
           : nullptr;
}

void AppendTypes(std::vector<Oid>& types, const Object& object) {
  if (const auto own = OwnTypesOf(object); own.type != 0) {
    types.push_back(own.type);
    types.push_back(own.array);
  }
}

bool HoldsOwnRows(const Object& object) {
  const auto own = OwnTypesOf(object).type;
  bool holds = false;
  if (own != 0) {
    ForEachColumn(object, [&](const auto& column) {
      holds |= HoldsType(column.type, own);
    });
  }
  return holds;
}

struct Field {
  Oid oid = 0;
  std::string_view name;
  const duckdb::LogicalType* type = nullptr;
};

std::vector<Field> FieldsOf(const Object& relation) {
  std::vector<Field> fields;
  ForEachColumn(relation, [&](const auto& column) {
    fields.emplace_back(column.oid, column.name, &column.type);
  });
  return fields;
}

bool IsBoundAgain(Kind kind) {
  return kind == Kind::View || kind == Kind::Function || kind == Kind::Trigger;
}

std::vector<Field> RetypedColumns(const Object& before, const Object& after) {
  std::vector<Field> retyped;
  const auto known = FieldsOf(before);
  for (const auto& field : FieldsOf(after)) {
    const auto it = absl::c_find_if(
      known, [&](const Field& other) { return other.oid == field.oid; });
    if (it != known.end() && !it->type->EqualsIncludingCollation(*field.type)) {
      retyped.push_back(field);
    }
  }
  return retyped;
}

enum class RowChange : uint8_t {
  None,
  Names,
  Columns,
  Types,
};

RowChange CompareRows(const Object& before, const Object& after) {
  auto how = RowChange::None;
  const auto known = FieldsOf(before);
  auto next = known.begin();
  for (const auto& field : FieldsOf(after)) {
    const auto it = std::find_if(next, known.end(), [&](const Field& other) {
      return other.oid == field.oid;
    });
    if (it != next || it == known.end()) {
      how = std::max(how, RowChange::Columns);
    }
    if (it == known.end()) {
      continue;
    }
    next = it + 1;
    if (!it->type->EqualsIncludingCollation(*field.type)) {
      how = RowChange::Types;
    } else if (it->name != field.name) {
      how = std::max(how, RowChange::Names);
    }
  }
  return next == known.end() ? how : std::max(how, RowChange::Columns);
}

std::vector<ObjectPtr> ReadersOf(const CatalogView& view, Oid graph) {
  std::vector<ObjectPtr> readers;
  view.ForEachReference(graph, [&](const ReferenceKey& key) {
    if (IsBoundAgain(key.kind)) {
      readers.push_back(view.Find(key.object));
    }
  });
  return readers;
}

void ResolveReader(duckdb::ClientContext& context, const Object& reader,
                   const Object& graph) {
  ForEachGraphTable(reader, [&](const duckdb::GraphTableRef& table) {
    if (table.reference.oid == graph.header.oid) {
      duckdb::ResolveGraphTable(context, table, graph);
    }
  });
}

void CheckProperty(duckdb::ClientContext& context, const Lookup& names,
                   const Object& object, Oid part) {
  const auto& view = ConnectionContext::Get(context).View();
  const auto graph = WithoutGone(view, object);
  for (const auto& element : graph->elements) {
    for (const auto& label : element.labels) {
      const auto* provided = PartWith(label.properties, part);
      if (!provided) {
        continue;
      }
      const auto& property = *PartWith(graph->properties, provided->property);
      const auto bound = duckdb::RowBinder::BindUnchecked(
        context, view.Get(element.table), *provided->expression,
        duckdb::LogicalType::ANY, duckdb::RowBinder::kProperty);
      const auto type = duckdb::WithoutRemoteName(bound->GetReturnType());
      if (!type.EqualsIncludingCollation(property.type)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("property \"", property.name, "\" is of type ",
                  TypeName(names, property.type),
                  " but its expression is of type ", TypeName(names, type)));
      }
    }
  }
}

}  // namespace

Oid Change::NewOid(bool session) const {
  return session ? ConnectionContext::Get(_context).Session().NextOid()
                 : Transactions::Get().NextOid();
}

const Object* Change::Find(Oid oid) const {
  const auto it = _changes.find(oid);
  if (it == _changes.end()) {
    return View().Find(oid).get();
  }
  const auto* put = std::get_if<catalog::Put>(&_operations[it->second.place]);
  return put ? put->object.get() : nullptr;
}

const Object& Change::Get(Oid oid) const {
  const auto* object = Find(oid);
  if (!object) {
    ThrowConcurrentUpdate();
  }
  return *object;
}

const CatalogView& Change::After() const {
  if (!_after) {
    _after.emplace(View().With(_operations));
  } else if (!_unseen.empty()) {
    *_after = _after->With(_unseen);
    _unseen.clear();
  }
  return *_after;
}

const Object& Change::PutNamed(Object object) {
  CheckNewNames(After(), object);
  return Put(std::move(object));
}

void Change::Begin(Object object) {
  CheckNewNames(After(), object);
  Add(std::move(object));
}

const Object& Change::Put(Object object) {
  const auto* before = Find(object.header.oid);
  if (before && before->definition == object.definition) {
    return Add(std::move(object));
  }
  if (HoldsOwnRows(object)) {
    ThrowMemberOfItself(_names, object);
  }
  const auto& put = Add(std::move(object));
  if (before) {
    const auto& header = put.header;
    const auto* graph =
      IsExpanded(header.kind)
        ? GraphLeadingToItself(After().VersionOf(header.oid), put)
        : nullptr;
    if (graph) {
      ThrowLeadsToItself(IsRelation(header.kind) ? put : *graph);
    }
    Follow(*before, put);
  }
  return put;
}

const Object& Change::Add(Object object) {
  const auto oid = object.header.oid;
  const auto& put =
    _objects.emplace_back(std::make_shared<const Object>(std::move(object)));
  Set(oid, catalog::Put{put});
  return *put;
}

void Change::AddUser(User user) {
  if (!absl::c_linear_search(_users, user)) {
    _users.push_back(user);
  }
}

void Change::Follow(const Object& before, const Object& after) {
  const auto how = CompareRows(before, after);
  if (how == RowChange::None) {
    return;
  }
  if (_refusal.empty()) {
    _refusal = absl::StrCat("cannot alter ", NounOf(after), " \"",
                            after.header.name, "\"");
  }
  if (how == RowChange::Types) {
    for (const auto& column : RetypedColumns(before, after)) {
      View().ForEachReference(column.oid, [&](const ReferenceKey& key) {
        if (IsBoundAgain(key.kind)) {
          AddUser({key.object});
        } else if (key.kind == Kind::PropertyGraph) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("cannot alter type of a column used by a property graph"),
            ERR_DETAIL(DescribeDefinition(_names, *Find(key.object), key.part),
                       " depends on column \"", column.name, "\""));
        } else if (key.kind == Kind::Index && after.header.kind == Kind::View) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG(_refusal, " because ",
                    DescribeDependent(_names, *Find(key.object)),
                    " stores the values of column \"", column.name,
                    "\" of view \"", after.header.name, "\""));
        }
      });
    }
  }
  FollowRow(after, how == RowChange::Types);
}

void Change::FollowRow(const Object& after, bool is_retyped) {
  const auto row = duckdb::TypeOf(after);
  const auto refuse = [&](std::string_view user) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(_refusal, " because ", user, " uses its row type"));
  };
  irs::containers::FlatHashSet<Oid> retyped{after.header.oid};
  std::vector<Oid> types;
  AppendTypes(types, after);
  for (size_t next = 0; next != types.size(); ++next) {
    const auto type = types[next];
    View().ForEachReference(type, [&](const ReferenceKey& key) {
      const auto* user = Find(key.object);
      if (!user || key.object == after.header.oid) {
        return;
      }
      if (const auto* table = user->If<TableDefinition>()) {
        const auto* column = ColumnOf(*table, key.part);
        if (column && HoldsType(column->type, row.Oid())) {
          refuse(_names.Sees(*user)
                   ? absl::StrCat("column \"", user->header.name, ".",
                                  column->name, "\"")
                   : OtherObjects(1));
        }
      } else if (key.kind == Kind::Index && key.part != 0) {
        refuse(DescribeDependent(_names, *user));
      } else if (retyped.insert(key.object).second) {
        if (auto definition = Retyped(*user, row)) {
          AppendTypes(
            types, Add({user->header, std::move(definition), user->running}));
        }
      }
      if (!absl::c_binary_search(UsesInTrees(*user), type)) {
        return;
      }
      if (IsBoundAgain(user->header.kind)) {
        AddUser({key.object});
      } else if (is_retyped) {
        refuse(DescribeDefinition(_names, *user, key.part));
      }
    });
  }
}

const Object& Change::Put(const Object& before, Header header) {
  return Put({std::move(header), before.definition, before.running});
}

const Object& Change::Put(const Object& before,
                          std::shared_ptr<const Definition> definition) {
  return Put({before.header, std::move(definition), before.running});
}

void Change::Drop(Oid oid) {
  using Dropping = struct catalog::Drop;
  Set(oid, Dropping{oid});
}

void Change::Set(Oid oid, Operation operation) {
  if (_after) {
    _unseen.push_back(operation);
  }
  const auto [it, added] =
    _changes.try_emplace(oid, View().Find(oid).get(), _operations.size());
  if (added) {
    _operations.push_back(std::move(operation));
  } else {
    _operations[it->second.place] = std::move(operation);
  }
}

void Change::Notice(std::string_view message, std::string_view detail,
                    std::string_view hint) {
  _notices.push_back(SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                                    ERR_MSG(message), ERR_DETAIL(detail),
                                    ERR_HINT(hint)));
}

void Change::Warn(int code, std::string_view message) {
  _notices.push_back(SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(message)));
}

void Change::BindUsersAgain(const Object& changed, std::string refusal) {
  _refusal = std::move(refusal);
  View().ForEachReference(changed.header.oid, [&](const ReferenceKey& key) {
    if (IsBoundAgain(key.kind)) {
      AddUser({key.object});
    } else if (key.kind == Kind::PropertyGraph) {
      AddUser({key.object, key.part});
    }
  });
}

void Change::BindReadersAgain(Oid graph, std::string lost, bool cascade) {
  _readers.emplace_back(graph, std::move(lost), cascade);
}

void Change::CheckReaders(const Object& graph) const {
  const auto refusal =
    absl::StrCat("cannot alter property graph \"", graph.header.name, "\"");
  for (const auto& reader : ReadersOf(View(), graph.header.oid)) {
    BindUser(_names, *reader, refusal,
             [&] { ResolveReader(_context, *reader, graph); });
  }
}

void Change::FollowReaders() {
  for (const auto& [oid, lost, cascade] : std::exchange(_readers, {})) {
    const auto graph = ConnectionContext::Get(_context).View().Find(oid);
    std::vector<ObjectPtr> broken;
    for (auto& reader :
         ReadersOf(ConnectionContext::Get(_context).View(), oid)) {
      try {
        ResolveReader(_context, *reader, *graph);
      } catch (const irs::SqlException&) {
        broken.push_back(std::move(reader));
      }
    }
    if (broken.empty()) {
      continue;
    }
    if (!cascade) {
      std::vector<std::string> lines;
      size_t hidden = 0;
      for (const auto& user : broken) {
        if (_names.Sees(*user)) {
          lines.push_back(
            absl::StrCat(Describe(_names, *user), " depends on ", lost));
        } else {
          ++hidden;
        }
      }
      if (hidden != 0) {
        lines.push_back(
          absl::StrCat(OtherObjects(hidden),
                       hidden == 1 ? " depends on " : " depend on ", lost));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("cannot drop ", lost, " because other objects depend on it"),
        ERR_DETAIL(absl::StrJoin(lines, "\n")),
        ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
    }
    for (const auto& user : broken) {
      const auto now =
        ConnectionContext::Get(_context).View().Find(user->header.oid);
      if (!now) {
        continue;
      }
      Change change{_context};
      change.Notice(
        absl::StrCat("drop cascades to ", DescribeDependent(_names, *now)));
      const Dropped dropped{now.get()};
      catalog::Drop(change, {&dropped, 1}, true);
      std::move(change).Apply();
    }
  }
}

void Change::Claim(const Object& relation,
                   std::shared_ptr<const TableDefinition> after) const {
  auto& transaction = ConnectionContext::Get(_context).Transaction();
  if (relation.running &&
      !transaction.HasClaim(relation.RunningAs<search::Store>())) {
    transaction.ClaimLayout(relation, {.table = std::move(after)});
  }
}

void Change::ClaimLayouts() const {
  for (const auto& [oid, change] : _changes) {
    const auto* before = change.before;
    if (!before) {
      continue;
    }
    const auto* after = Find(oid);
    if (const auto* table = before->If<TableDefinition>()) {
      if (!after || (after->definition != before->definition &&
                     !SameLayout(*table, after->As<TableDefinition>()))) {
        Claim(*before,
              absl::c_linear_search(_emptied, oid) ? nullptr : TableOf(after));
      }
    } else if (before->header.kind == Kind::Index && !after) {
      const auto parent = before->header.parent;
      const auto& relation = View().Get(parent);
      if (relation.header.kind == Kind::Table) {
        Claim(relation, TableOf(Find(parent)));
      } else {
        Claim(*before, nullptr);
      }
    }
  }
  const auto& now = ConnectionContext::Get(_context).View();
  if (&now == &View()) {
    return;
  }
  for (const auto& [oid, change] : _changes) {
    if (change.before && now.Find(oid).get() != change.before) {
      ThrowConcurrentUpdate(change.before->header.name);
    }
  }
}

void Change::FollowUsers() {
  for (size_t next = 0; next != _users.size(); ++next) {
    const auto [oid, part] = _users[next];
    const auto user = ConnectionContext::Get(_context).View().Find(oid);
    if (!user) {
      continue;
    }
    if (user->header.kind == Kind::PropertyGraph) {
      BindUser(
        _names, *user, _refusal,
        [&] { CheckProperty(_context, _names, *user, part); }, part);
      continue;
    }
    std::vector<duckdb::LogicalType> types;
    BindUser(_names, *user, _refusal,
             [&] { types = duckdb::BindAgain(_context, *user); });
    const auto* view = user->If<ViewDefinition>();
    if (!view ||
        absl::c_equal(view->columns, types,
                      [](const ViewColumn& column, const auto& type) {
                        return column.type.EqualsIncludingCollation(type);
                      })) {
      continue;
    }
    auto definition = std::make_shared<ViewDefinition>(*view);
    for (auto [column, type] : std::views::zip(definition->columns, types)) {
      column.type = std::move(type);
    }
    Change change{_context};
    change._refusal = _refusal;
    change.Put(*user, std::move(definition));
    change.Write();
    for (const auto also : change._users) {
      AddUser(also);
    }
  }
}

void Change::Write() {
  ClaimLayouts();
  auto& session = ConnectionContext::Get(_context);
  for (auto& notice : _notices) {
    session.AddNotice(std::move(notice));
  }
  auto& transaction = ConnectionContext::Get(_context).Transaction();
  if (!_operations.empty()) {
    transaction.Apply(_context, std::move(_operations));
  }
  for (const auto oid : _emptied) {
    transaction.Writes().ReplaceRows(std::static_pointer_cast<search::Store>(
      ConnectionContext::Get(_context).View().Get(oid).running));
  }
}

void Change::Apply() && {
  Write();
  FollowReaders();
  FollowUsers();
}

void BindUser(const Lookup& names, const Object& user, std::string_view refusal,
              absl::FunctionRef<void()> bind, Oid part) {
  try {
    bind();
  } catch (const std::exception& e) {
    const duckdb::ErrorData error{e};
    if (error.Type() == duckdb::ExceptionType::INTERRUPT) {
      throw;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(refusal, " because ", DescribeDefinition(names, user, part),
              " does not fit it any more"),
      ERR_DETAIL(names.Sees(user) ? error.RawMessage() : std::string{}));
  }
}

void ThrowMemberOfItself(const Lookup& names, const Object& object) {
  const auto kind = object.header.kind;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
    ERR_MSG(IsRelation(kind) || kind == Kind::Type ? "composite type"
                                                   : NounOf(object),
            " ", names.NameFor(object), " cannot be made a member of itself"));
}

}  // namespace sdb::catalog
