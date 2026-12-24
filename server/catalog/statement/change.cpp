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

#include "catalog/statement/change.h"

#include <absl/algorithm/container.h>

#include <exception>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/planner/stored_definition.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/names.h"
#include "catalog/session.h"
#include "catalog/statement/describe.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "pg/connection_context.h"
#include "search/layout.h"
#include "search/store.h"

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

bool HoldsOwnRows(const Object& object) {
  const auto in = [](const auto& relation) {
    return relation.row_type != 0 &&
           absl::c_any_of(relation.columns, [&](const auto& column) {
             return duckdb::TypeVisitor::Contains(
               column.type, [&](const duckdb::LogicalType& type) {
                 return type.BaseOid() == relation.row_type;
               });
           });
  };
  if (const auto* table = object.If<TableDefinition>()) {
    return in(*table);
  }
  const auto* view = object.If<ViewDefinition>();
  return view && in(*view);
}

}  // namespace

Oid Change::NewOid(bool session) const {
  return session ? _context.Session().NextOid() : Transactions::Get().NextOid();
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

CatalogView Change::After() const { return View().With(_operations); }

const Object& Change::PutNamed(Object object) {
  CheckNewNames(After(), object);
  return Put(std::move(object));
}

const Object& Change::Put(Object object) {
  if (HoldsOwnRows(object)) {
    ThrowMemberOfItself(_names, object);
  }
  const auto oid = object.header.oid;
  const auto& put =
    _objects.emplace_back(std::make_shared<const Object>(std::move(object)));
  Set(oid, catalog::Put{put});
  return *put;
}

const Object& Change::Put(const Object& before, Header header) {
  return Put({std::move(header), before.definition, before.running});
}

const Object& Change::Put(const Object& before,
                          std::shared_ptr<const Definition> definition) {
  return Put({before.header, std::move(definition), before.running});
}

void Change::Drop(Oid oid) { Set(oid, catalog::Drop{oid}); }

void Change::Set(Oid oid, Operation operation) {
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
  irs::containers::FlatHashSet<Oid> seen{_users.begin(), _users.end()};
  const auto add_users = [&](Oid of) {
    View().ForEachReference(of, [&](const ReferenceKey& key) {
      if ((key.kind == Kind::View || key.kind == Kind::Function ||
           key.kind == Kind::Trigger) &&
          seen.insert(key.object).second) {
        _users.push_back(key.object);
      }
    });
  };
  auto next = _users.size();
  add_users(changed.header.oid);
  for (; next != _users.size(); ++next) {
    add_users(_users[next]);
  }
}

void Change::Claim(const Object& relation,
                   std::shared_ptr<const TableDefinition> after) const {
  auto& transaction = _context.Transaction();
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
  const auto& now = _context.View();
  if (&now == &View()) {
    return;
  }
  for (const auto& [oid, change] : _changes) {
    if (change.before && now.Find(oid).get() != change.before) {
      ThrowConcurrentUpdate(change.before->header.name);
    }
  }
}

void Change::CheckUsers() const {
  for (const auto oid : _users) {
    if (const auto& user = _context.View().Find(oid)) {
      BindUser(_names, *user, _refusal,
               [&] { duckdb::BindAgain(_context, *user); });
    }
  }
}

void Change::Apply() && {
  ClaimLayouts();
  auto& session = ConnectionContext::Get(_context);
  for (auto& notice : _notices) {
    session.AddNotice(std::move(notice));
  }
  auto& transaction = _context.Transaction();
  if (!_operations.empty()) {
    transaction.Apply(_context, std::move(_operations));
  }
  for (const auto oid : _emptied) {
    transaction.Writes().ReplaceRows(std::static_pointer_cast<search::Store>(
      _context.View().Get(oid).running));
  }
  CheckUsers();
}

void BindUser(const Lookup& names, const Object& user, std::string_view refusal,
              absl::FunctionRef<void()> bind) {
  try {
    bind();
  } catch (const std::exception& e) {
    const duckdb::ErrorData error{e};
    if (error.Type() == duckdb::ExceptionType::INTERRUPT) {
      throw;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(refusal, " because ", DescribeDependent(names, user),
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
