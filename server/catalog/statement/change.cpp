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
#include <iresearch/planner/stored_definition.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <ranges>
#include <utility>
#include <variant>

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

constinit const ObjectPtr kDropped;

bool SameLayout(const TableDefinition& before, const TableDefinition& after) {
  const auto keys = [](const TableDefinition& table) {
    return table.constraints |
           std::views::filter([](const Constraint& constraint) {
             return constraint.IsKey() ||
                    constraint.type == Constraint::Type::Foreign;
           }) |
           std::views::transform(
             [](const Constraint& constraint) { return constraint.oid; });
  };
  return std::ranges::equal(keys(before), keys(after)) &&
         absl::c_equal(before.columns, after.columns,
                       [](const Column& a, const Column& b) {
                         return a.storage == b.storage && a.type == b.type &&
                                a.compression == b.compression &&
                                a.compression_level == b.compression_level;
                       });
}

std::shared_ptr<const TableDefinition> TableOf(const ObjectPtr& object) {
  return object ? std::static_pointer_cast<const TableDefinition>(
                    object->definition)
                : nullptr;
}

}  // namespace

Oid Change::NewOid(bool session) const {
  return session ? _context.Session().NextOid()
                 : Transactions::Get().NextOid();
}

const ObjectPtr& Change::Find(Oid oid) const {
  const auto it = _changes.find(oid);
  if (it == _changes.end()) {
    return View().Find(oid);
  }
  const auto* put = std::get_if<catalog::Put>(&_operations[it->second.place]);
  return put ? put->object : kDropped;
}

CatalogView Change::After() const {
  Operations stored;
  Operations session;
  for (const auto& operation : _operations) {
    const auto* put = std::get_if<catalog::Put>(&operation);
    const auto* drop = std::get_if<catalog::Drop>(&operation);
    if (put || drop) {
      const auto oid = put ? put->object->header.oid : drop->oid;
      (IsSession(oid) ? session : stored).push_back(operation);
    }
  }
  return {View().Stored().With(stored), View().Session().With(session),
          View().Newest().With({})};
}

void Change::PutNamed(ObjectPtr object) {
  if (_operations.empty()) {
    CheckNewNames(View(), *object);
  } else {
    CheckNewNames(After(), *object);
  }
  Put(std::move(object));
}

void Change::Put(ObjectPtr object) {
  const auto oid = object->header.oid;
  Set(oid, catalog::Put{std::move(object)});
}

void Change::Put(const Object& before, Header header) {
  auto after = std::make_shared<Object>(before);
  after->header = std::move(header);
  Put(std::move(after));
}

void Change::Put(const Object& before,
                 std::shared_ptr<const Definition> definition) {
  auto after = std::make_shared<Object>(before);
  after->definition = std::move(definition);
  Put(std::move(after));
}

void Change::Drop(Oid oid) { Set(oid, catalog::Drop{oid}); }

void Change::Send(Oid server,
                  std::shared_ptr<const duckdb::SQLStatement> statement,
                  std::vector<std::string> target) {
  _operations.emplace_back(
    RemoteChange{server, std::move(statement), std::move(target)});
}

void Change::Set(Oid oid, Operation operation) {
  const auto it = _changes.find(oid);
  if (it != _changes.end()) {
    _operations[it->second.place] = std::move(operation);
    return;
  }
  _changes.try_emplace(oid, View().Find(oid), _operations.size());
  _operations.push_back(std::move(operation));
}

void Change::Notice(std::string message, std::string detail) {
  _notices.push_back(SQL_ERROR_DATA(ERR_CODE(ERRCODE_SUCCESSFUL_COMPLETION),
                                    ERR_MSG(message), ERR_DETAIL(detail)));
}

void Change::Warn(int code, std::string message) {
  _notices.push_back(SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(message)));
}

void Change::BindUsersAgain(const Object& changed, std::string refusal) {
  _refusal = std::move(refusal);
  const auto add_users = [&](Oid of) {
    View().ForEachReference(of, [&](const ReferenceKey& key) {
      if ((key.kind == Kind::View || key.kind == Kind::Function ||
           key.kind == Kind::Trigger) &&
          !absl::c_linear_search(_users, key.object)) {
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
    transaction.ClaimLayout(_context, relation, {.table = std::move(after)});
  }
}

void Change::ClaimLayouts() const {
  for (const auto& [oid, change] : _changes) {
    const auto& before = change.before;
    if (!before) {
      continue;
    }
    const auto& after = Find(oid);
    if (const auto* table = before->If<TableDefinition>()) {
      if (!after || (after->definition != before->definition &&
                     !SameLayout(*table, after->As<TableDefinition>()))) {
        Claim(*before, TableOf(after));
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
  for (const auto& [oid, change] : _changes) {
    if (change.before && View().Find(oid) != change.before) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                      ERR_MSG("could not serialize access due to concurrent "
                              "update of \"",
                              change.before->header.name, "\""));
    }
  }
}

void Change::CheckUsers() const {
  for (const auto oid : _users) {
    const auto& user = View().Find(oid);
    if (!user) {
      continue;
    }
    try {
      duckdb::BindAgain(_context, *user);
    } catch (const std::exception& e) {
      const duckdb::ErrorData error{e};
      if (error.Type() == duckdb::ExceptionType::INTERRUPT) {
        throw;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(_refusal, " because ", Describe(_names, *user),
                              " does not fit it any more"),
                      ERR_DETAIL(error.RawMessage()));
    }
  }
}

void Change::Apply() && {
  ClaimLayouts();
  auto& session = ConnectionContext::Get(_context);
  for (auto& notice : _notices) {
    session.AddNotice(std::move(notice));
  }
  if (!_operations.empty()) {
    _context.Transaction().Apply(_context, std::move(_operations));
  }
  CheckUsers();
}

}  // namespace sdb::catalog
