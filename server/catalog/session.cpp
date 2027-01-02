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

#include "server/catalog/session.hpp"

#include <absl/cleanup/cleanup.h>

#include <memory>
#include <optional>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/app/job_scheduler.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/operation.hpp"
#include "server/catalog/statement/on_commit.hpp"
#include "server/function/type_constructor.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/version_chain_impl.hpp"

namespace sdb::catalog {
namespace {

void DropAll(SessionObjects& objects) noexcept {
  EndJobs(objects);
  objects.chain.Latest(Transactions::Get().SharedWalks())
    ->ForEach([](const ObjectPtr& object) {
      if (object->running) {
        object->running->Dropped();
      }
    });
}

}  // namespace

Session::Session(Login login)
  : _login{std::move(login)},
    _slot{Transactions::Get().JoinSession(_login)},
    _current{.place = _login.database, .path = _login.path},
    _session_role{_login.role},
    _objects{_login.objects} {
  if (_objects) {
    Transactions::Get().SetObjects(_slot, _objects);
  }
}

Session::~Session() {
  _transaction.reset();
  if (_objects && !_login.objects) {
    DropAll(*_objects);
  }
  Transactions::Get().Leave(_slot);
}

void Session::CheckLogin() const {
  if (_login.database != 0) {
    CheckPlace(_login.database);
  }
  if (!Transactions::Get().Published()->Find(_login.role)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                    ERR_MSG("role with OID ", _login.role, " does not exist"),
                    ERR_DETAIL("It seems to have just been dropped."));
  }
}

void Session::CheckPlace(Oid place) const {
  auto& transactions = Transactions::Get();
  const auto version = transactions.Published();
  const auto& object = version->Find(place);
  if (object && transactions.IsMarked(place)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("database \"", object->header.name, "\" is being dropped"));
  }
  if (!object && !(_transaction && _transaction->HasMade(place))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
                    ERR_MSG("database with OID ", place, " does not exist"),
                    ERR_DETAIL("It seems to have just been dropped."));
  }
}

void Session::Use(CurrentPlace current) {
  absl::Cleanup entered = [this] {
    _slot.place_next.store(0, std::memory_order_seq_cst);
    Transactions::Get().PlaceLeft();
  };
  if (current.place != _current.place && current.place != 0 &&
      !IsSession(current.place)) {
    _slot.place_next.store(current.place, std::memory_order_seq_cst);
    CheckPlace(current.place);
  }
  if (_transaction && !_before) {
    _slot.place_before.store(_current.place, std::memory_order_seq_cst);
    _before = _current;
  }
  SetPlace(std::move(current));
}

void Session::ResetPlace() {
  Use({.place = _login.database, .path = _login.path});
}

void Session::SetPlace(CurrentPlace current) noexcept {
  _current = std::move(current);
  _slot.place.store(_current.place, std::memory_order_seq_cst);
  ++_settings;
}

Oid Session::NextOid() {
  if (_next_oid % kSessionOidBlock == 0) {
    OwnObjects();
    _next_oid = _objects->TakeOids();
  }
  return _next_oid++;
}

void Session::OwnObjects() {
  if (!_objects) {
    _objects = std::make_shared<SessionObjects>();
    Transactions::Get().SetObjects(_slot, _objects);
  }
}

VersionPtr Session::WithLabelsOf(const CatalogVersion& stored,
                                 VersionPtr objects) {
  if (_labeled.stored != stored.Number() ||
      _labeled.objects != objects->Number()) {
    irs::containers::NodeHashMap<Oid, std::optional<duckdb::LogicalType>> types;
    const auto current =
      [&](const duckdb::LogicalType& part) -> const duckdb::LogicalType* {
      const auto oid = part.Oid();
      if (part.id() != duckdb::LogicalTypeId::ENUM || IsBuiltin(oid) ||
          IsSession(oid)) {
        return nullptr;
      }
      const auto [it, added] = types.try_emplace(oid);
      if (const auto& object = stored.Find(oid); added && object) {
        it->second = duckdb::TypeOf(*object);
      }
      const auto& type = it->second;
      return type && *type == part &&
                 !duckdb::EnumType::HaveSameLabels(*type, part)
               ? &*type
               : nullptr;
    };
    Operations operations;
    objects->ForEach([&](const ObjectPtr& object) {
      if (auto definition = Retyped(*object, current)) {
        operations.emplace_back(Put{std::make_shared<Object>(
          object->header, std::move(definition), object->running)});
      }
    });
    _labeled = {stored.Number(), objects->Number(),
                operations.empty() ? nullptr : objects->With(operations)};
  }
  return _labeled.labeled ? _labeled.labeled : std::move(objects);
}

void Session::Discard(duckdb::ClientContext& context) {
  if (IsSession(_current.place)) {
    ResetPlace();
  }
  Operations drops;
  Active().View().Session().ForEach([&](const ObjectPtr& object) {
    drops.emplace_back(Drop{object->header.oid});
  });
  Active().Apply(context, std::move(drops));
}

Transaction& Session::Begin(Isolation isolation, bool read_only) {
  SDB_ASSERT(!_transaction);
  return _transaction.emplace(*this, isolation, read_only);
}

void Session::Commit(duckdb::ClientContext& context) {
  bool committed = false;
  absl::Cleanup end = [&] {
    EndTransaction(context, committed);
    SetAutoCommit(true);
    _aborted = false;
  };
  if (_transaction) {
    EndTemporaryTables(context, *_transaction);
    _transaction->Commit(context);
  }
  committed = true;
}

void Session::Rollback(duckdb::ClientContext& context) noexcept {
  EndTransaction(context, false);
  SetAutoCommit(true);
  _aborted = false;
}

void Session::Chain() {
  Begin(_ended.isolation, _ended.read_only).SetDeferrable(_ended.deferrable);
  SetAutoCommit(false);
}

void Session::Abort(duckdb::ClientContext& context) noexcept {
  EndTransaction(context, false);
  _aborted = !_auto_commit;
}

void Session::EndTransaction(duckdb::ClientContext& context,
                             bool committed) noexcept {
  if (!_transaction) {
    return;
  }
  _ended = _transaction->Modes();
  _transaction->Rollback();
  _transaction.reset();
  auto back = committed ? std::exchange(_after_commit, std::nullopt)
                        : std::exchange(_before, std::nullopt);
  if (back) {
    SetPlace(*std::move(back));
  }
  _before.reset();
  _after_commit.reset();
  _slot.place_before.store(0, std::memory_order_seq_cst);
  Transactions::Get().PlaceLeft();
  ConnectionContext::Get(context).OnTransactionEnd(committed);
}

}  // namespace sdb::catalog
