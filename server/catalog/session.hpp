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

#pragma once

#include <absl/cleanup/cleanup.h>

#include <cstdint>
#include <memory>
#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/version.hpp"

namespace sdb::catalog {

class Session final {
 public:
  explicit Session(Login login);
  ~Session();

  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;

  const Login& LoggedIn() const noexcept { return _login; }
  void CheckLogin() const;
  uint64_t Number() const noexcept { return _slot.session; }
  SessionSlot& Slot() const noexcept { return _slot; }

  Oid Place() const noexcept { return _current.place; }
  const SearchPathPtr& Path() const noexcept { return _current.path; }
  void Use(CurrentPlace current);
  void ResetPlace();
  void ReturnAfterCommit(bool on) {
    if (!on) {
      _after_commit.reset();
    } else if (!_after_commit) {
      _after_commit = _current;
    }
  }

  Oid SessionRole() const noexcept { return _session_role; }
  Oid ChosenRole() const noexcept { return _chosen_role; }
  Oid CurrentRole() const noexcept {
    return _chosen_role != 0 ? _chosen_role : _session_role;
  }
  void SetSessionRole(Oid role) noexcept {
    _session_role = role;
    ++_settings;
  }
  void ChooseRole(Oid role) noexcept {
    _chosen_role = role;
    ++_settings;
  }

  uint64_t SettingsNumber() const noexcept { return _settings; }
  void SettingChanged() noexcept { ++_settings; }
  bool Starting() const noexcept { return _starting; }
  [[nodiscard]] auto Start() noexcept {
    _starting = true;
    return absl::Cleanup{[this] { _starting = false; }};
  }

  Oid NextOid();
  const std::shared_ptr<SessionObjects>& Objects() const noexcept {
    return _objects;
  }
  void OwnObjects();
  //! These objects with the labels that shared types have in `stored`. A type
  //! whose labels are laid out in another way stays as it was
  VersionPtr WithLabelsOf(const CatalogVersion& stored, VersionPtr objects);
  void Discard(duckdb::ClientContext& context);
  SequenceCache& Sequences() noexcept { return _sequences; }

  bool AutoCommit() const noexcept { return _auto_commit; }
  void SetAutoCommit(bool on) noexcept {
    _auto_commit = on;
    _implicit = false;
  }
  void OpenImplicitBlock() noexcept {
    if (_auto_commit) {
      _auto_commit = false;
      _implicit = true;
      _continues = false;
    }
  }
  void ContinueBlock() noexcept { _continues = true; }
  bool InImplicitBlock() const noexcept { return !_auto_commit && _implicit; }
  bool InTransactionBlock() const noexcept {
    return !_auto_commit && (!_implicit || _continues);
  }

  bool HasTransaction() const noexcept {
    return static_cast<bool>(_transaction);
  }
  Transaction& Active() noexcept { return *_transaction; }
  Transaction& Begin(Isolation isolation, bool read_only);
  void Commit(duckdb::ClientContext& context);
  void Rollback(duckdb::ClientContext& context) noexcept;
  void Chain();

  bool Aborted() const noexcept { return _aborted; }
  void Abort(duckdb::ClientContext& context) noexcept;

 private:
  void CheckPlace(Oid place) const;
  void SetPlace(CurrentPlace current) noexcept;
  void EndTransaction(duckdb::ClientContext& context, bool committed) noexcept;

  const Login _login;
  SessionSlot& _slot;
  CurrentPlace _current;
  std::optional<CurrentPlace> _before;
  std::optional<CurrentPlace> _after_commit;
  Oid _session_role = 0;
  Oid _chosen_role = 0;
  uint64_t _settings = 0;
  Oid _next_oid = 0;
  bool _auto_commit = true;
  bool _implicit = false;
  bool _continues = false;
  bool _aborted = false;
  bool _starting = false;
  std::shared_ptr<SessionObjects> _objects;
  struct Labeled {
    uint64_t stored = 0;
    uint64_t objects = 0;
    VersionPtr labeled;
  } _labeled;
  SequenceCache _sequences;
  std::optional<Transaction> _transaction;
  TransactionModes _ended;
};

}  // namespace sdb::catalog
