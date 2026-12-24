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

#include <absl/algorithm/container.h>

#include <cstdint>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/main/valid_checker.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/parser/statement/transaction_statement.hpp>
#include <iresearch/pg/serialize.hpp>
#include <iresearch/transaction/meta_transaction.hpp>
#include <iresearch/transaction/transaction_context.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "network/pg/wire_frames.h"
#include "pg/command_tag.h"
#include "pg/progress_registry.h"

namespace sdb::network::pg {

// Per-execution wire-collector contract (wire_collector.h); a paged portal
// retains it across Execute messages. shared_ptr over a forward declaration is
// safe -- the deleter is captured at construction.
class WireSinkContext;

// A plan is shared because a portal keeps the one it was bound to even after
// the statement re-plans, and the old plan has to outlive the last execution
// still driving it.
using PlanPtr = std::shared_ptr<duckdb::PreparedStatement>;

inline bool SameColumnType(const duckdb::LogicalType& lhs,
                           const duckdb::LogicalType& rhs) {
  if (lhs.id() != rhs.id()) {
    return false;
  }
  if (lhs.id() == duckdb::LogicalTypeId::DECIMAL) {
    return true;
  }
  if (lhs.id() == duckdb::LogicalTypeId::LIST) {
    return SameColumnType(duckdb::ListType::GetChildType(lhs),
                          duckdb::ListType::GetChildType(rhs));
  }
  return lhs == rhs;
}

// The catalog identity a bound plan stands on: a plan is revalidated when the
// session's view has moved since it was bound (see Config::CatalogEpoch).
using CatalogEpoch = uint64_t;

// What a successful Parse produced -- a closed sum, classified once. A bound
// portal co-owns it (StatementPtr) so it outlives a Close / re-Parse of the
// statement entry; the heavy DuckDB plan inside PreparedStatement is already a
// shared_ptr<PreparedStatementData>, so this adds the one serenedb-level
// refcount at the whole-plan granularity.
//   Unbound  -- a fresh slot
//   Empty    -- the empty query string (Execute -> EmptyQueryResponse)
//   Copy     -- COPY ... FROM STDIN / TO STDOUT, run at Execute
//   Prepared -- a normal prepared statement
//   Compound -- one user command the parser expanded into other statements,
//               possibly none, prepared + run in sequence at Execute (a later
//               sub-statement binds against the catalog the previous one left)
class Statement {
 public:
  enum class Kind : uint8_t {
    Unbound,
    Empty,
    Copy,
    Prepared,
    Compound,
  };

  Kind GetKind() const { return _kind; }
  bool Bound() const { return _kind != Kind::Unbound; }

  void SetTag(sdb::pg::CommandTag tag) { _tag = tag; }
  const sdb::pg::CommandTag& Tag() const { return _tag; }

  std::string_view Text() const {
    if (_prepared) {
      return _prepared->GetQuery();
    }
    if (!_statements.empty()) {
      return _statements.front()->query;
    }
    return _source ? std::string_view{_source->query} : std::string_view{};
  }

  void SetErrorText(std::string_view query) { _error_text = query; }
  std::string_view ErrorText() const {
    return _error_text.empty() ? Text() : _error_text;
  }

  void MakeEmpty() { _kind = Kind::Empty; }
  void SetCopy(std::unique_ptr<duckdb::SQLStatement> copy) {
    _statements.clear();
    _statements.push_back(std::move(copy));
    _kind = Kind::Copy;
  }
  void SetPrepared(std::unique_ptr<duckdb::PreparedStatement> prepared,
                   CatalogEpoch epoch) {
    DropResolution();
    _prepared = std::move(prepared);
    _epoch = epoch;
    _kind = Kind::Prepared;
  }

  // The plan is current for this view even though nothing was re-bound (a
  // statement with no unbound text to re-plan from).
  void RebaseEpoch(CatalogEpoch epoch) noexcept { _epoch = epoch; }

  // The catalog identity the plan was bound against, and the one a re-plan is
  // decided on -- a different view means the plan is stale.
  CatalogEpoch BindEpoch() const noexcept { return _epoch; }

  // Null only between a failed re-plan and the next attempt at one.
  const PlanPtr& Plan() const { return _prepared; }

  // The statement behind the plan, for classifying it (transaction control)
  // without paying for a copy. Null when the plan does not carry one.
  const duckdb::SQLStatement* Unbound() const {
    if (_prepared) {
      if (const auto* unbound = sdb::pg::UnboundStatement(*_prepared)) {
        return unbound;
      }
    }
    return _source.get();
  }

  // The statement a re-plan re-binds. Cached on first use because from then on
  // the plan is released before its replacement is bound, so the plan cannot
  // stay the only place the statement text lives. Null when there is nothing
  // to re-bind from.
  const std::unique_ptr<duckdb::SQLStatement>& Source() {
    if (!_source) {
      if (const auto* unbound = Unbound()) {
        _source = unbound->Copy();
      }
    }
    return _source;
  }

  // Drop the plan a re-plan is about to replace, unless a portal is still
  // driving it: a plan can pin process-wide resources that its replacement
  // re-acquires.
  void ReleaseUnusedPlan() {
    DropResolution();
    if (_prepared.use_count() == 1) {
      _prepared.reset();
    }
  }

  PlanPtr Resolution(
    const PlanPtr& base,
    const duckdb::case_insensitive_map_t<duckdb::LogicalType>& hints) const {
    return base && base == _prepared && _resolved_hints == hints ? _resolved
                                                                 : nullptr;
  }
  void SetResolution(duckdb::case_insensitive_map_t<duckdb::LogicalType> hints,
                     PlanPtr resolved) {
    _resolved_hints = std::move(hints);
    _resolved = std::move(resolved);
  }

  // The Parse-time parameter type hints (the client's Parse OIDs), replayed on
  // every re-plan so a re-planned statement keeps the parameter types the
  // client was told at Describe.
  void SetTypeHints(duckdb::case_insensitive_map_t<duckdb::LogicalType> hints) {
    _type_hints = std::move(hints);
  }
  const duckdb::case_insensitive_map_t<duckdb::LogicalType>& TypeHints() const {
    return _type_hints;
  }
  void SetParamOids(std::vector<uint64_t> oids) {
    _param_oids = std::move(oids);
  }
  const std::vector<uint64_t>& ParamOids() const { return _param_oids; }

  void SetEntry(std::shared_ptr<duckdb::PreparedStatementEntry> entry) {
    _entry = std::move(entry);
  }
  const std::shared_ptr<duckdb::PreparedStatementEntry>& Entry() const {
    return _entry;
  }
  void CountExecution(bool planned) {
    if (_entry) {
      _entry->CountExecution(planned);
    }
  }

  // The result descriptor the client was last told (PG's
  // plansource->resultDesc). The extended protocol sends RowDescription only
  // in reply to a Describe, so this is what it will decode rows against.
  void MarkDescribed(duckdb::PreparedStatement& plan) {
    _described = true;
    _described_types = plan.GetTypes();
    _described_names = plan.GetNames();
  }

  // Would this plan's rows still fit the descriptor the client holds? PG's
  // fixed_result check, which a protocol-level prepared statement fails with
  // "cached plan must not change result type".
  bool DescribedShapeMatches(duckdb::PreparedStatement& plan) const {
    return !_described ||
           (absl::c_equal(plan.GetTypes(), _described_types, SameColumnType) &&
            plan.GetNames() == _described_names);
  }
  // One user command the parser expanded into other statements (ALTER TABLE
  // ADD COLUMN ... DEFAULT <volatile> -> [ADD; SET DEFAULT; UPDATE]). The body
  // is kept UNPREPARED: a later sub-statement binds against the catalog an
  // earlier one leaves (the backfill UPDATE references the column the ADD
  // COLUMN adds), so preparing it before the ADD COLUMN runs fails. Each is
  // prepared and run in turn at Execute (ExecuteCompound). Bind/Describe see no
  // params and no rows (the expansion's last sub-statement is DDL/DML, never a
  // result set); Execute reports one CommandComplete, with the command's own
  // tag, not the last sub-statement's. (A PIVOT's leading temp DDL is run +
  // stripped at Parse, so a PIVOT reduces to a plain Prepared.)
  void SetCompound(std::vector<std::unique_ptr<duckdb::SQLStatement>> body) {
    _statements = std::move(body);
    _kind = Kind::Compound;
  }

  // The unprepared expanded body, prepared statement-by-statement at each
  // Execute.
  const std::vector<std::unique_ptr<duckdb::SQLStatement>>& GetCompound()
    const {
    return _statements;
  }

  // The plan that owns the param/result metadata; Bind goes through here.
  // Deducing-this: one definition serves const and non-const callers.
  auto& GetPrepared(this auto& self) { return *self._prepared; }

  const duckdb::SQLStatement& GetCopy() const { return *_statements.front(); }

 private:
  void DropResolution() {
    _resolved.reset();
    _resolved_hints.clear();
  }

  Kind _kind = Kind::Unbound;
  bool _described = false;
  PlanPtr _prepared;
  PlanPtr _resolved;
  duckdb::case_insensitive_map_t<duckdb::LogicalType> _resolved_hints;
  CatalogEpoch _epoch = 0;
  std::unique_ptr<duckdb::SQLStatement> _source;
  duckdb::case_insensitive_map_t<duckdb::LogicalType> _type_hints;
  std::vector<uint64_t> _param_oids;
  std::shared_ptr<duckdb::PreparedStatementEntry> _entry;
  std::vector<duckdb::LogicalType> _described_types;
  std::vector<duckdb::Identifier> _described_names;
  std::vector<std::unique_ptr<duckdb::SQLStatement>> _statements;
  std::string _error_text;
  sdb::pg::CommandTag _tag;
};

using StatementPtr = std::shared_ptr<Statement>;

// Parameter values bound at Bind + the result column formats chosen there.
struct BindInfo {
  std::vector<irs::pg::VarFormat> output_formats;
  std::vector<duckdb::Value> param_values;
};

// Owning handle for a pending query the session opened: destruction and
// replacement Close() an unexecuted pending so its active-query lifecycle is
// released eagerly, never deferred into the next statement (where duckdb's
// InitialCleanup would fire QueryEnd after the statement-scoped catalog
// snapshot was already acquired). Session scopes never hold the duckdb
// context lock, so Close() here cannot deadlock.
class ClosingPending {
 public:
  ClosingPending() = default;
  ClosingPending(std::unique_ptr<duckdb::QueryResult> pending)
    : _pending{std::move(pending)} {}
  ClosingPending(ClosingPending&& other) noexcept = default;
  ClosingPending& operator=(ClosingPending&& other) noexcept {
    if (this != &other) {
      Reset();
      _pending = std::move(other._pending);
    }
    return *this;
  }
  ~ClosingPending() { Reset(); }

  void Reset() noexcept {
    if (_pending) {
      try {
        _pending->Close();
      } catch (...) {
      }
      _pending.reset();
    }
  }

  duckdb::QueryResult* operator->() const { return _pending.get(); }
  duckdb::QueryResult& operator*() const { return *_pending; }
  explicit operator bool() const { return _pending != nullptr; }

  std::unique_ptr<duckdb::QueryResult> Release() noexcept {
    return std::move(_pending);
  }

 private:
  std::unique_ptr<duckdb::QueryResult> _pending;
};

// A portal's execution lifecycle. The old started/exhausted bool pair only had
// three valid states (exhausted-but-not-started never happened).
//   Unstarted -> planned + executed exactly once
//   Paging    -> executing, fetched in batches (the paged wire ctx is retained)
//   Exhausted -> result fully drained; must never be fetched again
//   Done      -> a command without a result ran; it must never run again
enum class PortalState : uint8_t {
  Unstarted,
  Paging,
  Exhausted,
  Done,
};

// A portal's execution progress: filled in when Execute first drives the plan,
// then advanced across re-Executes. Kept apart from the portal's identity (the
// plan + bound parameters) so the two lifecycles don't tangle. A paged portal
// retains `wire` (the Direct collector ctx) + `pending` (the parked pipeline)
// across re-Executes; each re-Execute raises wire->row_budget and resumes.
struct PortalExecution {
  ClosingPending pending;
  std::shared_ptr<WireSinkContext> wire;
  PortalState state = PortalState::Unstarted;
};

// A bound portal: a co-owned reference to the statement (so Close / re-Parse
// cannot pull it out from under the portal) plus the plan it runs, the
// parameters bound at Bind, and its execution progress.
// Holding the plan rather than reaching through stmt is what lets the
// statement re-plan while this portal is still driving the old one -- PG's
// portal likewise pins the CachedPlan it got at Bind. stmt is null until the
// portal is bound; plan stays null for a Copy / empty statement.
struct Portal {
  StatementPtr stmt;
  PlanPtr plan;
  BindInfo bind_info;
  PortalExecution exec;
  bool bound_after_abort = false;
};

inline bool IsCommit(const duckdb::SQLStatement& statement) {
  return statement.type == duckdb::StatementType::TRANSACTION_STATEMENT &&
         statement.Cast<duckdb::TransactionStatement>().info->type ==
           duckdb::TransactionType::COMMIT;
}

// COMMIT/ROLLBACK are the only commands PG still accepts while a transaction
// block is aborted -- they end the block. Everything else is rejected.
inline bool IsTransactionExit(const duckdb::SQLStatement& statement) {
  if (statement.type != duckdb::StatementType::TRANSACTION_STATEMENT) {
    return false;
  }
  const auto type = statement.Cast<duckdb::TransactionStatement>().info->type;
  return type == duckdb::TransactionType::COMMIT ||
         type == duckdb::TransactionType::ROLLBACK;
}

[[noreturn]] inline void ThrowAbortedTransaction() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_IN_FAILED_SQL_TRANSACTION),
                  ERR_MSG("current transaction is aborted, commands ignored "
                          "until end of transaction block"));
}

// The implicit-transaction block layered over the connection's autocommit
// state. Borrows the TransactionContext& -- the real state lives there
// (IsAutoCommit / commit / rollback); the only thing we track is the bit it
// cannot derive: did WE open this block (a deferred commit-at-Sync) versus a
// user BEGIN that the client owns. Free of the session, so it is unit-testable.
// It also owns the wire-visible transaction status and the abort, so the
// session never reaches into duckdb::ValidChecker / the TransactionContext.
class ImplicitTxnState {
 public:
  explicit ImplicitTxnState(duckdb::TransactionContext& txn) : _txn{txn} {}

  bool OpenedByUs() const { return _open; }
  bool Explicit() const { return _explicit; }

  // The ReadyForQuery status byte: 'I'dle (autocommit), in a 'T'ransaction
  // block, or 'E'rror (an aborted block, rejecting all but COMMIT/ROLLBACK).
  char StatusByte() const {
    switch (sdb::pg::IdleState(_txn)) {
      case sdb::pg::BackendState::Idle:
        return 'I';
      case sdb::pg::BackendState::IdleInTransactionAborted:
        return 'E';
      default:
        return 'T';
    }
  }

  // May this statement run? In an aborted block PG rejects everything except
  // the COMMIT/ROLLBACK that ends it.
  bool GuardNotAborted(const duckdb::SQLStatement& statement) const {
    return StatusByte() != 'E' || IsTransactionExit(statement);
  }
  bool GuardNotAborted(const Statement& statement) const {
    const auto* unbound = statement.Unbound();
    return StatusByte() != 'E' || (unbound && IsTransactionExit(*unbound));
  }

  // Mark the active (explicit) block aborted so it reads 'E' and later
  // statements surface 25P02. DuckDB invalidates on its own execution errors;
  // a wire-layer error (e.g. parameter decode) never reaches it, so do it here.
  void AbortBlock() {
    if (_txn.HasActiveTransaction() &&
        !duckdb::ValidChecker::IsInvalidated(_txn.ActiveTransaction())) {
      duckdb::ValidChecker::Invalidate(
        _txn.ActiveTransaction(),
        "current transaction is aborted, commands ignored until end of "
        "transaction block");
    }
  }

  // Open the implicit block at the first command of a Sync-delimited batch:
  // SetAutoCommit(false) keeps one MetaTransaction open across the batch.
  // Idempotent; if a user BEGIN is already active the client owns it
  // (_explicit) and the Sync must not resolve it.
  void Arm() {
    if (_open || _explicit) {
      return;
    }
    if (!_txn.IsAutoCommit()) {
      _explicit = true;
      return;
    }
    _txn.SetAutoCommit(false);
    _open = true;
  }

  std::optional<duckdb::transaction_t> Block() const {
    if (_txn.IsAutoCommit() || !_txn.HasActiveTransaction()) {
      return std::nullopt;
    }
    return _txn.ActiveTransaction().global_transaction_id;
  }

  // After a TRANSACTION_STATEMENT: a still-open transaction is a user BEGIN
  // (hand ownership over), otherwise COMMIT/ROLLBACK closed it.
  void TrackTxnStatement() {
    _open = false;
    _explicit = !_txn.IsAutoCommit();
  }

  bool ShouldCommitAtSync() const { return _open && !_explicit; }

  // Roll back inline at the error site. No stream clause: an abort discards
  // every result regardless of cursor state.
  bool ShouldRollback() const { return _open && !_explicit; }

  // No transaction is open (autocommit): after a COMMIT/ROLLBACK closes the
  // block, portals created in it are dropped at this boundary.
  bool Closed() const { return !_open && !_explicit; }

  // Commit the deferred block. Clears the open bit FIRST so a commit failure
  // still leaves the block resolved, then drives TransactionContext::Commit
  // (the SereneDB commit hook + autocommit restore). Returns the converted
  // error rather than writing it, so the caller's single write site handles it
  // and this stays socket-free / unit-testable.
  std::optional<irs::pg::SqlErrorData> Commit() {
    _open = false;
    SDB_IF_FAILURE("implicit_block_commit") {
      // Simulate a commit-time failure (deferred-constraint / write-conflict
      // class) deterministically: a real failed Commit() has already torn the
      // transaction down (ClearTransaction runs before the engine commit), so
      // roll back here too and report the error.
      _txn.Rollback(nullptr);
      return irs::pg::SqlErrorData{
        .errcode = ERRCODE_T_R_SERIALIZATION_FAILURE,
        .errmsg = "injected implicit-block commit failure",
      };
    }
    try {
      _txn.Commit();
      return std::nullopt;
    } catch (const std::exception& exception) {
      return irs::pg::ToSqlError(exception);
    }
  }

  // Roll back the deferred block (non-blocking, no fsync; frees the undo /
  // write-batch / iresearch buffers now, like postgres
  // AbortCurrentTransaction). A rollback failure is catastrophic-only and
  // propagates to teardown.
  void Rollback() {
    _open = false;
    if (_txn.HasActiveTransaction()) {
      _txn.Rollback(nullptr);
    }
  }

  bool RollbackOrAbort() {
    if (ShouldRollback()) {
      Rollback();
      return true;
    }
    if (_explicit) {
      AbortBlock();
    }
    return false;
  }

 private:
  duckdb::TransactionContext& _txn;
  bool _open = false;
  bool _explicit = false;
};

// Make a store slot fresh: a statement slot gets a new (empty) plan -- a
// previously installed one survives via any portal that copied the
// StatementPtr; a portal is cleared by whole-struct assign.
inline void ResetSlot(StatementPtr& statement) {
  statement = std::make_shared<Statement>();
}
inline void ResetSlot(Portal& portal) { portal = Portal{}; }

// One store kind: the named map plus the anonymous ("") slot, with the
// find / create / drop vocabulary that five handlers reimplemented. The errcode
// pair + noun are a property of the store kind, set once at construction
// (statements: INVALID_SQL_STATEMENT_NAME / DUPLICATE_PSTATEMENT / "prepared
// statement"; portals: INVALID_CURSOR_NAME / DUPLICATE_CURSOR / "portal").
//
// Element addresses must be stable across insert/erase: HandleExecute holds a
// Portal& across the co_await that drives the query, so the map stays
// node_hash_map; a flat map's rehash would dangle it.
template<typename T>
class NamedStore {
 public:
  NamedStore(int missing_code, int duplicate_code, std::string_view noun)
    : _missing_code{missing_code},
      _duplicate_code{duplicate_code},
      _noun{noun} {
    // The anon slot always exists; for a StatementPtr store that means a valid
    // (empty) plan rather than a null shared_ptr.
    ResetSlot(_anon);
  }

  // Empty name -> the anon slot. A named miss throws the store's missing code.
  T& FindOrThrow(std::string_view name) {
    if (name.empty()) {
      return _anon;
    }
    const auto it = _named.find(name);
    if (it == _named.end()) {
      THROW_SQL_ERROR(ERR_CODE(_missing_code),
                      ERR_MSG(_noun, " \"", name, "\" does not exist"));
    }
    return it->second;
  }

  // Empty name -> the anon slot; a named miss returns nullptr (silent paths:
  // Close of a missing entry, Describe's unbound-anon guard).
  T* Find(std::string_view name) {
    if (name.empty()) {
      return &_anon;
    }
    const auto it = _named.find(name);
    return it == _named.end() ? nullptr : &it->second;
  }

  // Empty name -> the (reset) anon slot. A named collision throws the store's
  // duplicate code; otherwise the fresh entry is returned.
  T& Create(std::string_view name) {
    if (name.empty()) {
      ResetSlot(_anon);
      return _anon;
    }
    auto [it, emplaced] = _named.try_emplace(name);
    if (!emplaced) {
      THROW_SQL_ERROR(ERR_CODE(_duplicate_code),
                      ERR_MSG(_noun, " \"", name, "\" already exists"));
    }
    ResetSlot(it->second);
    return it->second;
  }

  // Undo a name a failed create just defined (Parse prepare failure). No-op for
  // the anon slot and for a name that is not present.
  void Undefine(std::string_view name) {
    if (!name.empty()) {
      _named.erase(name);
    }
  }

  // Anon -> reset the slot (it persists); named -> erase. Silent no-op on a
  // missing named entry (PG Close semantics).
  void Drop(std::string_view name) {
    if (name.empty()) {
      ResetSlot(_anon);
      return;
    }
    _named.erase(name);
  }

  T& Anon() { return _anon; }
  const T& Anon() const { return _anon; }
  irs::containers::NodeHashMap<std::string, T>& Named() { return _named; }
  const irs::containers::NodeHashMap<std::string, T>& Named() const {
    return _named;
  }

  void Clear() {
    _named.clear();
    ResetSlot(_anon);
  }

 private:
  irs::containers::NodeHashMap<std::string, T> _named;
  T _anon{};
  int _missing_code;
  int _duplicate_code;
  std::string_view _noun;
};

// The per-connection prepared-statement and portal stores plus the
// suspended-stream scan that no single store can own. Portals co-own their
// plan (StatementPtr), so closing a statement no longer cascades into portals.
class ProtocolState {
 public:
  ProtocolState()
    : statements(ERRCODE_INVALID_SQL_STATEMENT_NAME,
                 ERRCODE_DUPLICATE_PSTATEMENT, "prepared statement"),
      portals(ERRCODE_INVALID_CURSOR_NAME, ERRCODE_DUPLICATE_CURSOR, "portal") {
  }

  NamedStore<StatementPtr> statements;
  NamedStore<Portal> portals;

  // Drop every portal at a transaction boundary (commit/abort). Wire portals
  // are never holdable -- WITH HOLD is a separate SQL-cursor feature -- so,
  // like CockroachDB, all of them are scoped to the transaction that created
  // them (PG PreCommit_Portals / AtCleanup_Portals zap the non-holdable ones).
  void DropTxnPortals() { portals.Clear(); }

  // Teardown drops portals before statements (portals reference statements).
  void Clear() {
    portals.Clear();
    statements.Clear();
  }
};

}  // namespace sdb::network::pg
