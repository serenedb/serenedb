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
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/cast/geo.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/network/pg/command_tag.hpp"
#include "server/network/pg/cursor.hpp"
#include "server/network/pg/wire_collector.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/statement/statement_of.hpp"
#include "server/parser/statement/transaction.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/query_result.hpp"

namespace sdb::network::pg {

using PlanPtr = std::shared_ptr<duckdb::PreparedStatement>;
using TypesByName = duckdb::identifier_map_t<duckdb::LogicalType>;

inline bool SameColumnType(const duckdb::LogicalType& lhs,
                           const duckdb::LogicalType& rhs) {
  if (lhs.id() != rhs.id()) {
    return false;
  }
  if (lhs.id() == duckdb::LogicalTypeId::DECIMAL ||
      duckdb::GeoType::IsGeo(lhs)) {
    return true;
  }
  if (lhs.id() == duckdb::LogicalTypeId::LIST) {
    return SameColumnType(duckdb::ListType::GetChildType(lhs),
                          duckdb::ListType::GetChildType(rhs));
  }
  return duckdb::IsSameForClient(lhs, rhs);
}

class ProtocolStatement final
  : public duckdb::StatementOf<ProtocolStatement,
                               duckdb::StatementType::INVALID_STATEMENT> {
 public:
  explicit ProtocolStatement(std::string_view text) { query = text; }

  std::string ToString() const final { return query; }
};

class Statement {
 public:
  enum class Kind : uint8_t {
    Unbound,
    Empty,
    Copy,
    Cursor,
    Prepared,
  };

  Kind GetKind() const { return _kind; }
  bool Bound() const { return _kind != Kind::Unbound; }

  void SetTag(sdb::pg::CommandTag tag) { _tag = tag; }
  const sdb::pg::CommandTag& Tag() const { return _tag; }

  std::string_view Text() const {
    const auto* statement = Unbound();
    return statement ? std::string_view{statement->query} : std::string_view{};
  }

  void SetErrorText(std::string_view query) { _error_text = query; }
  std::string_view ErrorText() const {
    return _error_text.empty() ? Text() : _error_text;
  }

  void MakeEmpty() { _kind = Kind::Empty; }
  void SetCopy(std::unique_ptr<duckdb::SQLStatement> copy) {
    _source = std::move(copy);
    _kind = Kind::Copy;
  }
  void SetCursor(std::unique_ptr<duckdb::SQLStatement> statement) {
    _source = std::move(statement);
    _kind = Kind::Cursor;
  }
  void SetPrepared(std::unique_ptr<duckdb::PreparedStatement> prepared) {
    DropResolution();
    _prepared = std::move(prepared);
    _kind = Kind::Prepared;
  }

  const PlanPtr& Plan() const { return _prepared; }

  void SetDeclares(CursorDeclaration declares) {
    _declares = std::move(declares);
  }
  const CursorDeclaration* Declares() const {
    return _declares ? &*_declares : nullptr;
  }

  const duckdb::SQLStatement* Unbound() const {
    return _prepared ? &_prepared->GetStatement() : _source.get();
  }

  const duckdb::SQLStatement& Source() {
    if (!_source) {
      _source = _prepared->GetStatement().Copy();
    }
    return *_source;
  }

  void ReleaseUnusedPlan() {
    DropResolution();
    if (_prepared.use_count() == 1) {
      _prepared.reset();
    }
  }

  const duckdb::LogicalType* ResolvedShape(
    const duckdb::Identifier& parameter) const {
    const auto* known = irs::FindIn(_resolved_hints, parameter);
    return known && duckdb::GeoType::IsGeo(duckdb::InnermostType(*known))
             ? known
             : nullptr;
  }
  PlanPtr Resolution(const PlanPtr& base, const TypesByName& hints) const {
    return base && base == _prepared && _resolved_hints == hints ? _resolved
                                                                 : nullptr;
  }
  void SetResolution(TypesByName hints, PlanPtr resolved) {
    _resolved_hints = std::move(hints);
    _resolved = std::move(resolved);
  }

  void SetTypeHints(TypesByName hints) { _type_hints = std::move(hints); }
  const TypesByName& TypeHints() const { return _type_hints; }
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

  static bool ReturnsRows(const duckdb::PreparedStatementData& plan) {
    return plan.properties.return_type ==
           duckdb::StatementReturnType::QUERY_RESULT;
  }

  void MarkDescribed(const duckdb::PreparedStatementData& shape) {
    _described = {.types = shape.types,
                  .names = shape.names,
                  .returns_rows = ReturnsRows(shape)};
  }
  const RowShape* Described() const {
    return _described ? &*_described : nullptr;
  }
  bool DescribedShapeMatches(const duckdb::PreparedStatementData& plan) const {
    if (!_described || !plan.properties.bound_all_parameters ||
        (!_described->returns_rows && !ReturnsRows(plan))) {
      return true;
    }
    return _described->returns_rows == ReturnsRows(plan) &&
           absl::c_equal(plan.types, _described->types, SameColumnType) &&
           plan.names == _described->names;
  }

 private:
  void DropResolution() {
    _resolved.reset();
    _resolved_hints.clear();
  }

  Kind _kind = Kind::Unbound;
  std::optional<RowShape> _described;
  std::optional<CursorDeclaration> _declares;
  PlanPtr _prepared;
  PlanPtr _resolved;
  TypesByName _resolved_hints;
  std::unique_ptr<duckdb::SQLStatement> _source;
  TypesByName _type_hints;
  std::vector<uint64_t> _param_oids;
  std::shared_ptr<duckdb::PreparedStatementEntry> _entry;
  std::string _error_text;
  sdb::pg::CommandTag _tag;
};

using StatementPtr = std::shared_ptr<Statement>;

struct BindInfo {
  std::vector<irs::pg::VarFormat> output_formats;
  std::vector<duckdb::Value> param_values;
};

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

enum class PortalState : uint8_t {
  Unstarted,
  Paging,
  Exhausted,
  Done,
};

struct PortalExecution {
  ClosingPending pending;
  std::shared_ptr<WireSinkContext> wire;
  std::unique_ptr<KeptRows> kept;
  PortalState state = PortalState::Unstarted;
};

inline bool IsSuspended(const PortalExecution& execution) {
  return execution.state == PortalState::Paging && !execution.kept;
}

struct Portal {
  StatementPtr stmt;
  PlanPtr plan;
  BindInfo bind_info;
  PortalExecution exec;
  std::unique_ptr<Cursor> cursor;
  std::optional<CursorStep> fetched;
  uint64_t fetched_sent = 0;
  bool bound_after_abort = false;
};

inline bool IsTransaction(const duckdb::SQLStatement* statement) {
  return statement &&
         statement->type == duckdb::StatementType::TRANSACTION_STATEMENT;
}

inline bool IsCommit(const duckdb::SQLStatement* statement) {
  return IsTransaction(statement) &&
         irs::utils::downCast<duckdb::TransactionStatement>(*statement)
             .info.type == duckdb::TransactionType::COMMIT;
}

inline bool EndsBlock(const duckdb::SQLStatement* statement) {
  return IsTransaction(statement) &&
         irs::utils::downCast<duckdb::TransactionStatement>(*statement)
             .info.type != duckdb::TransactionType::BEGIN_TRANSACTION;
}

inline void ResetSlot(StatementPtr& statement) {
  statement = std::make_shared<Statement>();
}
inline void ResetSlot(Portal& portal) { portal = Portal{}; }

template<typename T>
class NamedStore {
 public:
  NamedStore(int missing_code, int duplicate_code, std::string_view noun)
    : _missing_code{missing_code},
      _duplicate_code{duplicate_code},
      _noun{noun} {
    ResetSlot(_anon);
  }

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

  T* Find(std::string_view name) {
    if (name.empty()) {
      return &_anon;
    }
    const auto it = _named.find(name);
    return it == _named.end() ? nullptr : &it->second;
  }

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

  void Undefine(std::string_view name) {
    if (!name.empty()) {
      _named.erase(name);
    }
  }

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

class ProtocolState {
 public:
  ProtocolState()
    : statements(ERRCODE_INVALID_SQL_STATEMENT_NAME,
                 ERRCODE_DUPLICATE_PSTATEMENT, "prepared statement"),
      portals(ERRCODE_INVALID_CURSOR_NAME, ERRCODE_DUPLICATE_CURSOR, "portal") {
  }

  NamedStore<StatementPtr> statements;
  NamedStore<Portal> portals;

  void DropTxnPortals() {
    absl::erase_if(portals.Named(), [](const auto& named) {
      const auto& cursor = named.second.cursor;
      return !cursor || !cursor->held;
    });
    portals.Drop({});
  }

  void Clear() {
    portals.Clear();
    statements.Clear();
  }
};

}  // namespace sdb::network::pg
