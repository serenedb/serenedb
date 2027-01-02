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

#include "server/parser/statement/truncate.hpp"

#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/sequence.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/catalog/transaction.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace {

struct Truncation {
  std::vector<Oid> tables;
  std::vector<Oid> sequences;
  std::vector<sdb::catalog::RemoteChange> remote;
  std::vector<std::string> notices;
};

class TruncatedTables final {
 public:
  TruncatedTables(Binder& binder, const TruncateStatement& statement)
    : _binder{binder}, _statement{statement} {
    for (const auto& name : statement.tables) {
      Add(name);
    }
    AddReferencing();
    if (statement.restart_identity) {
      AddSequences();
    }
    _result.tables.reserve(_tables.size());
    for (const auto* table : _tables) {
      Writes(binder, table->header.oid);
      _result.tables.push_back(table->header.oid);
    }
  }

  Truncation Take() && { return std::move(_result); }

 private:
  void Add(const QualifiedName& name) {
    const ObjectName written{name};
    auto found = FindTarget(_binder, {
                                       .type = ObjectType::Table,
                                       .name = written,
                                       .use = AclMode::Truncate,
                                     });
    if (found.server) {
      auto statement = std::make_unique<TruncateStatement>();
      statement->tables.push_back(name);
      statement->restart_identity = _statement.restart_identity;
      statement->cascade = _statement.cascade;
      _result.remote.push_back(ForServer(
        _binder, *found.server, std::move(found.path), std::move(statement)));
    } else if (_seen.insert(found.object->header.oid).second) {
      _tables.push_back(found.object);
    }
  }

  void AddReferencing() {
    const auto& view = _binder.View();
    const auto& role = _binder.CheckAs();
    sdb::catalog::Observer observer{view, role};
    for (size_t i = 0; i < _tables.size(); ++i) {
      const auto& table = *_tables[i];
      const auto oid = table.header.oid;
      const auto& version = view.VersionOf(oid);
      version.ForEachReference(
        oid, Kind::Table, [&](const sdb::catalog::ReferenceKey& key) {
          if (!_seen.insert(key.object).second) {
            return;
          }
          const auto& other = *version.Find(key.object);
          const bool shown = observer.Sees(other);
          if (!_statement.cascade) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
              ERR_MSG("cannot truncate a table referenced in a foreign key "
                      "constraint"),
              ERR_DETAIL(shown
                           ? absl::StrCat("Table \"", other.header.name, "\"")
                           : "Another table",
                         " references \"", table.header.name, "\"."),
              ERR_HINT(shown
                         ? absl::StrCat("Truncate table \"", other.header.name,
                                        "\" at the same time, or use "
                                        "TRUNCATE ... CASCADE.")
                         : ""));
          }
          if (!shown) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
              ERR_MSG("permission denied for another table that references \"",
                      table.header.name, "\""));
          }
          Check(view, role, other, AclMode::Truncate).Require();
          _tables.push_back(&other);
          _result.notices.push_back(absl::StrCat(
            "truncate cascades to table \"", other.header.name, "\""));
        });
    }
  }

  void AddSequences() {
    const Change change{_binder.context, _binder.GetRunScope().get()};
    for (const auto* table : _tables) {
      for (const auto* sequence : OwnedSequences(change, *table)) {
        Check(_binder.View(), _binder.CheckAs(), *sequence, AclMode::Own)
          .Require();
        _result.sequences.push_back(sequence->header.oid);
      }
    }
  }

  Binder& _binder;
  const TruncateStatement& _statement;
  std::vector<const Object*> _tables;
  irs::containers::FlatHashSet<Oid> _seen;
  Truncation _result;
};

}  // namespace

BoundStatement Binder::Bind(TruncateStatement& statement) {
  return BindChange(
    *this, "TRUNCATE",
    [truncation = TruncatedTables{*this, statement}.Take()](Change& change) {
      auto& context = change.Context();
      auto& writes =
        sdb::ConnectionContext::Get(context).Transaction().Writes();
      for (const auto oid : truncation.tables) {
        const auto& table = change.Get(oid);
        const auto store =
          std::static_pointer_cast<sdb::search::Store>(table.running);
        writes.RegisterWriter(store, table, false);
        writes.AddSearchTruncate(context, store);
      }
      for (const auto oid : truncation.sequences) {
        ChangeSequence(change, change.Get(oid), {.restart = true});
      }
      for (const auto& remote : truncation.remote) {
        change.Send(remote);
      }
      for (const auto& notice : truncation.notices) {
        change.Notice(notice);
      }
    });
}

}  // namespace duckdb
