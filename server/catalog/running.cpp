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

#include "server/catalog/running.hpp"

#include <utility>

#include "iresearch/io/files/path.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/app/job_scheduler.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/subscription_progress.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/catalog/transactions.hpp"
#include "server/remote/source.hpp"
#include "server/replication/subscription_engine.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"

namespace sdb::catalog {
namespace {

template<typename T>
T Restored(irs::containers::FlatHashMap<Oid, T>& values, Oid oid, T missing) {
  const auto it = values.find(oid);
  return it == values.end() ? std::move(missing) : std::move(it->second);
}

std::shared_ptr<Running> MakePlain(const Object& object) {
  switch (object.header.kind) {
    case Kind::Tablespace:
      return std::make_shared<Location>(
        object.header.oid, object.As<TablespaceDefinition>().location);
    case Kind::Server:
      return std::make_shared<RunningServer>();
    case Kind::Secret:
      return std::make_shared<SecretValues>();
    case Kind::Dictionary:
      return std::make_shared<pg::Dictionary>();
    default:
      return nullptr;
  }
}

const Location* LocationOf(const CatalogVersion& version,
                           const Object& relation) {
  if (Transactions::Get().Directory().InMemory() ||
      IsSession(relation.header.oid)) {
    return nullptr;
  }
  const auto tablespace = TablespaceOf(
    [&](Oid oid) -> const Object& { return *version.Find(oid); }, relation);
  return IsBuiltin(tablespace)
           ? nullptr
           : &version.Find(tablespace)->RunningAs<Location>();
}

std::shared_ptr<search::Store> MakeStore(const CatalogVersion& version,
                                         const Object& relation) {
  const auto* location = LocationOf(version, relation);
  return std::make_shared<search::Store>(relation.header.oid,
                                         StorePathOf(version, relation), false,
                                         search::MakeLayout(version, relation),
                                         location ? location->Use() : nullptr);
}

}  // namespace

bool HasStore(const CatalogVersion& version, const Object& object) {
  return object.header.kind == Kind::Table ||
         (object.header.kind == Kind::Index &&
          version.Find(object.header.parent)->header.kind == Kind::View);
}

Oid TablespaceOf(absl::FunctionRef<const Object&(Oid)> find,
                 const Object& relation) {
  const auto* table = relation.If<TableDefinition>();
  if (const auto own =
        table ? table->tablespace : relation.As<IndexDefinition>().tablespace;
      own != 0) {
    return own;
  }
  const auto* place = &relation;
  while (place->header.kind != Kind::Database) {
    place = &find(place->header.parent);
  }
  return place->As<DatabaseDefinition>().tablespace;
}

std::string StorePathOf(const CatalogVersion& version, const Object& relation) {
  const auto& directory = Transactions::Get().Directory();
  if (directory.InMemory() || IsSession(relation.header.oid)) {
    return {};
  }
  const auto* location = LocationOf(version, relation);
  return StoreDirOf(location ? location->Path() : directory.directory);
}

std::shared_ptr<Running> MakeRunning(duckdb::ClientContext& context,
                                     const CatalogVersion& version,
                                     const Object& object) {
  const auto oid = object.header.oid;
  switch (object.header.kind) {
    case Kind::Table:
    case Kind::Index: {
      if (!HasStore(version, object)) {
        return nullptr;
      }
      RequireStoreDir(StorePathOf(version, object));
      if (const auto* location = LocationOf(version, object);
          location && !duckdb::Path::IsRemote(location->Path())) {
        location->Claim();
      }
      return MakeStore(version, object);
    }
    case Kind::Sequence: {
      const auto& definition = object.As<SequenceDefinition>();
      return std::make_shared<Counter>(definition.counter, StartOf(definition),
                                       false);
    }
    case Kind::Origin:
      return std::make_shared<Progress>(ProgressValue{});
    case Kind::Subscription:
      return std::make_shared<replication::SubscriptionState>(oid,
                                                              ProgressValue{});
    case Kind::Job:
      return MakeJob(&context, oid);
    default:
      return MakePlain(object);
  }
}

std::shared_ptr<Running> RestoreRunning(const CatalogVersion& version,
                                        const Object& object,
                                        LogContents& contents) {
  const auto oid = object.header.oid;
  switch (object.header.kind) {
    case Kind::Table:
    case Kind::Index: {
      if (!HasStore(version, object)) {
        return nullptr;
      }
      auto store = MakeStore(version, object);
      if (const auto it = contents.rows.find(oid); it != contents.rows.end()) {
        store->Replay() = std::move(it->second);
      }
      return store;
    }
    case Kind::Sequence: {
      const auto& definition = object.As<SequenceDefinition>();
      return std::make_shared<Counter>(
        definition.counter,
        Restored(contents.counters, definition.counter, StartOf(definition)),
        true);
    }
    case Kind::Origin:
      return std::make_shared<Progress>(
        Restored(contents.progress, oid, ProgressValue{}));
    case Kind::Subscription:
      return std::make_shared<replication::SubscriptionState>(
        oid, Restored(contents.progress, oid, ProgressValue{}));
    case Kind::Job:
      return MakeJob(nullptr, oid);
    default:
      return MakePlain(object);
  }
}

}  // namespace sdb::catalog
