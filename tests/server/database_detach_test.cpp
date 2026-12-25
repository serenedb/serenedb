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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <gtest/gtest.h>

#include <atomic>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include "app/embedded.h"

namespace {

TEST(DatabaseDetach, ObjectCachesFollowTheSelectedDatabase) {
  struct Entry final : duckdb::ObjectCacheEntry {
    duckdb::idx_t GetEstimatedCacheMemory() const final { return 64; }
  };
  auto admin = irs::Runtime::Get().CreateConnection();
  ASSERT_FALSE(admin->Query("CREATE DATABASE cache_a")->HasError());
  ASSERT_FALSE(admin->Query("CREATE DATABASE cache_b")->HasError());
  auto& cache = duckdb::GlobalObjectCache::Get();
  std::weak_ptr<int> dropped;
  {
    auto a = irs::Runtime::Get().CreateConnection();
    auto b = irs::Runtime::Get().CreateConnection();
    ASSERT_FALSE(a->Query("USE cache_a")->HasError());
    ASSERT_FALSE(b->Query("USE cache_b")->HasError());
    const duckdb::GlobalObjectCache::Handle in_a{*a->context};
    const duckdb::GlobalObjectCache::Handle in_b{*b->context};
    dropped = cache.GetOrCreate<int>(in_a, "key", 1);
    EXPECT_FALSE(cache.Get<int>(in_b, "key"));
    cache.Put(in_a, "key", std::make_shared<Entry>());
    cache.Put(in_b, "key", std::make_shared<Entry>());
    EXPECT_EQ(64, cache.EvictToReduceMemory(64, in_b));
    EXPECT_TRUE(cache.Get<Entry>(in_a, "key"));
    EXPECT_FALSE(cache.Get<Entry>(in_b, "key"));
  }
  EXPECT_FALSE(dropped.expired());
  ASSERT_FALSE(admin->Query("DROP DATABASE cache_a")->HasError());
  EXPECT_TRUE(dropped.expired());
  ASSERT_FALSE(admin->Query("DROP DATABASE cache_b")->HasError());
}

TEST(DatabaseDetach,
     ScansCacheSegmentDataInTheInstanceWhateverTheSessionSelects) {
  auto admin = irs::Runtime::Get().CreateConnection();
  for (const auto* sql : {"CREATE DATABASE scan_a", "CREATE DATABASE scan_b"}) {
    auto result = admin->Query(sql);
    ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
  }
  absl::Cleanup drop = [&] {
    admin->Query("DROP DATABASE scan_a");
    admin->Query("DROP DATABASE scan_b");
  };
  auto& cache = duckdb::GlobalObjectCache::Get();
  {
    auto con = irs::Runtime::Get().CreateConnection();
    for (const auto* sql :
         {"USE scan_a",
          "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT USING COMPRESSION "
          "dict_lz4) WITH (compaction_interval = 0)",
          "INSERT INTO t SELECT i, 'value ' || (i % 10) FROM range(20000) "
          "r(i)",
          "VACUUM (FLUSH_TABLE) t", "USE scan_b"}) {
      auto result = con->Query(sql);
      ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
    }
    const auto selected =
      con->context->db->GetDatabaseManager().GetDatabase("scan_b");
    ASSERT_TRUE(selected);
    const duckdb::GlobalObjectCache::Handle instance{*con->context->db};
    const auto before = cache.GetEntryCount(instance);
    for (int i = 0; i != 2; ++i) {
      for (const auto* sql :
           {"SELECT max(s) FROM scan_a.public.t",
            "SELECT count(*) FROM scan_a.public.t WHERE s LIKE '%3'"}) {
        auto result = con->Query(sql);
        ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
      }
    }
    EXPECT_EQ(
      0u, cache.GetEntryCount(duckdb::GlobalObjectCache::Handle{*selected}));
    EXPECT_GT(cache.GetEntryCount(instance), before);
  }
}

TEST(DatabaseDetach, ClosesAfterAReaderDropsItsReference) {
  auto con = irs::Runtime::Get().CreateConnection();
  auto create = con->Query("CREATE DATABASE dx");
  ASSERT_FALSE(create->HasError()) << create->GetError();
  std::shared_ptr<duckdb::AttachedDatabase> owner;
  for (auto& attached :
       duckdb::DatabaseManager::Get(*con->context).GetDatabases()) {
    if (attached->GetName() == "dx") {
      owner = attached;
    }
  }
  ASSERT_TRUE(owner);
  auto drop = con->Query("DROP DATABASE dx");
  ASSERT_FALSE(drop->HasError()) << drop->GetError();
  std::atomic_bool released = false;
  std::thread reader{[&released, reference = owner]() mutable {
    EXPECT_EQ(reference->GetCatalog().GetCatalogType(), "serenedb");
    reference.reset();
    released.store(true, std::memory_order_relaxed);
  }};
  while (!released.load(std::memory_order_relaxed)) {
    std::this_thread::yield();
  }
  owner.reset();
  reader.join();
}

TEST(DatabaseDetach, AnInstanceClosesADatabaseAfterTheCollectorUnpinsIt) {
  constexpr std::string_view kPinned = "catalog_collect_pinned";
  std::optional<duckdb::DuckDB> db{sdb::app::NewInstance()};
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  {
    duckdb::Connection con{*db};
    for (const auto* sql : {"CREATE DATABASE pinned", "USE pinned",
                            "CREATE TABLE t (a INTEGER)"}) {
      auto result = con.Query(sql);
      ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
    }
    if (!duckdb::FaultPoints::Arm(kPinned)) {
      GTEST_SKIP() << "this build has no fault injection";
    }
    auto drop = con.Query("DROP TABLE t");
    ASSERT_FALSE(drop->HasError()) << drop->GetError();
  }
  duckdb::FaultPoints::WaitWhileArmed(kPinned);
  absl::Notification closed;
  std::thread closer{[&] {
    db.reset();
    closed.Notify();
  }};
  EXPECT_FALSE(closed.WaitForNotificationWithTimeout(absl::Milliseconds(200)));
  duckdb::FaultPoints::Arm(absl::StrCat(kPinned, ":release"));
  closer.join();
}

constexpr std::string_view kWalked = "drop_dependents_walked";

std::unique_ptr<duckdb::QueryResult> EndDuringWalk(
  duckdb::Connection& admin, const std::string& statement,
  std::unique_ptr<duckdb::Connection> session) {
  const std::weak_ptr<duckdb::AttachedDatabase> temporary =
    duckdb::ClientData::Get(*session->context).temporary_objects;
  std::unique_ptr<duckdb::QueryResult> result;
  std::thread runner{[&] {
    result = admin.Query(statement);
    duckdb::FaultPoints::Disarm(kWalked);
  }};
  duckdb::FaultPoints::WaitWhileArmed(kWalked);
  const bool parked =
    duckdb::FaultPoints::Armed(absl::StrCat(kWalked, ":parked"));
  if (parked) {
    session.reset();
    EXPECT_FALSE(temporary.expired()) << statement;
    duckdb::FaultPoints::Arm(absl::StrCat(kWalked, ":release"));
  }
  runner.join();
  EXPECT_TRUE(parked) << statement << ": " << result->GetError();
  return result;
}

std::unique_ptr<duckdb::Connection> ViewOn(std::string_view database) {
  auto session = irs::Runtime::Get().CreateConnection();
  for (const auto& sql : {absl::StrCat("CREATE DATABASE ", database),
                          absl::StrCat("CREATE TABLE ", database,
                                       ".public.t (a INTEGER, b INTEGER)"),
                          absl::StrCat("CREATE TEMP VIEW v AS SELECT a FROM ",
                                       database, ".public.t")}) {
    auto result = session->Query(sql);
    EXPECT_FALSE(result->HasError()) << sql << ": " << result->GetError();
    if (result->HasError()) {
      return nullptr;
    }
  }
  return session;
}

TEST(DatabaseDetach, ADropKeepsTheTemporaryCatalogsItWalksOpen) {
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto session = ViewOn("walked");
  ASSERT_TRUE(session);
  const std::weak_ptr<duckdb::AttachedDatabase> temporary =
    duckdb::ClientData::Get(*session->context).temporary_objects;
  if (!duckdb::FaultPoints::Arm(kWalked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  auto admin = irs::Runtime::Get().CreateConnection();
  auto drop = EndDuringWalk(*admin, "DROP DATABASE walked", std::move(session));
  ASSERT_TRUE(drop->HasError());
  EXPECT_NE(drop->GetError().find("other objects depend on it"),
            std::string::npos)
    << drop->GetError();
  EXPECT_TRUE(temporary.expired());
  auto again = admin->Query("DROP DATABASE walked");
  EXPECT_FALSE(again->HasError()) << again->GetError();
}

TEST(DatabaseDetach, ADropColumnKeepsTheTemporaryCatalogsOfItsReadersOpen) {
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto session = ViewOn("cascaded");
  ASSERT_TRUE(session);
  if (!duckdb::FaultPoints::Arm(kWalked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  auto admin = irs::Runtime::Get().CreateConnection();
  auto alter =
    EndDuringWalk(*admin, "ALTER TABLE cascaded.public.t DROP COLUMN a CASCADE",
                  std::move(session));
  EXPECT_FALSE(alter->HasError()) << alter->GetError();
  auto drop = admin->Query("DROP DATABASE cascaded");
  EXPECT_FALSE(drop->HasError()) << drop->GetError();
}

}  // namespace
