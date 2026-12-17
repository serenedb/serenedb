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
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include "app/embedded.h"

namespace {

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

TEST(DatabaseDetach, ADropKeepsTheTemporaryCatalogsItWalksOpen) {
  constexpr std::string_view kWalked = "drop_dependents_walked";
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto admin = irs::Runtime::Get().CreateConnection();
  auto created = admin->Query("CREATE DATABASE walked");
  ASSERT_FALSE(created->HasError()) << created->GetError();
  auto session = irs::Runtime::Get().CreateConnection();
  for (const auto* sql : {"USE walked", "CREATE TABLE t (a INTEGER)",
                          "CREATE TEMP VIEW v AS SELECT a FROM t"}) {
    auto result = session->Query(sql);
    ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
  }
  const std::weak_ptr<duckdb::AttachedDatabase> temporary =
    duckdb::ClientData::Get(*session->context).temporary_objects;
  if (!duckdb::FaultPoints::Arm(kWalked)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  std::unique_ptr<duckdb::QueryResult> drop;
  std::thread dropper{[&] {
    drop = admin->Query("DROP DATABASE walked");
    duckdb::FaultPoints::Disarm(kWalked);
  }};
  duckdb::FaultPoints::WaitWhileArmed(kWalked);
  const bool walked =
    duckdb::FaultPoints::Armed(absl::StrCat(kWalked, ":parked"));
  if (walked) {
    session.reset();
    EXPECT_FALSE(temporary.expired());
    duckdb::FaultPoints::Arm(absl::StrCat(kWalked, ":release"));
  }
  dropper.join();
  ASSERT_TRUE(walked) << drop->GetError();
  ASSERT_TRUE(drop->HasError());
  EXPECT_NE(drop->GetError().find("other objects depend on it"),
            std::string::npos)
    << drop->GetError();
  EXPECT_TRUE(temporary.expired());
  auto again = admin->Query("DROP DATABASE walked");
  EXPECT_FALSE(again->HasError()) << again->GetError();
}

}  // namespace
