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

#include <absl/synchronization/notification.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/session.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/server/remote/test_source.hpp"

namespace sdb::catalog {
namespace {

class Gate final {
 public:
  void Pass(duckdb::ClientContext& context) {
    if (!_reached.HasBeenNotified()) {
      _reached.Notify();
    }
    absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
    context.Await([&] { return _open.load(); });
  }
  void AwaitReached() { _reached.WaitForNotification(); }
  void Open() {
    _open = true;
    duckdb::ClientContext::Notify();
  }

 private:
  absl::Notification _reached;
  std::atomic<bool> _open{false};
};

class SourceTest : public ::testing::Test {
 protected:
  void SetUp() final {
    Run("CREATE SERVER far FOREIGN DATA WRAPPER test_fdw");
    Run("CREATE TEMP TABLE mine (a bigint)");
  }
  void TearDown() final { Run("DROP SERVER far"); }

  static int Error(duckdb::Connection& connection, std::string_view sql) {
    const auto result = connection.Query(sql);
    return result->HasError()
             ? irs::pg::ToSqlError(result->GetErrorObject()).errcode
             : 0;
  }

  static int64_t Number(duckdb::Connection& connection, std::string_view sql) {
    const auto result = connection.Query(sql);
    EXPECT_FALSE(result->HasError()) << sql << ": " << result->GetError();
    return result->HasError()
             ? -1
             : result->Collection().GetValue(0, 0).GetValue<int64_t>();
  }

  void Run(std::string_view sql) {
    const auto result = connection.Query(sql);
    ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
  }

  std::vector<int64_t> Rows() {
    return remote.With([](const auto& tables) { return tables.at("t").rows; });
  }

  test::TestRemote remote;
  duckdb::Connection connection;
  duckdb::Connection other;
};

TEST_F(SourceTest, ADescriptionIsAskedForOnce) {
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  Run("COMMENT ON SERVER far IS 'far away'");
  EXPECT_EQ(Number(other, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  EXPECT_EQ(remote.Counts().described, 1);
}

TEST_F(SourceTest, AnOldDescriptionIsComparedBeforeItIsUsed) {
  Run("ALTER SERVER far OPTIONS (ADD max_staleness '0 seconds')");
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  const auto first = remote.Counts();

  remote.unchanged = true;
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  EXPECT_EQ(remote.Counts().described, first.described);
  EXPECT_GT(remote.Counts().compared, first.compared);

  remote.unchanged = false;
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  EXPECT_GT(remote.Counts().described, first.described);
}

TEST_F(SourceTest, AListingShowsTheColumnsOfTheLastUse) {
  constexpr std::string_view kColumns =
    "SELECT count(*) FROM sdb_columns() WHERE database_name = 'far'";
  Run("ALTER SERVER far OPTIONS (ADD max_staleness '0 seconds')");
  EXPECT_EQ(Number(connection, kColumns), 0);

  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  const auto used = remote.Counts();
  EXPECT_EQ(Number(other, kColumns), 1);
  EXPECT_EQ(remote.Counts().described, used.described);
  EXPECT_EQ(remote.Counts().compared, used.compared);
}

TEST_F(SourceTest, AMissingNameIsAskedForAgainBeforeTheError) {
  EXPECT_EQ(Error(connection, "SELECT b FROM far.main.t"),
            ERRCODE_UNDEFINED_COLUMN);
  EXPECT_EQ(Error(connection, "SELECT a FROM far.main.u"),
            ERRCODE_UNDEFINED_TABLE);

  remote.With([](auto& tables) {
    tables.at("t").columns.push_back("b");
    tables.emplace("u", test::TestTable{.columns = {"a"}, .rows = {7}});
  });
  EXPECT_EQ(Number(connection, "SELECT sum(b)::bigint FROM far.main.t"), 3);
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.u"), 7);
}

TEST_F(SourceTest, SessionsThatAskAtTheSameTimeShareTheAnswer) {
  Gate gate;
  remote.on_describe = [&](auto& context) { gate.Pass(context); };
  const auto select = [](duckdb::Connection& session) {
    return Number(session, "SELECT sum(a)::bigint FROM far.main.t");
  };
  auto first = std::async(std::launch::async, select, std::ref(connection));
  gate.AwaitReached();
  auto second = std::async(std::launch::async, select, std::ref(other));
  gate.Open();

  EXPECT_EQ(first.get(), 3);
  EXPECT_EQ(second.get(), 3);
  EXPECT_EQ(remote.Counts().described, 1);
}

TEST_F(SourceTest, WhoWaitsForAnAnswerAsksWhenTheOtherIsCancelled) {
  Gate gate;
  std::atomic<bool> waits{true};
  remote.on_describe = [&](auto& context) {
    if (waits.exchange(false)) {
      gate.Pass(context);
    }
  };
  auto first = std::async(std::launch::async, [&] {
    return Error(connection, "SELECT a FROM far.main.t");
  });
  gate.AwaitReached();
  auto second = std::async(std::launch::async, [&] {
    return Number(other, "SELECT sum(a)::bigint FROM far.main.t");
  });
  connection.context->Interrupt();

  EXPECT_EQ(first.get(), ERRCODE_QUERY_CANCELED);
  EXPECT_EQ(second.get(), 3);
  EXPECT_EQ(remote.Counts().described, 2);
}

TEST_F(SourceTest, ASlowServerCanBeCancelled) {
  Gate gate;
  remote.on_read = [&](auto& context) { gate.Pass(context); };
  auto read = std::async(std::launch::async, [&] {
    return Error(connection, "SELECT a FROM far.main.t");
  });
  gate.AwaitReached();
  connection.context->Interrupt();
  EXPECT_EQ(read.get(), ERRCODE_QUERY_CANCELED);
  EXPECT_EQ(remote.Counts().rolled_back, 1);

  remote.on_read = nullptr;
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
}

TEST_F(SourceTest, TheServerCommitsWhileOurTransactionIsStillOpen) {
  Run("BEGIN");
  Run("INSERT INTO mine VALUES (1)");
  Run("INSERT INTO far.main.t VALUES (3), (4)");
  EXPECT_EQ(Rows(), (std::vector<int64_t>{1, 2}));

  bool open = false;
  remote.on_commit = [&](auto& context) {
    open = ConnectionContext::Get(context).Session().InTransactionBlock();
  };
  Run("COMMIT");
  EXPECT_TRUE(open);
  EXPECT_EQ(remote.Counts().committed, 1);
  EXPECT_EQ(Rows(), (std::vector<int64_t>{1, 2, 3, 4}));
  EXPECT_EQ(Number(connection, "SELECT count(*) FROM mine"), 1);
}

TEST_F(SourceTest, ATransactionWritesHereOrToOneServer) {
  Run("CREATE TABLE kept (a bigint)");
  Run("BEGIN");
  Run("INSERT INTO kept VALUES (1)");
  EXPECT_EQ(Error(connection, "INSERT INTO far.main.t VALUES (3)"),
            ERRCODE_FEATURE_NOT_SUPPORTED);
  Run("ROLLBACK");

  Run("BEGIN");
  Run("INSERT INTO far.main.t VALUES (3)");
  EXPECT_EQ(Error(connection, "INSERT INTO kept VALUES (1)"),
            ERRCODE_FEATURE_NOT_SUPPORTED);
  Run("ROLLBACK");

  EXPECT_EQ(remote.Counts().committed, 0);
  EXPECT_EQ(Number(connection, "SELECT count(*) FROM kept"), 0);
  Run("DROP TABLE kept");
}

TEST_F(SourceTest, ARefusedCommitLeavesNothing) {
  Run("BEGIN");
  Run("INSERT INTO mine VALUES (1)");
  Run("INSERT INTO far.main.t VALUES (3)");
  const auto before = remote.Counts();
  remote.on_commit = [](auto&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                    ERR_MSG("somebody else was faster"));
  };
  EXPECT_EQ(Error(connection, "COMMIT"), ERRCODE_T_R_SERIALIZATION_FAILURE);
  remote.on_commit = nullptr;

  EXPECT_EQ(remote.Counts().committed, before.committed + 1);
  EXPECT_EQ(remote.Counts().rolled_back, before.rolled_back + 1);
  EXPECT_EQ(Number(connection, "SELECT count(*) FROM mine"), 0);
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  EXPECT_EQ(remote.Counts().described, before.described + 1);
}

TEST_F(SourceTest, ALostAnswerIsUnknownAndNobodyTriesAgain) {
  Run("BEGIN");
  Run("INSERT INTO mine VALUES (1)");
  Run("INSERT INTO far.main.t VALUES (3)");
  const auto before = remote.Counts();
  remote.answer = CommitResult::Unknown;
  EXPECT_EQ(Error(connection, "COMMIT"),
            ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN);
  remote.answer = CommitResult::Done;

  EXPECT_EQ(remote.Counts().committed, before.committed + 1);
  EXPECT_EQ(Number(connection, "SELECT count(*) FROM mine"), 0);
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
  EXPECT_EQ(remote.Counts().described, before.described + 1);
}

TEST_F(SourceTest, ARollbackSendsNothing) {
  Run("BEGIN");
  Run("INSERT INTO far.main.t VALUES (3)");
  Run("ROLLBACK");
  EXPECT_EQ(remote.Counts().committed, 0);
  EXPECT_EQ(remote.Counts().rolled_back, 1);
  EXPECT_EQ(Rows(), (std::vector<int64_t>{1, 2}));
}

TEST_F(SourceTest, AReadOnlyServerIsNeverAskedToWrite) {
  Run("ALTER SERVER far OPTIONS (ADD read_only 'true')");
  EXPECT_EQ(Error(connection, "INSERT INTO far.main.t VALUES (3)"),
            ERRCODE_READ_ONLY_SQL_TRANSACTION);
  EXPECT_EQ(remote.Counts().opened, 0);
  EXPECT_EQ(Number(connection, "SELECT sum(a)::bigint FROM far.main.t"), 3);
}

TEST_F(SourceTest, WhatASourceLacksIsRefused) {
  EXPECT_EQ(Error(connection, "DROP TABLE far.main.t"),
            ERRCODE_FEATURE_NOT_SUPPORTED);
  EXPECT_EQ(Error(connection, "CREATE TABLE far.main.v AS SELECT 1 AS a"),
            ERRCODE_FEATURE_NOT_SUPPORTED);
}

}  // namespace
}  // namespace sdb::catalog
