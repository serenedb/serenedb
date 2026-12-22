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

#include <gtest/gtest.h>

#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>

#include "network/pg/protocol_state.h"

using namespace sdb::network::pg;

namespace {

// A fresh autocommit connection per test; ImplicitTxnState borrows its
// ClientContext (the connection is destroyed at scope end, rolling back
// anything still open).
struct Conn {
  decltype(irs::Runtime::Get().CreateConnection()) handle =
    irs::Runtime::Get().CreateConnection();
  duckdb::ClientContext& context() { return *handle->context; }
  duckdb::TransactionContext& txn() { return handle->context->transaction; }
};

}  // namespace

TEST(NetworkPgImplicitTxn, ArmOnAutocommitOpensTheBlock) {
  Conn c;
  ASSERT_TRUE(c.txn().IsAutoCommit());
  ImplicitTxnState state{c.context()};
  EXPECT_FALSE(state.OpenedByUs());
  state.Arm();
  EXPECT_TRUE(state.OpenedByUs());
  EXPECT_FALSE(state.Explicit());
  EXPECT_FALSE(c.txn().IsAutoCommit());  // SetAutoCommit(false)
  state.Arm();                           // idempotent
  EXPECT_TRUE(state.OpenedByUs());
  EXPECT_FALSE(state.Explicit());
}

TEST(NetworkPgImplicitTxn, ArmYieldsToAUserBegin) {
  Conn c;
  c.txn().SetAutoCommit(false);  // a user BEGIN is already active
  ImplicitTxnState state{c.context()};
  state.Arm();
  EXPECT_FALSE(state.OpenedByUs());  // we did not open it
  EXPECT_TRUE(state.Explicit());
  EXPECT_FALSE(state.ShouldCommitAtSync());
  EXPECT_FALSE(state.ShouldRollback());
}

TEST(NetworkPgImplicitTxn, CommitAndRollbackGuards) {
  Conn c;
  ImplicitTxnState state{c.context()};
  EXPECT_FALSE(state.ShouldCommitAtSync());  // nothing open yet
  EXPECT_FALSE(state.ShouldRollback());
  state.Arm();
  EXPECT_TRUE(state.ShouldCommitAtSync());
  EXPECT_TRUE(state.ShouldRollback());
}

TEST(NetworkPgImplicitTxn, TrackTxnStatement) {
  Conn c;
  ImplicitTxnState state{c.context()};
  c.txn().SetAutoCommit(false);  // a BEGIN left the transaction open
  state.TrackTxnStatement();
  EXPECT_TRUE(state.Explicit());
  EXPECT_FALSE(state.OpenedByUs());
  EXPECT_FALSE(state.Closed());  // a block is open -> portals stay
  c.txn().SetAutoCommit(true);   // a COMMIT/ROLLBACK closed it
  state.TrackTxnStatement();
  EXPECT_FALSE(state.Explicit());
  EXPECT_FALSE(state.OpenedByUs());
  EXPECT_TRUE(state.Closed());  // boundary reached -> portals drop
}

TEST(NetworkPgImplicitTxn, CommitResolvesTheBlock) {
  Conn c;
  ImplicitTxnState state{c.context()};
  state.Arm();
  c.handle->Query("SELECT 1");  // materialise the deferred transaction
  EXPECT_FALSE(state.Commit().has_value());  // nullopt = success
  EXPECT_FALSE(state.OpenedByUs());          // open bit cleared first
  EXPECT_TRUE(c.txn().IsAutoCommit());       // autocommit restored
}

TEST(NetworkPgImplicitTxn, AnErrorRollsOurBlockBackOrAbortsTheUsers) {
  Conn ours;
  ImplicitTxnState implicit{ours.context()};
  EXPECT_FALSE(implicit.RollbackOrAbort());
  implicit.Arm();
  ours.handle->Query("SELECT 1");
  EXPECT_TRUE(implicit.RollbackOrAbort());
  EXPECT_FALSE(implicit.OpenedByUs());
  EXPECT_TRUE(ours.txn().IsAutoCommit());

  Conn users;
  users.handle->Query("BEGIN");
  ImplicitTxnState user_block{users.context()};
  user_block.Arm();
  EXPECT_FALSE(user_block.RollbackOrAbort());
  ASSERT_TRUE(users.txn().HasActiveTransaction());
  EXPECT_TRUE(
    duckdb::ValidChecker::IsInvalidated(users.txn().ActiveTransaction()));
}

TEST(NetworkPgImplicitTxn, RollbackResolvesTheBlock) {
  Conn c;
  ImplicitTxnState state{c.context()};
  state.Arm();
  c.handle->Query("SELECT 1");
  state.Rollback();
  EXPECT_FALSE(state.OpenedByUs());
  EXPECT_TRUE(c.txn().IsAutoCommit());
}
