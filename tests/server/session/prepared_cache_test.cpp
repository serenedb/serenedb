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

#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_cache.hpp"
#include "server/session/prepared_statement.hpp"

using namespace sdb;

namespace {

using Cache = query::PreparedCache<std::string>;

std::unique_ptr<duckdb::PreparedStatement> Statement(std::string_view sql) {
  return std::make_unique<duckdb::PreparedStatement>(irs::pg::SqlErrorData{
    .errcode = ERRCODE_INTERNAL_ERROR, .errmsg = std::string{sql}});
}

TEST(QueryPreparedCache, HitKeepsTheStatement) {
  Cache cache;
  EXPECT_EQ(cache.Find(std::string_view{"a"}), nullptr);
  auto& a = cache.Insert("a", Statement("a"), 8);
  cache.Insert("b", Statement("b"), 8);
  EXPECT_EQ(cache.Find(std::string_view{"a"}), &a);
  EXPECT_EQ(cache.Size(), 2);
}

TEST(QueryPreparedCache, EvictsTheLeastRecentlyUsed) {
  Cache cache;
  auto& a = cache.Insert("a", Statement("a"), 2);
  cache.Insert("b", Statement("b"), 2);
  EXPECT_EQ(cache.Find(std::string_view{"a"}), &a);
  auto& c = cache.Insert("c", Statement("c"), 2);
  EXPECT_EQ(cache.Size(), 2);
  EXPECT_EQ(cache.Find(std::string_view{"a"}), &a);
  EXPECT_EQ(cache.Find(std::string_view{"c"}), &c);
  EXPECT_EQ(cache.Find(std::string_view{"b"}), nullptr);
}

TEST(QueryPreparedCache, CapacityOneReplaces) {
  Cache cache;
  cache.Insert("a", Statement("a"), 1);
  auto& b = cache.Insert("b", Statement("b"), 1);
  EXPECT_EQ(cache.Size(), 1);
  EXPECT_EQ(cache.Find(std::string_view{"a"}), nullptr);
  EXPECT_EQ(cache.Find(std::string_view{"b"}), &b);
}

TEST(QueryPreparedCache, EraseIfDropsMatchingKeys) {
  Cache cache;
  cache.Insert("t1:insert", Statement("1"), 8);
  cache.Insert("t1:update", Statement("2"), 8);
  auto& kept = cache.Insert("t2:insert", Statement("3"), 8);
  cache.EraseIf([](const std::string& key) { return key.starts_with("t1:"); });
  EXPECT_EQ(cache.Size(), 1);
  EXPECT_EQ(cache.Find(std::string_view{"t1:insert"}), nullptr);
  EXPECT_EQ(cache.Find(std::string_view{"t2:insert"}), &kept);
}

TEST(PreparedStatementTest, APreparedStatementCanOutliveItsConnection) {
  std::optional<duckdb::Connection> con{std::in_place};
  auto statement =
    con->Prepare("SELECT a, a || 'x' AS b FROM (VALUES (1), (2)) t(a)");
  ASSERT_FALSE(statement->HasError()) << statement->GetError();
  con.reset();
  EXPECT_TRUE(statement->Execute({})->HasError());
  statement.reset();
}

}  // namespace
