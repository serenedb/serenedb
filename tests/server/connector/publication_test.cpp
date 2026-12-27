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

#include "replication/publication.hpp"

namespace sdb::replication {
namespace {

TEST(PublicationTest, AListingSeesWhatCommittedBeforeIt) {
  const PublicationView view{.running = {90, 95}, .next_xid = 100};
  EXPECT_TRUE(view.Sees(3));
  EXPECT_TRUE(view.Sees(94));
  EXPECT_TRUE(view.Sees(99));
  EXPECT_FALSE(view.Sees(90));
  EXPECT_FALSE(view.Sees(95));
  EXPECT_FALSE(view.Sees(100));
  EXPECT_FALSE(view.Sees(1000));
}

TEST(PublicationTest, TransactionIdsWrapAround) {
  const PublicationView view{.running = {4294967290}, .next_xid = 5};
  EXPECT_TRUE(view.Sees(4294967289));
  EXPECT_TRUE(view.Sees(4294967295));
  EXPECT_TRUE(view.Sees(4));
  EXPECT_FALSE(view.Sees(4294967290));
  EXPECT_FALSE(view.Sees(5));
  EXPECT_FALSE(view.Sees(1000));
}

TEST(PublicationTest, ATableTwiceHasDifferentColumns) {
  std::vector<PublishedDefinition> tables{
    {.table = {"public", "b"}},
    {.table = {"other", "b"}},
    {.table = {"public", "a"}},
  };
  SortTables(tables);
  EXPECT_EQ(tables[0].table, (catalog::PublishedTable{"other", "b"}));
  EXPECT_EQ(tables[1].table, (catalog::PublishedTable{"public", "a"}));
  EXPECT_EQ(tables[2].table, (catalog::PublishedTable{"public", "b"}));
  tables.push_back(tables.front());
  EXPECT_ANY_THROW(SortTables(tables));
}

}  // namespace
}  // namespace sdb::replication
