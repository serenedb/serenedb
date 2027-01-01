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

#include <memory>
#include <string>
#include <vector>

#include "server/catalog/subscription_progress.hpp"

namespace sdb::catalog {
namespace {

TableProgress Table(std::string name, char state, bool gone = false) {
  return {
    .table = {.schema = "public", .name = std::move(name)},
    .state = state,
    .gone = gone,
  };
}

ProgressValue Advanced(const ProgressValue& value, ProgressChange change) {
  return Apply(value, Decide(value, std::move(change)));
}

TEST(ProgressTest, APositionOnlyMovesForwardUnlessItIsAssigned) {
  const ProgressValue value{.position = 50};
  EXPECT_EQ(Advanced(value, {.position = 60}).position, 60);
  EXPECT_EQ(Advanced(value, {.position = 40}).position, 50);
  EXPECT_EQ(Advanced(value, {.position = 40, .assign = true}).position, 40);
  EXPECT_EQ(Advanced(value, {}).position, 50);
}

TEST(ProgressTest, LaterChangesOfATransactionWin) {
  ProgressChange change{.position = 60};
  change.Merge({.position = 55});
  EXPECT_EQ(change.position, 60);
  EXPECT_FALSE(change.assign);
  change.Merge({.position = 10, .assign = true});
  change.Merge({.position = 20});
  EXPECT_EQ(change.position, 20);
  EXPECT_TRUE(change.assign);
  change.Merge({.skip = ProgressSwap<uint64_t>{.expected = 0, .value = 7}});
  change.Merge({.skip = ProgressSwap<uint64_t>{.value = 8}});
  EXPECT_EQ(change.skip->expected, 0);
  EXPECT_EQ(change.skip->value, 8);
}

TEST(ProgressTest, ASwapNeedsTheValueItExpects) {
  const ProgressValue value{.skip = 7};
  const ProgressSwap<uint64_t> done{.expected = 7, .value = 0};
  EXPECT_EQ(Advanced(value, {.skip = done}).skip, 0);
  EXPECT_EQ(Advanced({.skip = 9}, {.skip = done}).skip, 9);
  EXPECT_FALSE(
    Advanced(value, {.enabled = ProgressSwap<bool>{.value = false}}).enabled);
  const auto decided = Decide(value, {.skip = done});
  EXPECT_FALSE(decided.skip->expected);
}

TEST(ProgressTest, TablesAreKeptByName) {
  const auto some =
    Advanced({}, {.tables = {Table("a", 'i'), Table("c", 'i')}});
  const auto more = Advanced(some, {.tables = {Table("b", 'r'), Table("c", 'r'),
                                               Table("d", 'i', true)}});
  ASSERT_TRUE(more.tables);
  EXPECT_EQ(*more.tables,
            (std::vector{Table("a", 'i'), Table("b", 'r'), Table("c", 'r')}));
  EXPECT_EQ(some.tables->size(), 2);
  EXPECT_EQ(more.Find({.schema = "public", .name = "c"})->state, 'r');
  EXPECT_FALSE(more.Find({.schema = "public", .name = "d"}));
  const auto less = Advanced(more, {.tables = {Table("a", 'i', true)}});
  EXPECT_FALSE(less.Find({.schema = "public", .name = "a"}));
  EXPECT_EQ(less.tables->size(), 2);
}

TEST(ProgressTest, ASnapshotSeesThePositionOfItsCommit) {
  Progress progress{ProgressValue{.position = 1}};
  for (const Tick commit : {5, 9}) {
    absl::MutexLock lock{&progress.Mutex()};
    progress.Install(commit, {.position = 10 * commit});
  }
  EXPECT_EQ(progress.At(4).position, 1);
  EXPECT_EQ(progress.At(5).position, 50);
  EXPECT_EQ(progress.At(8).position, 50);
  EXPECT_EQ(progress.At(100).position, 90);
}

}  // namespace
}  // namespace sdb::catalog
