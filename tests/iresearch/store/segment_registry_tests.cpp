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

#include <duckdb/common/local_file_system.hpp>
#include <iresearch/store/storage.hpp>
#include <memory>

#include "tests_shared.hpp"

namespace {

constexpr std::string_view kRoot = "root";

struct Tables {
  duckdb::LocalFileSystem fs;
  std::shared_ptr<irs::SegmentRegistry> registry =
    std::make_shared<irs::SegmentRegistry>(fs, kRoot);
  std::shared_ptr<irs::ReleasedSegments> a =
    std::make_shared<irs::ReleasedSegments>();
  std::shared_ptr<irs::ReleasedSegments> b =
    std::make_shared<irs::ReleasedSegments>();

  std::shared_ptr<irs::FileTracker> Hold(
    const std::shared_ptr<irs::ReleasedSegments>& table,
    std::string_view name) {
    return irs::MakeFileTracker(registry, table, fs, kRoot, name, 3, nullptr);
  }
};

}  // namespace

TEST(segment_registry_tests, tables_share_one_segment) {
  Tables tables;
  auto first = tables.Hold(tables.a, "s1");
  auto second = tables.Hold(tables.b, "s1");
  ASSERT_EQ(first->Segment(), second->Segment());
  first.reset();
  ASSERT_TRUE(tables.registry->Empty());
  second.reset();
  const auto released = tables.registry->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ("s1", released.front().name);
  ASSERT_EQ(3, released.front().kinds);
  ASSERT_TRUE(tables.a->Empty());
  ASSERT_TRUE(tables.b->Empty());
}

TEST(segment_registry_tests, a_table_closed_while_holding_keeps_the_files) {
  Tables tables;
  auto first = tables.Hold(tables.a, "s1");
  auto second = tables.Hold(tables.b, "s1");
  tables.a->Close();
  first.reset();
  second.reset();
  ASSERT_TRUE(tables.registry->Empty());
}

TEST(segment_registry_tests, a_dropped_table_finishes_while_another_holds) {
  Tables tables;
  auto first = tables.Hold(tables.a, "s1");
  auto second = tables.Hold(tables.b, "s1");
  bool dropped = false;
  tables.a->Drop(
    [&](std::vector<irs::ReleasedSegment>) noexcept { dropped = true; });
  ASSERT_FALSE(dropped);
  first.reset();
  ASSERT_TRUE(dropped);
  ASSERT_TRUE(tables.registry->Empty());
  second.reset();
  ASSERT_EQ(1, tables.registry->Take().size());
}

TEST(segment_registry_tests, releasing_the_last_holder_notifies) {
  Tables tables;
  size_t notified = 0;
  tables.registry->OnRelease([&]() noexcept { ++notified; });
  auto first = tables.Hold(tables.a, "s1");
  auto second = tables.Hold(tables.b, "s2");
  first.reset();
  ASSERT_EQ(1, notified);
  second.reset();
  ASSERT_EQ(2, notified);
  ASSERT_EQ(2, tables.registry->Take().size());
}

TEST(segment_registry_tests, acquiring_a_queued_segment_cancels_its_removal) {
  Tables tables;
  tables.Hold(tables.a, "s1").reset();
  ASSERT_FALSE(tables.registry->Empty());
  auto again = tables.Hold(tables.b, "s1");
  ASSERT_TRUE(tables.registry->Empty());
  again.reset();
  ASSERT_EQ(1, tables.registry->Take().size());
}

TEST(segment_registry_tests, without_a_registry_the_table_takes_the_files) {
  Tables tables;
  irs::MakeFileTracker(nullptr, tables.a, tables.fs, kRoot, "s1", 3, nullptr)
    .reset();
  ASSERT_TRUE(tables.registry->Empty());
  const auto released = tables.a->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ("s1", released.front().name);
}

TEST(segment_registry_tests, attach_makes_once) {
  Tables tables;
  auto first = tables.Hold(tables.a, "s1");
  auto second = tables.Hold(tables.b, "s1");
  size_t made = 0;
  const auto make = [&] {
    ++made;
    return std::make_shared<const int>(42);
  };
  const auto attached = first->Segment()->Attach(make);
  ASSERT_EQ(attached, second->Segment()->Attach(make));
  ASSERT_EQ(1, made);
}
