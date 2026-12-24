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

#include <iresearch/common/local_file_system.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_directory.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <memory>

#include "tests_shared.hpp"

namespace {

constexpr uint64_t kPart = 7;
constexpr uint8_t kKinds = irs::kColumnFiles;

irs::SegmentEntry Entry(uint64_t part, uint8_t kinds) {
  irs::SegmentEntry entry{.files = {.id = part}, .rows = 1};
  irs::ForEachSetBit(kinds, [&](uint32_t bit) {
    entry.files.Add(static_cast<uint8_t>(1U << bit), part, 1, {});
  });
  return entry;
}

struct Stores {
  duckdb::LocalFileSystem fs;
  std::shared_ptr<irs::SegmentRegistry> registry =
    std::make_shared<irs::SegmentRegistry>();
  std::shared_ptr<irs::ReleasedSegments> a =
    std::make_shared<irs::ReleasedSegments>();
  std::shared_ptr<irs::ReleasedSegments> b =
    std::make_shared<irs::ReleasedSegments>();

  std::shared_ptr<const irs::SegmentDirectory> Directory(
    const std::shared_ptr<irs::ReleasedSegments>& released,
    std::shared_ptr<irs::SegmentRegistry> shared) {
    return std::make_shared<const irs::SegmentDirectory>(
      irs::Runtime::Get().Db(), fs, "root", released,
      std::make_shared<irs::HnswBases>(), false, std::move(shared));
  }

  std::shared_ptr<const irs::Segment> Hold(
    const std::shared_ptr<irs::ReleasedSegments>& released,
    uint64_t part = kPart, uint8_t kinds = kKinds) {
    return std::make_shared<const irs::Segment>(Directory(released, registry),
                                                Entry(part, kinds));
  }
};

}  // namespace

TEST(segment_registry_tests, stores_share_one_part) {
  Stores stores;
  auto first = stores.Hold(stores.a);
  auto second = stores.Hold(stores.b);
  first.reset();
  ASSERT_TRUE(stores.registry->Empty());
  second.reset();
  const auto released = stores.registry->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ(irs::FileName(kPart), released.front().name);
  ASSERT_EQ(kKinds, released.front().kinds);
  ASSERT_TRUE(stores.a->Empty());
  ASSERT_TRUE(stores.b->Empty());
}

TEST(segment_registry_tests, parts_of_one_number_are_released_apart) {
  Stores stores;
  auto columns = stores.Hold(stores.a, kPart, irs::kColumnFiles);
  auto index = stores.Hold(stores.a, kPart, irs::kIndexFiles);
  columns.reset();
  auto released = stores.registry->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ(irs::kColumnFiles, released.front().kinds);
  index.reset();
  released = stores.registry->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ(irs::kIndexFiles, released.front().kinds);
}

TEST(segment_registry_tests, a_store_closed_while_holding_keeps_the_files) {
  Stores stores;
  auto first = stores.Hold(stores.a);
  auto second = stores.Hold(stores.b);
  stores.a->Close();
  first.reset();
  second.reset();
  ASSERT_TRUE(stores.registry->Empty());
}

TEST(segment_registry_tests, a_dropped_store_finishes_while_another_holds) {
  Stores stores;
  auto first = stores.Hold(stores.a);
  auto second = stores.Hold(stores.b);
  bool dropped = false;
  stores.a->Drop([&]() noexcept { dropped = true; });
  ASSERT_FALSE(dropped);
  first.reset();
  ASSERT_TRUE(dropped);
  ASSERT_TRUE(stores.registry->Empty());
  second.reset();
  ASSERT_EQ(1, stores.registry->Take().size());
}

TEST(segment_registry_tests, releasing_the_last_hold_notifies) {
  Stores stores;
  size_t notified = 0;
  stores.registry->OnRelease([&]() noexcept { ++notified; });
  auto first = stores.Hold(stores.a, 1);
  auto second = stores.Hold(stores.b, 2);
  first.reset();
  ASSERT_EQ(1, notified);
  second.reset();
  ASSERT_EQ(2, notified);
  ASSERT_EQ(2, stores.registry->Take().size());
}

TEST(segment_registry_tests, holding_a_queued_part_again_cancels_its_removal) {
  Stores stores;
  stores.Hold(stores.a).reset();
  ASSERT_FALSE(stores.registry->Empty());
  auto again = stores.Hold(stores.b);
  ASSERT_TRUE(stores.registry->Empty());
  again.reset();
  ASSERT_EQ(1, stores.registry->Take().size());
}

TEST(segment_registry_tests, unfinished_files_wait_until_they_can_be_removed) {
  struct RefusingFileSystem final : duckdb::LocalFileSystem {
    void RemoveFiles(const std::vector<std::string>&,
                     duckdb::optional_ptr<duckdb::FileOpener>) final {
      throw duckdb::IOException{"refused"};
    }
  };
  Stores stores;
  RefusingFileSystem refusing;
  const auto abandon = [&](duckdb::FileSystem& fs,
                           std::shared_ptr<irs::SegmentRegistry> registry) {
    irs::FileTracker tracker{fs,     "root",   irs::FileName(kPart),
                             kKinds, stores.a, std::move(registry)};
    tracker.Remove();
  };
  const auto expect_left = [](const std::vector<irs::ReleasedSegment>& left) {
    ASSERT_EQ(1, left.size());
    ASSERT_EQ(irs::FileName(kPart), left.front().name);
    ASSERT_EQ(kKinds, left.front().kinds);
  };
  abandon(stores.fs, stores.registry);
  ASSERT_TRUE(stores.registry->Empty());
  ASSERT_TRUE(stores.a->Empty());
  abandon(refusing, stores.registry);
  ASSERT_TRUE(stores.a->Empty());
  expect_left(stores.registry->Take());
  abandon(refusing, nullptr);
  ASSERT_TRUE(stores.registry->Empty());
  expect_left(stores.a->Take());
}

TEST(segment_registry_tests, stores_read_a_part_under_its_first_cache_id) {
  Stores stores;
  auto first = stores.registry->Acquire(kPart, kKinds);
  auto second = stores.registry->Acquire(kPart, kKinds);
  ASSERT_EQ(10, first->CacheId(10));
  ASSERT_EQ(10, second->CacheId(11));
  ASSERT_EQ(10, first->CacheId(12));
  ASSERT_EQ(13, stores.registry->Acquire(kPart + 1, kKinds)->CacheId(13));
}

TEST(segment_registry_tests, a_part_held_again_takes_a_new_cache_id) {
  Stores stores;
  auto first = stores.registry->Acquire(kPart, kKinds);
  ASSERT_EQ(20, first->CacheId(20));
  first.reset();
  ASSERT_EQ(21, stores.registry->Acquire(kPart, kKinds)->CacheId(21));
}

TEST(segment_registry_tests, without_a_registry_each_reader_has_its_cache_id) {
  constexpr size_t kColumnsPart = 1;
  auto* refs = new irs::SegmentPartRefs{1U << kColumnsPart};
  ASSERT_EQ(30, refs->CacheId(kColumnsPart, 30));
  ASSERT_EQ(31, refs->CacheId(kColumnsPart, 31));
  ASSERT_TRUE(refs->Release(kColumnsPart).last);
}

TEST(segment_registry_tests, without_a_registry_the_store_takes_the_files) {
  Stores stores;
  irs::Segment{stores.Directory(stores.a, nullptr), Entry(kPart, kKinds)};
  ASSERT_TRUE(stores.registry->Empty());
  const auto released = stores.a->Take();
  ASSERT_EQ(1, released.size());
  ASSERT_EQ(irs::FileName(kPart), released.front().name);
}
