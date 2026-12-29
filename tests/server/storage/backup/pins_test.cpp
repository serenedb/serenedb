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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <span>
#include <string>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/catalog/log/log.hpp"
#include "server/storage/backup/pins.hpp"

namespace sdb::catalog {
namespace {

using Segments = std::vector<uint64_t>;
using Files = std::vector<std::string>;

TEST(PinsTest, ASegmentIsHeldWhileAPinListsIt) {
  Pins pins;
  EXPECT_TRUE(pins.Empty());
  pins.Add("a", Segments{1, 2});
  EXPECT_FALSE(pins.Empty());
  pins.Add("b", Segments{2, 3});
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_TRUE(pins.Holds(2));
  EXPECT_TRUE(pins.Holds(3));
  EXPECT_FALSE(pins.Holds(4));
  EXPECT_TRUE(pins.Contains("a"));
  EXPECT_EQ(pins.Names(), (Files{"a", "b"}));

  EXPECT_TRUE(pins.Remove("a").empty());
  EXPECT_FALSE(pins.Holds(1));
  EXPECT_TRUE(pins.Holds(2));
  EXPECT_FALSE(pins.Contains("a"));
  EXPECT_EQ(pins.Names(), (Files{"b"}));
}

TEST(PinsTest, ANameIsReservedOnce) {
  Pins pins;
  EXPECT_TRUE(pins.Reserve("a"));
  EXPECT_FALSE(pins.Reserve("a"));
  EXPECT_TRUE(pins.Contains("a"));
  EXPECT_FALSE(pins.Holds(1));

  pins.Add("a", Segments{1});
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_FALSE(pins.Reserve("a"));

  EXPECT_TRUE(pins.Remove("a").empty());
  EXPECT_TRUE(pins.Reserve("a"));
}

TEST(PinsTest, AddingAPinAgainReplacesItsSegments) {
  Pins pins;
  pins.Add("a", Segments{1});
  pins.Add("a", Segments{2});
  EXPECT_FALSE(pins.Holds(1));
  EXPECT_TRUE(pins.Holds(2));
}

void ExpectFreed(const std::vector<ParkedFiles>& freed, uint64_t id,
                 uint8_t kinds) {
  ASSERT_EQ(freed.size(), 1);
  EXPECT_EQ(freed[0].root, "/root");
  EXPECT_EQ(freed[0].id, id);
  EXPECT_EQ(freed[0].kinds, kinds);
}

TEST(PinsTest, ParkedFilesAreFreedWithTheLastPinThatHoldsThem) {
  Pins pins;
  pins.Add("a", Segments{1, 2});
  pins.Add("b", Segments{2});
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kDocFile), irs::kDocFile);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), irs::kIdxFile);
  EXPECT_EQ(pins.ParkHeld("/root", 2, irs::kDocFile), irs::kDocFile);
  EXPECT_EQ(pins.ParkHeld("/root", 3, irs::kDocFile), 0);

  ExpectFreed(pins.Remove("a"), 1, irs::kDocFile | irs::kIdxFile);
  ExpectFreed(pins.Remove("b"), 2, irs::kDocFile);
  EXPECT_TRUE(pins.Remove("b").empty());
}

TEST(PinsTest, ParkingManySegmentsLeavesTheFilesNothingHolds) {
  constexpr uint8_t kFiles = irs::kSegFile | irs::kIdxFile;
  Pins pins;
  pins.Add("a", Segments{1});
  pins.AddSnapshot({{2, irs::kSegFile}});
  std::vector<irs::ReleasedSegment> segments{
    {1, kFiles}, {2, kFiles}, {3, kFiles}};
  pins.ParkHeld("/root", segments);
  ASSERT_EQ(segments.size(), 2);
  EXPECT_EQ(segments[0].id, 2);
  EXPECT_EQ(segments[0].kinds, irs::kIdxFile);
  EXPECT_EQ(segments[1].id, 3);
  EXPECT_EQ(segments[1].kinds, kFiles);

  ExpectFreed(pins.Remove("a"), 1, kFiles);
  ExpectFreed(pins.ReplaceSnapshot({}), 2, irs::kSegFile);
}

TEST(PinsTest, ASnapshotHoldsItsFilesUntilTheNextOneReplacesIt) {
  constexpr uint8_t kFiles = irs::kSegFile | irs::kColFile;
  Pins pins;
  pins.AddSnapshot({{1, kFiles}, {2, kFiles}});
  EXPECT_TRUE(pins.ReplaceSnapshot({{1, kFiles}, {2, kFiles}}).empty());
  EXPECT_TRUE(pins.Empty());
  EXPECT_TRUE(pins.Names().empty());
  EXPECT_EQ(pins.ParkHeld("/root", 1, kFiles), kFiles);
  EXPECT_EQ(pins.ParkHeld("/root", 3, kFiles), 0);

  pins.AddSnapshot({{2, kFiles}, {3, kFiles}});
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_TRUE(pins.Holds(3));
  ExpectFreed(pins.ReplaceSnapshot({{2, kFiles}, {3, kFiles}}), 1, kFiles);
  EXPECT_FALSE(pins.Holds(1));

  EXPECT_EQ(pins.ParkHeld("/root", 2, kFiles), kFiles);
  ExpectFreed(pins.ReplaceSnapshot({}), 2, kFiles);
  EXPECT_FALSE(pins.Holds(3));
}

TEST(PinsTest, SnapshotsThatFailedHoldTheirFilesUntilOneSucceeds) {
  Pins pins;
  EXPECT_TRUE(
    pins.ReplaceSnapshot({{1, irs::kSegFile}, {4, irs::kSegFile}}).empty());
  pins.AddSnapshot({{2, irs::kSegFile}, {4, irs::kSegFile}});
  pins.AddSnapshot({{3, irs::kSegFile}});
  EXPECT_FALSE(pins.ParkedForUnstored());
  for (const auto id : Segments{1, 2, 3, 4}) {
    EXPECT_EQ(pins.ParkHeld("/root", id, irs::kSegFile), irs::kSegFile);
  }
  EXPECT_TRUE(pins.ParkedForUnstored());
  EXPECT_EQ(pins.ReplaceSnapshot({{3, irs::kSegFile}}).size(), 3);
  EXPECT_FALSE(pins.ParkedForUnstored());
  EXPECT_FALSE(pins.Holds(1));
  EXPECT_FALSE(pins.Holds(2));
  EXPECT_TRUE(pins.Holds(3));
  EXPECT_FALSE(pins.Holds(4));
}

TEST(PinsTest, AFileOfAPinAndTheSnapshotIsFreedByTheLastOfThem) {
  Pins pins;
  pins.Add("a", Segments{1, 2});
  EXPECT_TRUE(
    pins.ReplaceSnapshot({{1, irs::kSegFile}, {2, irs::kSegFile}}).empty());
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kSegFile), irs::kSegFile);
  EXPECT_EQ(pins.ParkHeld("/root", 2, irs::kSegFile), irs::kSegFile);

  EXPECT_TRUE(pins.ReplaceSnapshot({{2, irs::kSegFile}}).empty());
  ExpectFreed(pins.Remove("a"), 1, irs::kSegFile);
  ExpectFreed(pins.ReplaceSnapshot({}), 2, irs::kSegFile);
}

TEST(PinsTest, AReplacedFileGoesWhileAnotherOfItsSegmentIsStillNamed) {
  constexpr uint8_t kReplaced = irs::kSegFile | irs::kIdxFile;
  Pins pins;
  pins.AddSnapshot({{1, kReplaced | irs::kColFile}});
  EXPECT_EQ(pins.ParkHeld("/root", 1, kReplaced), kReplaced);

  ExpectFreed(pins.ReplaceSnapshot({{1, irs::kColFile}}), 1, kReplaced);
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), 0);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile | irs::kColFile),
            irs::kColFile);

  pins.Add("a", Segments{1});
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), irs::kIdxFile);
  EXPECT_TRUE(pins.ReplaceSnapshot({}).empty());
  ExpectFreed(pins.Remove("a"), 1, irs::kIdxFile | irs::kColFile);
}

TEST(PinsTest, LoadReadsEveryPinAndDropsTheUnfinishedAndSessionOnes) {
  const auto root = std::filesystem::temp_directory_path() /
                    absl::StrCat("pins_test_", ::getpid());
  std::filesystem::remove_all(root);
  const auto backups = root / "backups";
  std::filesystem::create_directories(backups);
  const auto fs = duckdb::FileSystem::CreateLocal();
  {
    Log log{*fs, (root / "wal").string(), (root / "snapshot").string()};
    log.Replay(
      [](std::span<uint8_t>, duckdb::StorageVersion) { return Log::Applied{}; },
      [] {});
    const Segments segments{5, 6};
    log.WriteSnapshot({}, 0, segments, {}, false);
    log.Pin((backups / "nightly").string());
    log.Pin((backups / absl::StrCat(kSessionPinPrefix, 7)).string());
  }
  std::ofstream{backups / "weekly.tmp"} << "torn";

  Pins pins;
  pins.Load(*fs, (root / "missing").string());
  EXPECT_TRUE(pins.Names().empty());
  pins.Load(*fs, backups.string());
  EXPECT_EQ(pins.Names(), (Files{"nightly"}));
  EXPECT_TRUE(pins.Holds(5));
  EXPECT_TRUE(pins.Holds(6));
  EXPECT_FALSE(std::filesystem::exists(backups / "weekly.tmp"));
  EXPECT_FALSE(
    std::filesystem::exists(backups / absl::StrCat(kSessionPinPrefix, 7)));
  std::filesystem::remove_all(root);
}

}  // namespace
}  // namespace sdb::catalog
