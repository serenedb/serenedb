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
#include <initializer_list>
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

irs::FilesById Named(std::initializer_list<irs::ReleasedSegment> segments) {
  irs::FilesById named;
  for (const auto& [id, kinds] : segments) {
    irs::SegmentFiles files;
    irs::ForEachSetBit(kinds, [&](uint32_t bit) {
      const auto kind = static_cast<uint8_t>(1U << bit);
      files.Add(kind, id, id * kind, {});
    });
    irs::AddFiles(files, named);
  }
  return named;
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
  pins.AddSnapshot(Named({{2, irs::kSegFile}}));
  std::vector<irs::ReleasedSegment> segments{
    {1, kFiles}, {2, kFiles}, {3, kFiles}};
  pins.ParkHeld("/root", segments);
  ASSERT_EQ(segments.size(), 2);
  EXPECT_EQ(segments[0].id, 2);
  EXPECT_EQ(segments[0].kinds, irs::kIdxFile);
  EXPECT_EQ(segments[1].id, 3);
  EXPECT_EQ(segments[1].kinds, kFiles);

  ExpectFreed(pins.Remove("a"), 1, kFiles);
  ExpectFreed(pins.ReplaceSnapshot({}, 0), 2, irs::kSegFile);
}

TEST(PinsTest, ASnapshotHoldsItsFilesUntilTheNextOneReplacesIt) {
  constexpr uint8_t kFiles = irs::kSegFile | irs::kColFile;
  Pins pins;
  pins.AddSnapshot(Named({{1, kFiles}, {2, kFiles}}));
  EXPECT_TRUE(
    pins.ReplaceSnapshot(Named({{1, kFiles}, {2, kFiles}}), 0).empty());
  EXPECT_TRUE(pins.Empty());
  EXPECT_TRUE(pins.Names().empty());
  EXPECT_EQ(pins.ParkHeld("/root", 1, kFiles), kFiles);
  EXPECT_EQ(pins.ParkHeld("/root", 3, kFiles), 0);

  pins.AddSnapshot(Named({{2, kFiles}, {3, kFiles}}));
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_TRUE(pins.Holds(3));
  ExpectFreed(pins.ReplaceSnapshot(Named({{2, kFiles}, {3, kFiles}}), 0), 1,
              kFiles);
  EXPECT_FALSE(pins.Holds(1));

  EXPECT_EQ(pins.ParkHeld("/root", 2, kFiles), kFiles);
  ExpectFreed(pins.ReplaceSnapshot({}, 0), 2, kFiles);
  EXPECT_FALSE(pins.Holds(3));
}

TEST(PinsTest, SnapshotsThatFailedHoldTheirFilesUntilOneSucceeds) {
  Pins pins;
  EXPECT_TRUE(
    pins.ReplaceSnapshot(Named({{1, irs::kSegFile}, {4, irs::kSegFile}}), 0)
      .empty());
  pins.AddSnapshot(Named({{2, irs::kSegFile}, {4, irs::kSegFile}}));
  pins.AddSnapshot(Named({{3, irs::kSegFile}}));
  EXPECT_FALSE(pins.ParkedForUnstored());
  for (const auto id : Segments{1, 2, 3, 4}) {
    EXPECT_EQ(pins.ParkHeld("/root", id, irs::kSegFile), irs::kSegFile);
  }
  EXPECT_TRUE(pins.ParkedForUnstored());
  EXPECT_EQ(pins.ReplaceSnapshot(Named({{3, irs::kSegFile}}), 0).size(), 3);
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
    pins.ReplaceSnapshot(Named({{1, irs::kSegFile}, {2, irs::kSegFile}}), 0)
      .empty());
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kSegFile), irs::kSegFile);
  EXPECT_EQ(pins.ParkHeld("/root", 2, irs::kSegFile), irs::kSegFile);

  EXPECT_TRUE(pins.ReplaceSnapshot(Named({{2, irs::kSegFile}}), 0).empty());
  ExpectFreed(pins.Remove("a"), 1, irs::kSegFile);
  ExpectFreed(pins.ReplaceSnapshot({}, 0), 2, irs::kSegFile);
}

TEST(PinsTest, AReplacedFileGoesWhileAnotherOfItsSegmentIsStillNamed) {
  constexpr uint8_t kReplaced = irs::kSegFile | irs::kIdxFile;
  Pins pins;
  pins.AddSnapshot(Named({{1, kReplaced | irs::kColFile}}));
  EXPECT_EQ(pins.ParkHeld("/root", 1, kReplaced), kReplaced);

  ExpectFreed(pins.ReplaceSnapshot(Named({{1, irs::kColFile}}), 0), 1,
              kReplaced);
  EXPECT_TRUE(pins.Holds(1));
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), 0);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile | irs::kColFile),
            irs::kColFile);

  pins.Add("a", Segments{1});
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), irs::kIdxFile);
  EXPECT_TRUE(pins.ReplaceSnapshot({}, 0).empty());
  ExpectFreed(pins.Remove("a"), 1, irs::kIdxFile | irs::kColFile);
}

TEST(PinsTest, KeptBytesAreThoseOfTheParkedFilesTheSnapshotNames) {
  constexpr uint8_t kFiles = irs::kSegFile | irs::kColFile;
  Pins pins;
  pins.Add("a", Segments{1, 2});
  pins.AddSnapshot(Named({{2, kFiles}, {3, kFiles}, {4, kFiles}}));
  EXPECT_TRUE(
    pins.ReplaceSnapshot(Named({{2, kFiles}, {3, kFiles}}), 0).empty());
  EXPECT_EQ(pins.KeptBytes(), 0);

  std::vector<irs::ReleasedSegment> pinned{{1, kFiles}, {5, kFiles}};
  EXPECT_FALSE(pins.ParkHeld("/root", pinned));
  EXPECT_EQ(pinned.size(), 1);
  EXPECT_EQ(pins.KeptBytes(), 0);

  std::vector<irs::ReleasedSegment> named{{2, irs::kSegFile},
                                          {3, kFiles | irs::kIdxFile}};
  EXPECT_TRUE(pins.ParkHeld("/root", named));
  ASSERT_EQ(named.size(), 1);
  EXPECT_EQ(named[0].kinds, irs::kIdxFile);
  EXPECT_EQ(pins.KeptBytes(), 2 * irs::kSegFile + 3 * kFiles);
  EXPECT_EQ(pins.ParkHeld("/root", 2, kFiles), kFiles);
  EXPECT_EQ(pins.KeptBytes(), 5 * kFiles);

  pins.AddSnapshot(Named({{6, kFiles}, {7, kFiles}}));
  EXPECT_EQ(pins.ParkHeld("/root", 6, kFiles), kFiles);
  EXPECT_EQ(pins.KeptBytes(), 11 * kFiles);
  ExpectFreed(pins.ReplaceSnapshot(Named({{6, kFiles}, {7, kFiles}}), 0), 3,
              kFiles);
  EXPECT_EQ(pins.KeptBytes(), 6 * kFiles);

  EXPECT_EQ(pins.Remove("a").size(), 2);
  EXPECT_EQ(pins.KeptBytes(), 6 * kFiles);
  ExpectFreed(pins.ReplaceSnapshot({}, 0), 6, kFiles);
  EXPECT_EQ(pins.KeptBytes(), 0);
}

irs::SegmentFiles Written(uint64_t id, uint64_t columns, uint64_t index) {
  irs::SegmentFiles files;
  files.Add(irs::kColFile, id, columns, {});
  files.Add(irs::kIdxFile, id, index, {});
  return files;
}

irs::FilesById ById(std::initializer_list<irs::SegmentFiles> segments) {
  irs::FilesById files;
  for (const auto& segment : segments) {
    irs::AddFiles(segment, files);
  }
  return files;
}

void Merge(Pins& pins, std::initializer_list<irs::SegmentFiles> replaced,
           std::initializer_list<irs::SegmentFiles> added, Tick commit) {
  const auto pointers = [](std::span<const irs::SegmentFiles> segments) {
    std::vector<const irs::SegmentFiles*> out;
    for (const auto& segment : segments) {
      out.push_back(&segment);
    }
    return out;
  };
  pins.MovePending(pointers(replaced), pointers(added), commit);
}

TEST(PinsTest, AWrittenFileIsPendingUntilItIsReleased) {
  constexpr uint8_t kFiles = irs::kColFile | irs::kIdxFile;
  Pins pins;
  pins.AddPending(ById({Written(1, 100, 10), Written(2, 200, 20)}), 5);
  EXPECT_EQ(pins.PendingBytes(), 330);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), 0);
  EXPECT_EQ(pins.PendingBytes(), 320);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), 0);
  EXPECT_EQ(pins.PendingBytes(), 320);

  std::vector<irs::ReleasedSegment> released{{1, irs::kColFile}, {2, kFiles}};
  EXPECT_FALSE(pins.ParkHeld("/root", released));
  EXPECT_EQ(released.size(), 2);
  EXPECT_EQ(pins.PendingBytes(), 0);
  EXPECT_EQ(pins.KeptBytes(), 0);
}

TEST(PinsTest, AStoredSnapshotEndsThePendingFilesOfTheCommitsItCovers) {
  constexpr uint8_t kFiles = irs::kColFile | irs::kIdxFile;
  const auto named = ById({Written(1, 100, 10)});
  Pins pins;
  pins.AddPending(named, 5);
  pins.AddPending(ById({Written(2, 200, 20)}), 6);
  pins.AddSnapshot(named);
  pins.AddPending(ById({Written(3, 300, 30)}), 7);
  EXPECT_EQ(pins.PendingBytes(), 660);
  EXPECT_TRUE(pins.ReplaceSnapshot(named, 6).empty());
  EXPECT_EQ(pins.PendingBytes(), 330);

  EXPECT_EQ(pins.ParkHeld("/root", 1, kFiles), kFiles);
  EXPECT_EQ(pins.PendingBytes(), 330);
  EXPECT_EQ(pins.KeptBytes(), 110);
}

TEST(PinsTest, OnlyFilesTheSnapshotDoesNotNameArePendingAfterAStart) {
  auto indexed = Written(1, 100, 10);
  indexed.Add(irs::kIdxFile, 2, 40, {});
  Pins pins;
  EXPECT_TRUE(pins.ReplaceSnapshot(ById({Written(1, 100, 10)}), 0).empty());
  pins.AddPending(ById({indexed, Written(3, 300, 30)}), 0);
  EXPECT_EQ(pins.PendingBytes(), 370);
  EXPECT_TRUE(pins.ReplaceSnapshot({}, 0).empty());
  EXPECT_EQ(pins.PendingBytes(), 0);
}

TEST(PinsTest, AMergedFileIsPendingWithTheBytesOfThePendingOnesItReplaces) {
  constexpr uint8_t kFiles = irs::kColFile | irs::kIdxFile;
  const auto stored = Written(1, 1000, 100);
  Pins pins;
  EXPECT_TRUE(pins.ReplaceSnapshot(ById({stored}), 1).empty());
  pins.AddPending(ById({Written(2, 200, 20)}), 2);
  Merge(pins, {stored, Written(2, 200, 20)}, {Written(3, 1200, 120)}, 3);
  EXPECT_EQ(pins.PendingBytes(), 220);
  EXPECT_EQ(pins.ParkHeld("/root", 1, kFiles), kFiles);
  EXPECT_EQ(pins.ParkHeld("/root", 2, kFiles), 0);
  EXPECT_EQ(pins.PendingBytes(), 220);
  EXPECT_EQ(pins.KeptBytes(), 1100);

  pins.AddPending(ById({Written(4, 30, 3)}), 4);
  Merge(pins, {Written(3, 1200, 120), Written(4, 30, 3)},
        {Written(5, 150, 50), Written(6, 1000, 100)}, 5);
  EXPECT_EQ(pins.PendingBytes(), 253);
  EXPECT_EQ(pins.ParkHeld("/root", 5, kFiles), 0);
  EXPECT_EQ(pins.PendingBytes(), 53);

  Merge(pins, {Written(6, 1000, 100)}, {Written(7, 40, 4)}, 6);
  EXPECT_EQ(pins.PendingBytes(), 44);
  Merge(pins, {Written(7, 40, 4)}, {}, 7);
  EXPECT_EQ(pins.PendingBytes(), 0);
}

TEST(PinsTest, AMergeOfFilesARunningSnapshotNamesIsNotPending) {
  constexpr uint8_t kFiles = irs::kColFile | irs::kIdxFile;
  const auto named = ById({Written(1, 100, 10)});
  Pins pins;
  pins.AddPending(named, 1);
  pins.AddSnapshot(named);
  pins.AddPending(ById({Written(2, 200, 20)}), 2);
  Merge(pins, {Written(1, 100, 10), Written(2, 200, 20)}, {Written(3, 300, 30)},
        3);
  EXPECT_EQ(pins.PendingBytes(), 330);
  EXPECT_TRUE(pins.ReplaceSnapshot(named, 1).empty());
  EXPECT_EQ(pins.PendingBytes(), 220);
  EXPECT_EQ(pins.ParkHeld("/root", 1, kFiles), kFiles);
  EXPECT_EQ(pins.KeptBytes(), 110);
}

TEST(PinsTest, AnIndexBuildLeavesTheFilesItKeepsPending) {
  const auto written = Written(1, 100, 10);
  auto indexed = Written(1, 100, 10);
  indexed.Add(irs::kIdxFile, 2, 400, {});
  Pins pins;
  pins.AddPending(ById({written}), 1);
  Merge(pins, {written}, {indexed}, 2);
  EXPECT_EQ(pins.PendingBytes(), 110);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kIdxFile), 0);
  EXPECT_EQ(pins.PendingBytes(), 100);
  EXPECT_EQ(pins.ParkHeld("/root", 2, irs::kIdxFile), 0);
  EXPECT_EQ(pins.PendingBytes(), 100);
  EXPECT_EQ(pins.ParkHeld("/root", 1, irs::kColFile), 0);
  EXPECT_EQ(pins.PendingBytes(), 0);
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
    log.Replay([](std::span<uint8_t>, duckdb::StorageVersion) { return false; },
               [] {});
    const Segments segments{5, 6};
    log.WriteSnapshot(0, 0, segments, {}, false);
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
