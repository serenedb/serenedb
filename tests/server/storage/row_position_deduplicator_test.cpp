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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <latch>
#include <random>
#include <span>
#include <thread>
#include <vector>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/storage/row_position.hpp"
#include "server/storage/row_position_deduplicator.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace sdb::connector {
namespace {

class View final : public tests::Reader {
 public:
  explicit View(std::span<const irs::doc_id_t> docs) {
    std::vector<irs::WrittenSegment> segments;
    segments.reserve(docs.size());
    for (const auto count : docs) {
      segments.push_back(
        tests::MakeSegment(segments.size() + 1, count, count, 0));
    }
    Add(segments);
  }
};

std::vector<int64_t> Kept(RowPositionDeduplicator& seen,
                          std::span<const uint64_t> positions,
                          bool selected = false) {
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(),
                   {duckdb::LogicalType::BIGINT}, positions.size());
  auto* values = duckdb::FlatVector::GetDataMutable<int64_t>(chunk.data[0]);
  const auto place = [&](size_t i) {
    return selected ? positions.size() - 1 - i : i;
  };
  for (size_t i = 0; i != positions.size(); ++i) {
    values[place(i)] = static_cast<int64_t>(positions[i]);
  }
  chunk.SetCardinalityUnsafe(positions.size());
  if (selected) {
    duckdb::SelectionVector sel{positions.size()};
    for (size_t i = 0; i != positions.size(); ++i) {
      sel.set_index(i, place(i));
    }
    chunk.Slice(sel, positions.size());
  }
  const auto kept = seen.Register(chunk, 0);
  EXPECT_EQ(kept, chunk.size());
  std::vector<int64_t> result;
  for (duckdb::idx_t i = 0; i != chunk.size(); ++i) {
    result.push_back(chunk.GetValue(0, i).GetValue<int64_t>());
  }
  return result;
}

std::vector<int64_t> Ints(std::span<const uint64_t> positions) {
  return {positions.begin(), positions.end()};
}

TEST(RowPositionDeduplicatorTest, KeepsTheFirstSightOfEachPosition) {
  const View view{{10, 10}};
  RowPositionDeduplicator seen{view};
  const uint64_t first[] = {MakeRowPosition(0, 3), MakeRowPosition(1, 3),
                            MakeRowPosition(0, 3), MakeRowPosition(0, 1)};
  const uint64_t first_kept[] = {MakeRowPosition(0, 3), MakeRowPosition(1, 3),
                                 MakeRowPosition(0, 1)};
  EXPECT_EQ(Kept(seen, first), Ints(first_kept));
  const uint64_t second[] = {MakeRowPosition(1, 3), MakeRowPosition(1, 9),
                             MakeRowPosition(0, 1)};
  const uint64_t second_kept[] = {MakeRowPosition(1, 9)};
  EXPECT_EQ(Kept(seen, second), Ints(second_kept));
  EXPECT_TRUE(Kept(seen, second).empty());
}

TEST(RowPositionDeduplicatorTest, RunsAcrossWordsAndPages) {
  constexpr irs::doc_id_t kDocs = 3 * 65536;
  const View view{{kDocs}};
  RowPositionDeduplicator seen{view};
  std::vector<uint64_t> run;
  for (irs::doc_id_t doc = 65536 - 100; doc != 65536 + 100; ++doc) {
    run.push_back(MakeRowPosition(0, doc));
  }
  EXPECT_EQ(Kept(seen, run), Ints(run));
  std::vector<uint64_t> wider;
  std::vector<uint64_t> wider_kept;
  for (irs::doc_id_t doc = 65536 - 130; doc != 65536 + 130; ++doc) {
    wider.push_back(MakeRowPosition(0, doc));
    if (doc < 65536 - 100 || doc >= 65536 + 100) {
      wider_kept.push_back(MakeRowPosition(0, doc));
    }
  }
  EXPECT_EQ(Kept(seen, wider), Ints(wider_kept));
  const uint64_t edges[] = {
    MakeRowPosition(0, 0), MakeRowPosition(0, kDocs - 1), MakeRowPosition(0, 0),
    MakeRowPosition(0, kDocs - 1)};
  const uint64_t edges_kept[] = {MakeRowPosition(0, 0),
                                 MakeRowPosition(0, kDocs - 1)};
  EXPECT_EQ(Kept(seen, edges), Ints(edges_kept));
}

TEST(RowPositionDeduplicatorTest, KeepsWhatASetKeeps) {
  const irs::doc_id_t docs[] = {70'000, 300};
  const View view{docs};
  RowPositionDeduplicator seen{view};
  irs::containers::FlatHashSet<uint64_t> known;
  std::mt19937 random{7};
  for (size_t batch = 0; batch != 400; ++batch) {
    std::vector<uint64_t> positions;
    while (positions.size() < 1000) {
      const uint32_t segment = random() % std::size(docs);
      irs::doc_id_t doc = random() % docs[segment];
      const auto step = random() % 3;
      for (auto rows = random() % 200; rows != 0 && doc < docs[segment];
           --rows, doc += step) {
        positions.push_back(MakeRowPosition(segment, doc));
      }
    }
    std::vector<int64_t> kept;
    for (const auto position : positions) {
      if (known.insert(position).second) {
        kept.push_back(static_cast<int64_t>(position));
      }
    }
    EXPECT_EQ(Kept(seen, positions, batch % 2 == 0), kept);
  }
}

TEST(RowPositionDeduplicatorTest, ThreadsKeepEachPositionOnce) {
  constexpr irs::doc_id_t kDocs = 200'000;
  const irs::doc_id_t docs[] = {kDocs, kDocs / 2, 7};
  const View view{docs};
  RowPositionDeduplicator seen{view};
  std::vector<uint64_t> all;
  for (uint32_t segment = 0; segment != std::size(docs); ++segment) {
    for (irs::doc_id_t doc = 0; doc < docs[segment]; ++doc) {
      all.push_back(MakeRowPosition(segment, doc));
    }
  }
  constexpr size_t kThreads = 8;
  constexpr size_t kChunk = 2048;
  std::vector<std::vector<int64_t>> kept(kThreads);
  std::vector<std::thread> threads;
  for (size_t t = 0; t != kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937_64 random{t};
      auto mine = all;
      for (size_t i = 0; i < mine.size(); i += kChunk) {
        const auto end = std::min(mine.size(), i + kChunk);
        if (random() % 2 == 0) {
          std::shuffle(mine.begin() + i, mine.begin() + end, random);
        }
      }
      for (size_t i = 0; i < mine.size(); i += kChunk) {
        const auto end = std::min(mine.size(), i + kChunk);
        auto part = Kept(seen, std::span{mine}.subspan(i, end - i));
        kept[t].insert(kept[t].end(), part.begin(), part.end());
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<int64_t> merged;
  for (const auto& part : kept) {
    merged.insert(merged.end(), part.begin(), part.end());
  }
  absl::c_sort(merged);
  EXPECT_EQ(merged, Ints(all));
}

TEST(RowPositionDeduplicatorTest, ThreadsRaceToAllocateTheSamePages) {
  constexpr uint32_t kPages = 512;
  constexpr irs::doc_id_t kPageDocs = 1 << 16;
  const View view{{kPages * kPageDocs}};
  RowPositionDeduplicator seen{view};
  std::vector<uint64_t> positions;
  for (uint32_t page = 0; page != kPages; ++page) {
    positions.push_back(MakeRowPosition(0, page * kPageDocs + 1));
  }
  constexpr size_t kThreads = 16;
  std::latch start{kThreads};
  std::vector<std::vector<int64_t>> kept(kThreads);
  std::vector<std::thread> threads;
  for (size_t t = 0; t != kThreads; ++t) {
    threads.emplace_back([&, t] {
      start.arrive_and_wait();
      kept[t] = Kept(seen, positions);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  std::vector<int64_t> merged;
  for (const auto& part : kept) {
    merged.insert(merged.end(), part.begin(), part.end());
  }
  absl::c_sort(merged);
  EXPECT_EQ(merged, Ints(positions));
}

TEST(RowPositionDeduplicatorTest, PositionsHoldEachKeptPositionOnce) {
  const uint32_t segments[] = {0, 1, 5, 9};
  const irs::doc_id_t docs[] = {0,     1,     63,    64,     65535,
                                65536, 65537, 70000, 200000, 3999999};
  const View view{std::vector<irs::doc_id_t>(10, 4000000)};
  RowPositionDeduplicator seen{view};
  std::vector<uint64_t> positions;
  for (const auto segment : segments) {
    for (const auto doc : docs) {
      positions.push_back(MakeRowPosition(segment, doc));
    }
  }
  EXPECT_EQ(Kept(seen, positions), Ints(positions));
  EXPECT_TRUE(Kept(seen, positions).empty());
  auto removal = std::move(seen).Positions();
  EXPECT_FALSE(removal.Empty());
  for (const auto segment : segments) {
    const auto mask = std::move(removal.Group(segment)).Finish();
    std::vector<irs::doc_id_t> read(mask.Count());
    irs::DocumentMask::Cursor cursor{mask};
    ASSERT_EQ(read.size(), cursor.Read(read));
    EXPECT_EQ((std::vector<irs::doc_id_t>{std::begin(docs), std::end(docs)}),
              read)
      << segment;
  }
  EXPECT_TRUE(std::move(removal.Group(2)).Finish().Empty());
}

TEST(RowPositionDeduplicatorTest, NothingSeenIsNoRemoval) {
  const View view{{5, 5, 5}};
  RowPositionDeduplicator seen{view};
  EXPECT_TRUE(std::move(seen).Positions().Empty());
}

}  // namespace
}  // namespace sdb::connector
