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

#include <array>
#include <cstdint>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <span>
#include <vector>

#include "search/store_replay.h"

namespace {

irs::DocumentMask Mask(std::span<const irs::doc_id_t> docs) {
  irs::DocumentMaskBuilder builder;
  builder.AddSorted(docs);
  return std::move(builder).Finish();
}

std::unique_ptr<duckdb::DataChunk> Rows(duckdb::idx_t count) {
  auto chunk = std::make_unique<duckdb::DataChunk>();
  chunk->Initialize(duckdb::Allocator::DefaultAllocator(),
                    {duckdb::LogicalType::BIGINT}, count);
  for (duckdb::idx_t row = 0; row != count; ++row) {
    chunk->data[0].SetValue(row,
                            duckdb::Value::BIGINT(static_cast<int64_t>(row)));
  }
  chunk->SetCardinalityUnsafe(count);
  return chunk;
}

sdb::search::LoggedSegment Segment(uint64_t id, uint32_t rows) {
  return {.entry = {.files = {.id = id}, .rows = rows}};
}

struct Replays {
  duckdb::Connection connection{irs::Runtime::Get().Db()};
  duckdb::Catalog& catalog =
    duckdb::Catalog::GetSystemCatalog(*connection.context);
  std::shared_ptr<const std::vector<sdb::connector::ColumnId>> columns =
    std::make_shared<const std::vector<sdb::connector::ColumnId>>(
      std::vector<sdb::connector::ColumnId>{1});
  sdb::search::StoreReplay source;

  sdb::search::StoreReplay Fork() {
    sdb::search::StoreReplay fork;
    fork.ForkFrom(source.Snapshot(1, 2, 0));
    return fork;
  }
};

}  // namespace

TEST(SearchStoreReplay, AForkSharesTheDeletesBeforeIt) {
  Replays replays;
  auto& source = replays.source;
  source.Add(Segment(1, 10));
  constexpr std::array<irs::doc_id_t, 2> kBefore{2, 3};
  source.Delete(1, Mask(kBefore));
  auto fork = replays.Fork();
  constexpr std::array<irs::doc_id_t, 1> kSource{7};
  source.Delete(1, Mask(kSource));
  constexpr std::array<irs::doc_id_t, 1> kFork{5};
  fork.Delete(1, Mask(kFork));

  const auto& mine = source.Segments().at(1);
  const auto& theirs = fork.Segments().at(1);
  ASSERT_TRUE(mine.base);
  ASSERT_EQ(mine.base, theirs.base);
  ASSERT_EQ(2, mine.base->Count());
  ASSERT_EQ(1, mine.deleted.Count());
  ASSERT_EQ(1, theirs.deleted.Count());
  ASSERT_EQ(source.Top(), fork.Top());
  ASSERT_TRUE(fork.Replayed());
}

TEST(SearchStoreReplay, AForkSharesTheRowsItHolds) {
  Replays replays;
  auto& source = replays.source;
  source.Append(replays.catalog, 0, replays.columns, Rows(4));
  auto fork = replays.Fork();
  constexpr std::array<irs::doc_id_t, 1> kFirst{0};
  source.DeleteMemory(0, Mask(kFirst));
  ASSERT_EQ(source.MemoryEnd(), fork.MemoryEnd());

  const auto& mine = source.Cut({});
  const auto& theirs = fork.Cut({});
  ASSERT_EQ(1, mine.size());
  ASSERT_EQ(1, theirs.size());
  const auto& mine_chunk = source.Chunks(mine.front()).front();
  const auto& their_chunk = fork.Chunks(theirs.front()).front();
  ASSERT_EQ(mine_chunk.rows.get(), their_chunk.rows.get());
  ASSERT_EQ(mine_chunk.columns, their_chunk.columns);
  ASSERT_FALSE(mine_chunk.inherited);
  ASSERT_TRUE(their_chunk.inherited);
  ASSERT_EQ(1, mine_chunk.deleted.Count());
  ASSERT_EQ(0, their_chunk.deleted.Count());
}

TEST(SearchStoreReplay, ASnapshotIsReusedUntilTheReplayChanges) {
  Replays replays;
  auto& source = replays.source;
  source.Add(Segment(1, 10));
  const auto first = source.Snapshot(1, 2, 0);
  ASSERT_EQ(first, source.Snapshot(1, 2, 7));
  ASSERT_EQ(first, source.Version(7));
  ASSERT_FALSE(source.Version(8));

  constexpr std::array<irs::doc_id_t, 1> kDoc{4};
  source.Delete(1, Mask(kDoc));
  const auto second = source.Snapshot(1, 2, 8);
  ASSERT_NE(first, second);
  ASSERT_LT(first->sequence, second->sequence);
  ASSERT_EQ(second, source.Version(8));
  ASSERT_EQ(first, source.Version(7));
  auto before = first->state.Copy(false);
  auto after = second->state.Copy(false);
  ASSERT_FALSE(before.Segments().at(1).base);
  ASSERT_EQ(1, after.Segments().at(1).base->Count());
}

TEST(SearchStoreReplay, ACutAtTheSharedEndKeepsTheRowsBothSidesShare) {
  Replays replays;
  auto& source = replays.source;
  source.Append(replays.catalog, 0, replays.columns, Rows(4));
  source.Append(replays.catalog, 4, replays.columns, Rows(4));
  auto fork = replays.Fork();
  source.Append(replays.catalog, 8, replays.columns, Rows(4));
  constexpr std::array<irs::doc_id_t, 4> kFirstChunk{0, 1, 2, 3};
  source.DeleteMemory(0, Mask(kFirstChunk));

  const auto* end = fork.SharedEnd();
  ASSERT_TRUE(end);
  ASSERT_EQ(end, source.Chunks({.begin = 1, .end = 2}).front().rows.get());

  const auto& alone = source.Cut({});
  ASSERT_EQ(1, alone.size());
  ASSERT_EQ(1, alone.front().begin);
  ASSERT_EQ(3, alone.front().end);

  const irs::containers::FlatHashSet<const duckdb::DataChunk*> cuts{end};
  const auto& mine = source.Cut(cuts);
  const auto& theirs = fork.Cut(cuts);
  ASSERT_EQ(2, mine.size());
  ASSERT_EQ(0, mine[0].begin);
  ASSERT_EQ(2, mine[0].end);
  ASSERT_EQ(2, mine[1].begin);
  ASSERT_EQ(3, mine[1].end);
  ASSERT_EQ(1, theirs.size());
  ASSERT_EQ(0, theirs[0].begin);
  ASSERT_EQ(2, theirs[0].end);
}
