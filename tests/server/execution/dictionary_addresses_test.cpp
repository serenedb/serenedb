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

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <numeric>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/object.hpp"
#include "server/execution/dictionary_addresses.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "tests/server/engine_context.hpp"

namespace {

using duckdb::DictionaryAddresses;
using duckdb::idx_t;
using duckdb::LogicalType;
using Entries = std::vector<idx_t>;

Entries CollectNew(DictionaryAddresses& addresses, const Entries& entries,
                   size_t begin = 0) {
  duckdb::SelectionVector rows{entries.size()};
  for (size_t row = 0; row != entries.size(); ++row) {
    rows.set_index(row, entries[row]);
  }
  const auto count = addresses.CollectNew(rows, begin, entries.size());
  Entries collected;
  for (idx_t i = 0; i != count; ++i) {
    collected.push_back(addresses.NewEntries().get_index(i));
  }
  return collected;
}

TEST(DictionaryAddressesTest, EveryEntryIsNewOnce) {
  DictionaryAddresses addresses;
  EXPECT_TRUE(addresses.Start("heroes", 5));
  EXPECT_EQ((Entries{3, 1, 0}), CollectNew(addresses, {3, 1, 3, 0}));
  EXPECT_FALSE(addresses.Start("heroes", 5));
  EXPECT_EQ(Entries{4}, CollectNew(addresses, {1, 4, 0, 4}));
  EXPECT_EQ(Entries{}, CollectNew(addresses, {0, 1, 3, 4}));
  EXPECT_EQ(Entries{2}, CollectNew(addresses, {2, 2}));
  EXPECT_EQ(Entries{}, CollectNew(addresses, {2, 0}));
}

TEST(DictionaryAddressesTest, RowsBeforeTheFirstOneAreNotRead) {
  DictionaryAddresses addresses;
  addresses.Start("heroes", 4);
  EXPECT_EQ(Entries{2}, CollectNew(addresses, {1, 3, 2}, 2));
  EXPECT_EQ((Entries{1, 3}), CollectNew(addresses, {1, 3, 2}));
}

TEST(DictionaryAddressesTest, TheLastNewEntriesAreFoundInManyRows) {
  constexpr size_t kRows = STANDARD_VECTOR_SIZE;
  DictionaryAddresses addresses;
  addresses.Start("heroes", 5000);
  Entries all(5000);
  std::iota(all.begin(), all.end(), idx_t{0});
  for (const idx_t late : {0, 17, 4999}) {
    std::erase(all, late);
  }
  for (size_t begin = 0; begin < all.size(); begin += kRows) {
    const Entries batch(all.begin() + begin,
                        all.begin() + std::min(begin + kRows, all.size()));
    EXPECT_EQ(batch, CollectNew(addresses, batch));
  }
  Entries batch(kRows, 3);
  EXPECT_EQ(Entries{}, CollectNew(addresses, batch));
  batch[5] = 17;
  batch.back() = 17;
  EXPECT_EQ(Entries{}, CollectNew(addresses, batch, kRows));
  EXPECT_EQ(Entries{17}, CollectNew(addresses, batch, 6));
  EXPECT_EQ(Entries{}, CollectNew(addresses, batch));
  EXPECT_EQ(Entries{0}, CollectNew(addresses, {3, 0, 17, 0}));
  batch.front() = 4999;
  batch[1] = 0;
  EXPECT_EQ(Entries{4999}, CollectNew(addresses, batch));
  EXPECT_EQ(Entries{}, CollectNew(addresses, batch));
  EXPECT_TRUE(addresses.Start("few", 6));
  batch[2] = 5;
  batch[3] = 1;
  batch.front() = 4;
  EXPECT_EQ((Entries{4, 0, 5, 1, 3}), CollectNew(addresses, batch));
  EXPECT_TRUE(addresses.Start("items", 4));
  batch.assign(kRows, 2);
  batch.back() = 1;
  EXPECT_EQ((Entries{2, 1}), CollectNew(addresses, batch));
  EXPECT_EQ(Entries{}, CollectNew(addresses, batch));
}

TEST(DictionaryAddressesTest, AnotherIdOrSizeStartsAnew) {
  struct Next {
    std::string_view id;
    size_t size;
  };
  DictionaryAddresses addresses;
  addresses.Start("heroes", 4);
  CollectNew(addresses, {0, 1, 2, 3});
  addresses.Set(2, 7);
  EXPECT_FALSE(addresses.Start("heroes", 4));
  EXPECT_EQ(7, addresses.Get(2));
  for (const auto& [id, size] : {Next{"items", 4}, Next{"items", 6},
                                 Next{"items", 3}, Next{"heroes", 3}}) {
    SCOPED_TRACE(absl::StrCat(size, " ", id));
    EXPECT_TRUE(addresses.Start(id, size));
    EXPECT_EQ((Entries{2, 0}), CollectNew(addresses, {2, 0, 2}));
    EXPECT_EQ(0, addresses.Get(2));
    addresses.Set(2, 7);
  }
}

TEST(DictionaryAddressesTest, AddressesAreCopiedUpToTheFirstNewEntry) {
  DictionaryAddresses addresses;
  addresses.Start("heroes", 4);
  CollectNew(addresses, {0, 2, 3});
  addresses.Set(0, 70);
  addresses.Set(3, 73);
  const Entries entries{3, 2, 0, 1, 3};
  duckdb::SelectionVector rows{entries.size()};
  for (size_t row = 0; row != entries.size(); ++row) {
    rows.set_index(row, entries[row]);
  }
  std::array<uint64_t, 5> copied{};
  EXPECT_EQ(3, addresses.Copy(rows, 0, 5, copied.data()));
  EXPECT_EQ((std::array<uint64_t, 5>{73, 0, 70}), copied);
  EXPECT_EQ(Entries{1}, CollectNew(addresses, entries, 3));
  addresses.Set(1, 71);
  EXPECT_EQ(5, addresses.Copy(rows, 3, 5, copied.data()));
  EXPECT_EQ((std::array<uint64_t, 5>{73, 0, 70, 71, 73}), copied);
}

TEST(DictionaryAddressesTest, NoAddressOutlivesItsDictionary) {
  DictionaryAddresses addresses;
  for (size_t dictionary = 0; dictionary != 70000; ++dictionary) {
    ASSERT_TRUE(addresses.Start(absl::StrCat(dictionary), 3));
    if (dictionary % 4096 < 2 || dictionary > 65530) {
      ASSERT_EQ((Entries{2, 0}), CollectNew(addresses, {2, 0, 2}))
        << dictionary;
      ASSERT_EQ(0, addresses.Get(2));
      addresses.Set(2, 7);
    }
  }
}

TEST(DictionaryAddressesTest, ALargeDictionaryWaitsForItsRows) {
  DictionaryAddresses addresses;
  EXPECT_TRUE(addresses.Affords("few", 100, 10));
  addresses.Start("few", 100);
  EXPECT_FALSE(addresses.Affords("many", 64000, 2000));
  EXPECT_TRUE(addresses.Affords("few", 100, 1));
  EXPECT_TRUE(addresses.Affords("many", 64000, 2000));
  addresses.Start("many", 64000);
  EXPECT_TRUE(addresses.Affords("many", 64000, 1));
  EXPECT_TRUE(addresses.Affords("as many", 64000, 1));
  EXPECT_FALSE(addresses.Affords("more", 128000, 1));
}

TEST(DictionaryAddressesTest, NothingIsKeptWithoutAnIdOrAfterForget) {
  DictionaryAddresses addresses;
  for (size_t batch = 0; batch != 2; ++batch) {
    EXPECT_TRUE(addresses.Start({}, 2));
    EXPECT_EQ(Entries{1}, CollectNew(addresses, {1, 1}));
  }
  for (size_t batch = 0; batch != 2; ++batch) {
    EXPECT_TRUE(addresses.Start("heroes", 2));
    EXPECT_EQ(Entries{1}, CollectNew(addresses, {1, 1}));
    addresses.Forget();
  }
}

TEST(DictionaryAddressesTest, EntriesThatAreLeftOutAreNeverNew) {
  DictionaryAddresses addresses;
  addresses.Start("heroes", 3);
  addresses.LeaveOut(0);
  EXPECT_EQ((Entries{2, 1}), CollectNew(addresses, {0, 2, 0, 1}));
  EXPECT_EQ(Entries{}, CollectNew(addresses, {0, 1, 2}));
}

TEST(DictionaryAddressesTest, GroupsOfDictionariesOfEverySizeAreCounted) {
  constexpr size_t kRows = STANDARD_VECTOR_SIZE;
  struct Batch {
    std::string_view id;
    size_t entries;
    int64_t first_key;
  };
  auto& context = sdb::test::EngineContext();
  auto& allocator = duckdb::BufferAllocator::Get(context);
  const std::vector<LogicalType> types{LogicalType::BIGINT};
  duckdb::GroupedAggregateHashTable table{
    context, allocator, types, std::vector<LogicalType>{},
    std::vector{duckdb::AggregateObject{
      duckdb::BoundAggregateFunction{duckdb::CountStarFun::GetFunction()},
      nullptr, 0, sizeof(int64_t), duckdb::AggregateType::NON_DISTINCT,
      duckdb::PhysicalType::INT64}}};
  std::map<int64_t, size_t> expected;
  for (const auto& [id, entries, first_key] :
       {Batch{"few", 3, 0}, Batch{"many", 5000, 1}, Batch{"few", 3, 0},
        Batch{"few", 10, 0}, Batch{{}, 100, 7}, Batch{{}, 100, 9},
        Batch{{}, 1500, 4000}, Batch{"more", 19999, 0},
        Batch{"most", 199999, 0}, Batch{"too many", 200000, 0},
        Batch{"few", 2, 1000000}}) {
    const auto dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
      LogicalType::BIGINT, entries);
    dictionary->id = id;
    auto* const keys =
      duckdb::FlatVector::GetDataMutable<int64_t>(dictionary->data);
    for (size_t entry = 0; entry != entries; ++entry) {
      keys[entry] = first_key + static_cast<int64_t>(entry);
    }
    duckdb::SelectionVector rows{kRows};
    for (size_t row = 0; row != kRows; ++row) {
      const size_t entry = row * 7919 % entries;
      rows.set_index(row, entry);
      ++expected[keys[entry]];
    }
    duckdb::DataChunk chunk;
    chunk.InitializeEmpty(types);
    chunk.data[0].Dictionary(dictionary, rows, kRows);
    chunk.SetChildCardinality(kRows);
    duckdb::DataChunk payload;
    table.AddChunk(chunk, payload, {0});
  }
  EXPECT_EQ(expected.size(), table.Count());
  const auto key_offset = table.GetLayout().GetOffsets()[0];
  const auto count_offset = table.GetLayout().GetAggrOffset();
  for (const auto* const row : table.AllRows()) {
    const auto key = duckdb::Load<int64_t>(row + key_offset);
    ASSERT_TRUE(expected.contains(key)) << key;
    ASSERT_EQ(expected.at(key), duckdb::Load<int64_t>(row + count_offset))
      << key;
  }
}

}  // namespace
