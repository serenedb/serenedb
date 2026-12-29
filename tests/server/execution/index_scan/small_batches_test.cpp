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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/size.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/index_scan/small_batches.hpp"

namespace {

constexpr duckdb::idx_t kSmall = 64;
constexpr duckdb::idx_t kInARow = 8;
constexpr duckdb::idx_t kFirst = 256;
constexpr duckdb::idx_t kFirstPerColumn = 16;
constexpr size_t kNumbers = 40;

using Sizes = std::vector<duckdb::idx_t>;

class SmallBatchesTest : public testing::Test {
 protected:
  SmallBatchesTest() {
    std::vector<duckdb::LogicalType> types{duckdb::LogicalType::BIGINT,
                                           duckdb::LogicalType::VARCHAR};
    types.resize(types.size() + kNumbers, duckdb::LogicalType::HUGEINT);
    _batch.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    _columns.resize(types.size(), true);
  }

  void TearDown() final { Finish(); }

  void Start() {
    _small.emplace(_columns);
    _first = kFirst + kFirstPerColumn * absl::c_count(_columns, true);
    for (duckdb::idx_t i = 0; i != _first; ++i) {
      ASSERT_EQ(Put(1), Sizes{1});
    }
  }

  void Finish() {
    if (_small->Release(_batch)) {
      Read(_taken);
    }
    EXPECT_FALSE(_small->Release(_batch));
    EXPECT_EQ(_put, _taken);
  }

  Sizes Put(duckdb::idx_t rows, size_t text_size = 15) {
    _batch.Reset();
    _batch.SetChildCardinality(rows);
    for (duckdb::idx_t row = 0; row != rows; ++row) {
      const auto id = _put.size() + row;
      _batch.data[0].SetValue(row, duckdb::Value::BIGINT(id));
      _batch.data[1].SetValue(
        row, id % 5 == 3
               ? duckdb::Value{duckdb::LogicalType::VARCHAR}
               : duckdb::Value{absl::StrCat(std::string(text_size, 'x'), id)});
    }
    if (!_columns[1]) {
      duckdb::string_t unread{std::string_view{"a text that nobody reads"}};
      unread.SetPointer(nullptr);
      std::fill_n(
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(_batch.data[1]),
        rows, unread);
    }
    for (size_t column = 2; column != _columns.size(); ++column) {
      ++_puts;
      _batch.data[column].Reference(
        _puts % 3 == 1 ? duckdb::Value{duckdb::LogicalType::HUGEINT}
                       : duckdb::Value::HUGEINT(_puts),
        duckdb::count_t{rows});
    }
    Read(_put);
    Sizes sizes;
    for (bool goes_on = !_small->Keep(_batch, _batch.size()); goes_on;
         goes_on = _small->ReleaseLarge(_batch)) {
      Read(_taken);
      sizes.push_back(_batch.size());
      _batch.Reset();
    }
    EXPECT_EQ(_batch.size(), 0);
    return sizes;
  }

  std::vector<bool> _columns;
  std::optional<sdb::connector::SmallBatches> _small;
  duckdb::idx_t _first = 0;

 private:
  void Read(std::vector<std::string>& rows) {
    for (duckdb::idx_t row = 0; row != _batch.size(); ++row) {
      auto& text = rows.emplace_back();
      for (duckdb::idx_t column = 0; column != _batch.ColumnCount(); ++column) {
        if (_columns[column]) {
          absl::StrAppend(&text, _batch.GetValue(column, row).ToString(), "|");
        }
      }
    }
  }

  duckdb::DataChunk _batch;
  int _puts = 0;
  std::vector<std::string> _put;
  std::vector<std::string> _taken;
};

TEST_F(SmallBatchesTest, EveryRowGoesOnOnceInItsPlace) {
  Start();
  for (duckdb::idx_t i = 0; i != 300; ++i) {
    Put(1 + i * 37 % (kSmall + 6));
  }
}

TEST_F(SmallBatchesTest, RowsStartToWaitLaterInAWideChunk) {
  for (const size_t columns : {_columns.size(), size_t{10}, size_t{1}}) {
    std::fill(_columns.begin() + columns, _columns.end(), false);
    Start();
    EXPECT_EQ(Put(1), Sizes{});
    Finish();
  }
}

TEST_F(SmallBatchesTest, RowsWaitForOneIn32OfTheBatchesBefore) {
  constexpr duckdb::idx_t kBatches = 2000;
  Start();
  auto last = _first;
  for (auto i = _first + 1; i <= kBatches; ++i) {
    if (const auto sizes = Put(1); !sizes.empty()) {
      ASSERT_EQ(sizes, Sizes{i - last});
      ASSERT_EQ(i - last, last / 32);
      last = i;
    }
  }
  EXPECT_GT(last + last / 32, kBatches);
}

TEST_F(SmallBatchesTest, AFullChunkGoesOn) {
  constexpr duckdb::idx_t kFull = STANDARD_VECTOR_SIZE / kSmall;
  Start();
  for (auto i = _first; i != 33 * kFull; ++i) {
    Put(1);
  }
  duckdb::idx_t largest = 0;
  for (duckdb::idx_t i = 0; i != 3 * kFull; ++i) {
    for (const auto rows : Put(kSmall)) {
      largest = std::max(largest, rows);
    }
  }
  EXPECT_EQ(largest, STANDARD_VECTOR_SIZE);
}

TEST_F(SmallBatchesTest, LargeBatchesStartTheCountAgain) {
  Start();
  for (int i = 0; i != 5; ++i) {
    ASSERT_EQ(Put(kSmall + 1), Sizes{kSmall + 1});
    for (duckdb::idx_t j = 1; j != kInARow; ++j) {
      ASSERT_EQ(Put(kSmall), Sizes{kSmall});
    }
  }
  EXPECT_EQ(Put(1), Sizes{});
  EXPECT_EQ(Put(kSmall + 1), (Sizes{1, kSmall + 1}));
}

TEST_F(SmallBatchesTest, WideRowsEndTheWaiting) {
  Start();
  EXPECT_EQ(Put(10, 16384), Sizes{10});
  for (duckdb::idx_t i = 0; i != 200; ++i) {
    ASSERT_EQ(Put(1), Sizes{1});
  }
}

TEST_F(SmallBatchesTest, MuchTextGoesOnBeforeTheChunkIsFull) {
  Start();
  for (int i = 0; i != 2000; ++i) {
    Put(1);
  }
  while (Put(1).empty()) {
  }
  for (int round = 0; round != 3; ++round) {
    duckdb::idx_t batches = 1;
    while (Put(4, 800).empty()) {
      ++batches;
    }
    EXPECT_GE(batches, 16);
    EXPECT_LE(batches, 64);
  }
}

TEST_F(SmallBatchesTest, WideBatchesEndTheWaiting) {
  Start();
  while (Put(1).empty()) {
  }
  Sizes sizes;
  while (sizes.empty()) {
    sizes = Put(51, 300);
  }
  ASSERT_EQ(sizes.size(), 1);
  EXPECT_LT(sizes[0], 16 * 51);
  for (duckdb::idx_t i = 0; i != 200; ++i) {
    ASSERT_EQ(Put(1), Sizes{1});
  }
}

TEST_F(SmallBatchesTest, ColumnsThatStayInTheScanAreNotRead) {
  _columns[1] = false;
  Start();
  for (duckdb::idx_t i = 0; i != 100; ++i) {
    Put(3);
  }
}

}  // namespace
