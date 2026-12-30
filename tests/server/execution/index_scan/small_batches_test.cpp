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
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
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

struct Batch {
  duckdb::idx_t rows = 1;
  size_t text_size = 15;
  bool cancels = false;
};

using Batches = std::vector<Batch>;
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

  size_t First() const {
    return kFirst + kFirstPerColumn * absl::c_count(_columns, true);
  }

  Sizes Run(const Batches& batches) {
    const auto first = First();
    sdb::connector::SmallBatches small{_columns};
    std::vector<std::string> put;
    std::vector<std::string> taken;
    size_t scanned = 0;
    const auto scan = [&] {
      ASSERT_EQ(_batch.size(), 0);
      if (scanned != first + batches.size()) {
        Fill(scanned < first ? Batch{} : batches[scanned - first], put.size());
        Read(put);
        ++scanned;
      }
    };
    Sizes sizes;
    for (;;) {
      _batch.Reset();
      small.Next(_context, _batch, scan);
      if (_batch.size() == 0) {
        break;
      }
      Read(taken);
      sizes.push_back(_batch.size());
    }
    EXPECT_EQ(put, taken);
    EXPECT_GE(sizes.size(), first);
    const auto rest = sizes.begin() + std::min(first, sizes.size());
    EXPECT_EQ(Sizes(sizes.begin(), rest), Sizes(first, 1));
    return {rest, sizes.end()};
  }

  std::vector<bool> _columns;

 private:
  void Fill(const Batch& batch, size_t id) {
    _batch.SetChildCardinality(batch.rows);
    for (duckdb::idx_t row = 0; row != batch.rows; ++row, ++id) {
      _batch.data[0].SetValue(row, duckdb::Value::BIGINT(id));
      _batch.data[1].SetValue(
        row, id % 5 == 3 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{absl::StrCat(
                             std::string(batch.text_size, 'x'), id)});
    }
    if (!_columns[1]) {
      duckdb::string_t unread{std::string_view{"a text that nobody reads"}};
      unread.SetPointer(nullptr);
      std::fill_n(
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(_batch.data[1]),
        batch.rows, unread);
    }
    for (size_t column = 2; column != _columns.size(); ++column) {
      ++_numbers;
      _batch.data[column].Reference(
        _numbers % 3 == 1 ? duckdb::Value{duckdb::LogicalType::HUGEINT}
                          : duckdb::Value::HUGEINT(_numbers),
        duckdb::count_t{batch.rows});
    }
    if (batch.cancels) {
      _context.Interrupt();
    }
  }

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

  duckdb::ClientContext _context;
  duckdb::DataChunk _batch;
  int _numbers = 0;
};

TEST_F(SmallBatchesTest, EveryRowGoesOnOnceInItsPlace) {
  Batches batches(300);
  for (size_t i = 0; i != batches.size(); ++i) {
    batches[i].rows = 1 + i * 37 % (kSmall + 6);
  }
  EXPECT_LT(Run(batches).size(), batches.size());
}

TEST_F(SmallBatchesTest, RowsStartToWaitLaterInAWideChunk) {
  for (const size_t columns : {_columns.size(), size_t{10}, size_t{1}}) {
    std::fill(_columns.begin() + columns, _columns.end(), false);
    EXPECT_EQ(Run(Batches(3)), Sizes{3});
  }
}

TEST_F(SmallBatchesTest, RowsWaitForOneIn32OfTheBatchesBefore) {
  auto sizes = Run(Batches(1000));
  EXPECT_LE(sizes.back(), (First() + 1000) / 32);
  sizes.pop_back();
  auto before = First();
  for (const auto rows : sizes) {
    EXPECT_EQ(rows, before / 32);
    before += rows;
  }
}

TEST_F(SmallBatchesTest, AFullChunkGoesOn) {
  constexpr size_t kFull = STANDARD_VECTOR_SIZE / kSmall;
  Batches batches(33 * kFull - First());
  batches.resize(batches.size() + 3 * kFull, {.rows = kSmall});
  EXPECT_EQ(absl::c_count(Run(batches), STANDARD_VECTOR_SIZE), 2);
}

TEST_F(SmallBatchesTest, LargeBatchesStartTheCountAgain) {
  Batches batches;
  Sizes sizes;
  for (int i = 0; i != 5; ++i) {
    for (duckdb::idx_t j = 0; j != kInARow; ++j) {
      sizes.push_back(kSmall + (j == 0));
      batches.push_back({.rows = sizes.back()});
    }
  }
  batches.insert(batches.end(), {{}, {}, {.rows = kSmall + 1}, {}});
  sizes.insert(sizes.end(), {2, kSmall + 1, 1});
  EXPECT_EQ(Run(batches), sizes);
}

TEST_F(SmallBatchesTest, WideRowsEndTheWaiting) {
  Batches batches(200);
  batches[0] = {.rows = 10, .text_size = 16384};
  Sizes sizes(200, 1);
  sizes[0] = 10;
  EXPECT_EQ(Run(batches), sizes);
}

TEST_F(SmallBatchesTest, MuchTextGoesOnBeforeTheChunkIsFull) {
  constexpr size_t kNarrow = 2000;
  Batches batches(kNarrow);
  batches.resize(kNarrow + 300, {.rows = 4, .text_size = 800});
  auto sizes = Run(batches);
  sizes.pop_back();
  duckdb::idx_t before = 0;
  size_t wide = 0;
  for (const auto rows : sizes) {
    if (before >= kNarrow) {
      EXPECT_GE(rows, 16 * 4);
      EXPECT_LE(rows, 64 * 4);
      ++wide;
    }
    before += rows;
  }
  EXPECT_GE(wide, 3);
}

TEST_F(SmallBatchesTest, WideBatchesEndTheWaiting) {
  Batches batches(15, {.rows = 51, .text_size = 300});
  batches.resize(batches.size() + 200);
  const auto sizes = Run(batches);
  ASSERT_GT(sizes.size(), 200);
  EXPECT_GT(sizes[0], 51);
  EXPECT_LT(sizes[0], 15 * 51);
  EXPECT_EQ(Sizes(sizes.end() - 200, sizes.end()), Sizes(200, 1));
}

TEST_F(SmallBatchesTest, ColumnsThatStayInTheScanAreNotRead) {
  _columns[1] = false;
  EXPECT_LT(Run(Batches(100, {.rows = 3})).size(), 100);
}

TEST_F(SmallBatchesTest, RowsGoOnWhenTheQueryIsCancelled) {
  Batches batches(5);
  batches[2].cancels = true;
  EXPECT_EQ(Run(batches), (Sizes{3, 1, 1}));
}

}  // namespace
