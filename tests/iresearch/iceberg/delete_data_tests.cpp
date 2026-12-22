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

#include <atomic>
#include <cstdint>
#include <iresearch/iceberg/core/deletes/iceberg_delete_data.hpp>
#include <memory>
#include <set>
#include <thread>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::IcebergDeleteData;
using duckdb::IcebergDeleteType;
using duckdb::idx_t;

constexpr uint64_t kKey = uint64_t{1} << 32;

std::shared_ptr<IcebergDeleteData> DeleteDataOf(
  IcebergDeleteType type, const std::set<uint64_t>& rows) {
  auto data = std::make_shared<IcebergDeleteData>(type);
  for (const auto row : rows) {
    data->AddRow(static_cast<int64_t>(row));
  }
  return data;
}

std::vector<idx_t> Filtered(duckdb::DeleteFilter& filter, uint64_t start,
                            idx_t count) {
  duckdb::SelectionVector sel;
  const auto kept =
    filter.Filter(static_cast<duckdb::row_t>(start), count, sel);
  std::vector<idx_t> rows(kept);
  for (idx_t i = 0; i < kept; ++i) {
    rows[i] = sel.get_index(i);
  }
  return rows;
}

std::vector<idx_t> Kept(const std::set<uint64_t>& deleted, uint64_t start,
                        idx_t count) {
  std::vector<idx_t> rows;
  for (idx_t i = 0; i < count; ++i) {
    if (!deleted.contains(start + i)) {
      rows.push_back(i);
    }
  }
  return rows;
}

TEST(IcebergDeleteDataTest, FilterKeepsTheRowsThatAreNotDeleted) {
  constexpr uint64_t kDense = 10000;
  constexpr uint64_t kAlternating = 20000;
  constexpr idx_t kVector = STANDARD_VECTOR_SIZE;
  std::set<uint64_t> deleted{
    0,        2047,     2048,     4095,         5000,
    kKey - 2, kKey - 1, 2 * kKey, 2 * kKey + 1, 2 * kKey + 3};
  for (uint64_t row = 100; row < 200; ++row) {
    deleted.insert(row);
  }
  for (uint64_t row = 0; row < kVector; ++row) {
    deleted.insert(kDense + row);
    deleted.insert(kAlternating + row / 2 * 2);
  }
  const std::vector<std::pair<uint64_t, idx_t>> ranges{
    {0, kVector},
    {kVector, kVector},
    {90, 20},
    {150, 10},
    {4096, 1},
    {5000, 1},
    {6000, kVector},
    {kDense, kVector},
    {kDense - 100, kVector},
    {kAlternating, kVector},
    {kAlternating + 1, kVector},
    {kKey - 1000, kVector},
    {kKey - 1, 2},
    {2 * kKey - 5, 10},
    {2 * kKey + 2, 1},
    {3 * kKey - 1, 2},
    {0, 0},
  };

  const auto data = DeleteDataOf(IcebergDeleteType::DELETION_VECTOR, deleted);
  const auto filter = data->ToFilter();
  for (const auto& [start, count] : ranges) {
    SCOPED_TRACE(testing::Message() << count << " rows from " << start);
    EXPECT_EQ(Filtered(*filter, start, count), Kept(deleted, start, count));
  }

  std::atomic_size_t wrong = 0;
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread < 8; ++thread) {
    threads.emplace_back([&, thread] {
      for (size_t i = 0; i < 100 * ranges.size(); ++i) {
        const auto& [start, count] = ranges[(i + thread) % ranges.size()];
        wrong += Filtered(*filter, start, count) != Kept(deleted, start, count);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(wrong, 0);
}

}  // namespace
