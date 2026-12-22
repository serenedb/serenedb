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

#include <atomic>
#include <cstdint>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/index/rows_ahead.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "index_dir.hpp"
#include "store/simulated_object_store.hpp"
#include "tests_param.hpp"
#include "tests_shared.hpp"

namespace {

using Rows = std::vector<uint64_t>;

constexpr uint64_t kBlock = duckdb::ExternalFileCache::DEFAULT_BLOCK_SIZE;
constexpr uint64_t kBlockRows = 100;
constexpr uint64_t kBlocks = 64;
constexpr uint64_t kEveryByte = kBlocks * kBlock;

std::string Root() {
  static std::atomic<uint64_t> count{0};
  return absl::StrCat(irs::SimulatedObjectStore::kPrefix, "bucket/rows-",
                      count.fetch_add(1, std::memory_order_relaxed));
}

class RowsAheadTest : public ::testing::Test {
 protected:
  void SetUp() final {
    const std::vector<irs::byte_type> block(kBlock, 0x5A);
    auto out = _dir.Create("blocks");
    for (uint64_t i = 0; i != kBlocks; ++i) {
      out->WriteData(block.data(), block.size());
    }
    out->Close();
    auto& cache = duckdb::ExternalFileCache::Get(irs::Runtime::Get().Db());
    cache.SetEnabled(false);
    cache.SetEnabled(true);
    _file = _dir.Open("blocks", duckdb::MappedFileAccess::NORMAL);
    _store.ResetRequests();
  }

  void Start(Rows found, uint64_t end, uint64_t bytes, uint64_t max_bytes) {
    _ahead.Start(*_file, {.next =
                            [this, found = std::move(found)](uint64_t& row) {
                              ++_looked_up;
                              const auto it = absl::c_lower_bound(found, row);
                              row = it == found.end()
                                      ? std::numeric_limits<uint64_t>::max()
                                      : *it;
                              return true;
                            },
                          .end = end,
                          .bytes = bytes,
                          .max_bytes = max_bytes});
  }

  void StartEveryRow(uint64_t end, uint64_t bytes, uint64_t max_bytes) {
    _ahead.Start(*_file, {.next = [](uint64_t&) { return true; },
                          .end = end,
                          .bytes = bytes,
                          .max_bytes = max_bytes});
  }

  Rows Ask(uint64_t anchor, const duckdb::SelectionVector& sel = {},
           duckdb::idx_t rows = 1) {
    Rows listed;
    _ahead.Ask(anchor, sel, rows,
               [&](uint64_t row, std::vector<duckdb::FileRange>& out) {
                 listed.push_back(row);
                 const auto block = row / kBlockRows;
                 out.push_back({.offset = block * kBlock, .size = kBlock});
                 return (block + 1) * kBlockRows;
               });
    return listed;
  }

  void Read(const Rows& rows) const {
    for (const auto row : rows) {
      EXPECT_EQ(0x5A, *_file->Pin(row / kBlockRows * kBlock, kBlock).Ptr());
    }
  }

  uint64_t Requests() const { return _store.Requests().get; }

  irs::SimulatedObjectStore& _store = tests::ObjectStore();
  irs::RowsAhead _ahead;
  std::shared_ptr<duckdb::InputFile> _file;
  size_t _looked_up = 0;

 private:
  tests::IndexDir _dir{irs::Runtime::Get().Db(), Root()};
};

TEST_F(RowsAheadTest, nothing_is_asked_for_before_the_start) {
  EXPECT_FALSE(_ahead.Passed(0));
  StartEveryRow(1000, kEveryByte, kEveryByte);
  EXPECT_TRUE(_ahead.Passed(0));
  _ahead.Reset();
  EXPECT_FALSE(_ahead.Passed(0));
}

TEST_F(RowsAheadTest, the_blocks_of_found_rows_are_asked_for_together) {
  Start({5, 150, 155, 2000, 6300}, 6400, kEveryByte, kEveryByte);
  EXPECT_EQ((Rows{5, 150, 2000, 6300}), Ask(5));
  Read({6300, 5, 2000, 155});
  EXPECT_EQ(3, Requests());
  EXPECT_FALSE(_ahead.Passed(6399));
  EXPECT_TRUE(_ahead.Passed(6400));
}

TEST_F(RowsAheadTest, rows_in_memory_are_not_looked_up) {
  Read({5, 150});
  ASSERT_EQ(2, Requests());
  Start({5, 150, 300}, 6400, kEveryByte, kEveryByte);
  EXPECT_EQ((Rows{5}), Ask(5));
  EXPECT_FALSE(_ahead.Passed(99));
  EXPECT_TRUE(_ahead.Passed(100));
  EXPECT_EQ((Rows{150}), Ask(150));
  EXPECT_EQ(0, _looked_up);
  EXPECT_EQ(2, Requests());
  EXPECT_EQ((Rows{300}), Ask(300));
  EXPECT_EQ(1, _looked_up);
}

TEST_F(RowsAheadTest, a_window_asks_for_the_blocks_of_its_rows) {
  _ahead.Start(*_file);
  duckdb::SelectionVector sel{4};
  for (duckdb::idx_t i = 0; const auto row : {0, 10, 150, 990}) {
    sel.set_index(i++, row);
  }
  EXPECT_EQ((Rows{1000, 1150, 1990}), Ask(1000, sel, 4));
  EXPECT_FALSE(_ahead.Passed(1999));
  EXPECT_TRUE(_ahead.Passed(2000));
}

TEST_F(RowsAheadTest, rows_not_known_ahead_are_asked_for_when_they_come) {
  _ahead.Start(*_file, {.next =
                          [this](uint64_t&) {
                            ++_looked_up;
                            return false;
                          },
                        .end = 6400,
                        .bytes = kEveryByte,
                        .max_bytes = kEveryByte});
  EXPECT_EQ((Rows{5}), Ask(5));
  EXPECT_FALSE(_ahead.Passed(99));
  EXPECT_TRUE(_ahead.Passed(100));
  EXPECT_EQ((Rows{150}), Ask(150));
  EXPECT_FALSE(_ahead.Passed(199));
  EXPECT_TRUE(_ahead.Passed(200));
  EXPECT_EQ(1, _looked_up);
}

TEST_F(RowsAheadTest, the_next_rows_are_asked_for_halfway) {
  StartEveryRow(1200, 4 * kBlock, 4 * kBlock);
  EXPECT_EQ((Rows{0, 100, 200, 300, 400}), Ask(0));
  EXPECT_FALSE(_ahead.Passed(199));
  EXPECT_TRUE(_ahead.Passed(200));
  EXPECT_EQ((Rows{500, 600, 700, 800}), Ask(200));
  EXPECT_FALSE(_ahead.Passed(599));
  EXPECT_TRUE(_ahead.Passed(600));
  EXPECT_EQ((Rows{900, 1000, 1100}), Ask(600));
  EXPECT_FALSE(_ahead.Passed(1199));
}

TEST_F(RowsAheadTest, a_limited_scan_asks_for_twice_as_much_each_time) {
  StartEveryRow(3000, 0, 4 * kBlock);
  EXPECT_EQ((Rows{0}), Ask(0));
  EXPECT_EQ((Rows{100, 200}), Ask(100));
  EXPECT_EQ((Rows{300, 400}), Ask(200));
  EXPECT_EQ((Rows{500, 600, 700, 800}), Ask(300));
  EXPECT_EQ((Rows{900, 1000, 1100, 1200}), Ask(600));
}

TEST_F(RowsAheadTest, the_next_unit_goes_on_where_the_last_one_ended) {
  StartEveryRow(300, 0, kEveryByte);
  EXPECT_EQ((Rows{0}), Ask(0));
  EXPECT_EQ((Rows{150, 200}), Ask(150));
  EXPECT_FALSE(_ahead.Passed(299));
  StartEveryRow(1000, 0, kEveryByte);
  EXPECT_FALSE(_ahead.Passed(299));
  EXPECT_EQ((Rows{300, 400, 500}), Ask(300));
}

}  // namespace
