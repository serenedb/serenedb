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

#include <memory>
#include <random>
#include <string>
#include <vector>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "tests/iresearch/io/cache/caching_test_utils.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::FileRange;
using duckdb::idx_t;
using duckdb::ReadAheadBuffer;

constexpr idx_t kFileSize = 100'000;

class ParquetReadAheadTest : public TestBase {
 protected:
  void SetUp() final {
    TestBase::SetUp();
    _file.emplace(test_dir() / "ranges", std::string(kFileSize, 'x'));
    _files.emplace(_local);
    handle = _files->OpenFile(_file->WithoutValidation(),
                              duckdb::FileFlags::FILE_FLAGS_READ);
  }

  std::unique_ptr<duckdb::CachingFileHandle> handle;

 private:
  duckdb::LocalFileSystem _local;
  std::optional<tests::CachingTestFile> _file;
  std::optional<duckdb::CachingFileSystem> _files;
};

std::vector<std::pair<idx_t, idx_t>> HeadsOf(const ReadAheadBuffer& buffer) {
  std::vector<std::pair<idx_t, idx_t>> result;
  for (const auto& head : buffer.Heads()) {
    result.emplace_back(head->location, head->GetEnd());
  }
  return result;
}

using Heads = std::vector<std::pair<idx_t, idx_t>>;

}  // namespace

TEST_F(ParquetReadAheadTest, GroupsOfRangesAreJoinedApart) {
  ReadAheadBuffer buffer{*handle, 100};
  buffer.Register({5000, 100});
  buffer.Register({0, 100});
  buffer.Register({150, 100});
  buffer.FinishRegistration();
  EXPECT_EQ((Heads{{0, 250}, {5000, 5100}}), HeadsOf(buffer));
  buffer.Register({300, 50});
  buffer.Register({110, 20});
  buffer.FinishRegistration();
  EXPECT_EQ((Heads{{0, 250}, {5000, 5100}, {110, 130}, {300, 350}}),
            HeadsOf(buffer));
  buffer.Clear();
  EXPECT_TRUE(buffer.Empty());
  EXPECT_FALSE(buffer.Find(0));
}

TEST_F(ParquetReadAheadTest, RangesOutsideTheFileAreRefused) {
  ReadAheadBuffer buffer{*handle, 100};
  buffer.Register({kFileSize - 10, 10});
  EXPECT_THROW(buffer.Register({kFileSize - 10, 11}), irs::BadCopyFileFormat);
  EXPECT_THROW(buffer.Register({kFileSize + 1, 0}), irs::BadCopyFileFormat);
  EXPECT_THROW(buffer.Add({10, ~idx_t{0}}), irs::BadCopyFileFormat);
}

TEST_F(ParquetReadAheadTest, ALookupFindsAHeadThatHoldsAllItsBytes) {
  std::mt19937_64 rng{7};
  for (int round = 0; round != 50; ++round) {
    SCOPED_TRACE(round);
    ReadAheadBuffer buffer{*handle, rng() % 500};
    for (int group = 0; group != 3; ++group) {
      for (int i = 0; i != 20; ++i) {
        const FileRange range{rng() % (kFileSize - 3000), 1 + rng() % 3000};
        if (rng() % 8 == 0) {
          buffer.Add(range);
        } else {
          buffer.Register(range);
        }
      }
      buffer.FinishRegistration();
      for (int i = 0; i != 300; ++i) {
        const idx_t begin = rng() % kFileSize;
        const idx_t size = 1 + rng() % 200;
        const bool held = absl::c_any_of(buffer.Heads(), [&](const auto& head) {
          return head->location <= begin && begin + size <= head->GetEnd();
        });
        const auto* const found = buffer.Find(begin, size);
        ASSERT_EQ(held, found != nullptr) << begin << " " << size;
        if (found) {
          ASSERT_LE(found->location, begin);
          ASSERT_LE(begin + size, found->GetEnd());
        }
      }
    }
  }
}
