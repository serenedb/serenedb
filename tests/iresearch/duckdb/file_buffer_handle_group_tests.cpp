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

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/storage/external_file_cache/file_buffer_handle_group.hpp>
#include <utility>
#include <vector>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

class FileBufferHandleGroupTest : public ::testing::Test {
 protected:
  duckdb::FilePin AllocateAndFill(size_t size, uint8_t fill) {
    auto pin = duckdb::ExternalFileCache::AllocateUncached(*_db.instance, size);
    std::memset(pin.GetDataMutable(), fill, size);
    return pin;
  }

  template<size_t CopySize>
  void CheckSinglePin(size_t offset) {
    constexpr size_t kBufferSize = 256;
    auto pin =
      duckdb::ExternalFileCache::AllocateUncached(*_db.instance, kBufferSize);
    auto* data = pin.GetDataMutable();
    for (size_t i = 0; i < kBufferSize; ++i) {
      data[i] = static_cast<uint8_t>(i & 0xff);
    }
    if (offset) {
      pin.Narrow(offset, kBufferSize - offset);
    }
    std::vector<duckdb::FilePin> pins;
    pins.push_back(std::move(pin));
    const duckdb::FileBufferHandleGroup group{std::move(pins)};

    std::array<uint8_t, CopySize> dest{};
    group.CopyTo(dest.data(), dest.size());
    for (size_t i = 0; i < dest.size(); ++i) {
      ASSERT_EQ(dest[i], static_cast<uint8_t>(offset + i)) << i;
    }
  }

 private:
  // The in-memory buffer manager must outlive the pins it allocates.
  duckdb::DuckDB _db = tests::NewInstance();
};

}  // namespace

TEST_F(FileBufferHandleGroupTest, CopiesSinglePinPrefix) {
  CheckSinglePin<64>(0);
}

TEST_F(FileBufferHandleGroupTest, CopiesSinglePinFromOffset) {
  CheckSinglePin<32>(50);
}

TEST_F(FileBufferHandleGroupTest, CopiesPartialRangesAcrossPins) {
  constexpr size_t kBufferSize = 64;
  constexpr size_t kFirstOffset = 20;
  constexpr size_t kFirstLength = kBufferSize - kFirstOffset;
  constexpr size_t kSecondLength = 16;
  auto first = AllocateAndFill(kBufferSize, 0x11);
  auto second = AllocateAndFill(kBufferSize, 0x22);
  first.Narrow(kFirstOffset, kFirstLength);
  second.Narrow(0, kSecondLength);
  std::vector<duckdb::FilePin> pins;
  pins.reserve(2);
  pins.push_back(std::move(first));
  pins.push_back(std::move(second));
  const duckdb::FileBufferHandleGroup group{std::move(pins)};

  std::array<uint8_t, kFirstLength + kSecondLength> dest{};
  group.CopyTo(dest.data(), dest.size());
  for (size_t i = 0; i < kFirstLength; ++i) {
    ASSERT_EQ(dest[i], 0x11) << i;
  }
  for (size_t i = kFirstLength; i < dest.size(); ++i) {
    ASSERT_EQ(dest[i], 0x22) << i;
  }
}
