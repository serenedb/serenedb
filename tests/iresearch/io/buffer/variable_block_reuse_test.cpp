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

#include <algorithm>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/standard_manager.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

class VariableBlockReuseTest : public TestBase {
 protected:
  static constexpr idx_t kBytes = 424242;
  static constexpr auto kTag = MemoryTag::EXTENSION;

  static idx_t Allocation(idx_t bytes) {
    return BufferManager::GetAllocSize(bytes +
                                       Storage::DEFAULT_BLOCK_HEADER_SIZE);
  }
};

TEST_F(VariableBlockReuseTest,
       AllocationCoversThePayloadAndItsHeaderUntilTheLastOwner) {
  StandardBufferManager buffers{(test_dir() / "allocation").string()};
  const auto initial = buffers.GetUsedMemory();
  std::shared_ptr<BlockHandle> owner;
  {
    auto pin = buffers.Allocate(kTag, kBytes, false);
    owner = pin.GetBlockHandle();
    EXPECT_GE(buffers.GetUsedMemory() - initial,
              kBytes + owner->GetBlockHeaderSize());
  }
  EXPECT_EQ(buffers.GetUsedMemory() - initial, Allocation(kBytes));
  owner.reset();
  EXPECT_EQ(buffers.GetUsedMemory(), initial);
}

TEST_F(VariableBlockReuseTest,
       ReloadsStandardAndVariableBlocksWithinTheSameBudget) {
  constexpr idx_t kResident = 10;
  constexpr idx_t kBlocks = 40;
  StandardBufferManager buffers{(test_dir() / "reuse").string()};
  const auto resident_bytes = [] {
    return BufferPool::Get().GetTagMemory(kTag);
  };
  for (const auto& [payload, step] :
       {std::pair<idx_t, int>{Storage::DEFAULT_BLOCK_SIZE, 0},
        {kBytes, 0},
        {kBytes, 1},
        {kBytes, -1}}) {
    const auto charge = Allocation(payload);
    const auto metadata_budget = charge / 2;
    const tests::MemoryLimit limit{kResident * charge + metadata_budget};
    const auto initial = resident_bytes();
    std::vector<std::shared_ptr<BlockHandle>> blocks;
    const auto size = [&](idx_t i) {
      return step < 0 ? payload - i : payload + i * step;
    };
    for (idx_t i = 0; i < kBlocks; ++i) {
      ASSERT_EQ(Allocation(size(i)), charge);
      auto pin = buffers.Allocate(kTag, size(i), false);
      pin.GetDataMutable()[0] = static_cast<uint8_t>(i + 1);
      pin.GetDataMutable()[size(i) - 1] = static_cast<uint8_t>(kBlocks - i);
      blocks.push_back(pin.GetBlockHandle());
      ASSERT_EQ(resident_bytes() - initial,
                charge * std::min(i + 1, kResident));
      ASSERT_LE(buffers.GetUsedMemory(), buffers.GetMaxMemory());
    }
    for (idx_t i = 0; i < kBlocks; ++i) {
      auto pin = buffers.Pin(blocks[i]);
      EXPECT_EQ(pin.Ptr()[0], i + 1);
      EXPECT_EQ(pin.Ptr()[size(i) - 1], kBlocks - i);
      EXPECT_EQ(resident_bytes() - initial, kResident * charge);
      EXPECT_LE(buffers.GetUsedMemory(), buffers.GetMaxMemory());
    }
    blocks.clear();
    EXPECT_EQ(resident_bytes(), initial);
  }
}

TEST_F(VariableBlockReuseTest, ReleaseAfterReloadDebitsEvictedBytesOnce) {
  StandardBufferManager buffers{(test_dir() / "evicted").string()};
  const tests::MemoryLimit limit{Allocation(kBytes)};
  const auto evicted = [&] {
    return buffers.GetMemoryUsageInfo()[std::to_underlying(kTag)].evicted_data;
  };
  const auto initial = evicted();
  auto a = buffers.Allocate(kTag, kBytes, false).GetBlockHandle();
  auto b = buffers.Allocate(kTag, kBytes, false).GetBlockHandle();
  EXPECT_GT(evicted(), initial);
  {
    auto pin = buffers.Pin(a);
    EXPECT_TRUE(pin.IsValid());
  }
  a.reset();
  b.reset();
  EXPECT_EQ(evicted(), initial);
}

TEST_F(VariableBlockReuseTest, PinnedBytesPreventALowerLimitUntilRelease) {
  StandardBufferManager buffers{(test_dir() / "pinned").string()};
  const tests::MemoryLimit limit{8 * Allocation(kBytes)};
  const auto initial = buffers.GetUsedMemory();
  {
    auto pin = buffers.Allocate(kTag, kBytes, false);
    const auto previous = buffers.GetMaxMemory();
    EXPECT_THROW(buffers.SetMemoryLimit(initial + kBytes / 2),
                 irs::OutOfMemory);
    EXPECT_EQ(buffers.GetMaxMemory(), previous);
    EXPECT_TRUE(pin.IsValid());
  }
  buffers.SetMemoryLimit(initial + kBytes / 2);
  EXPECT_EQ(buffers.GetMaxMemory(), initial + kBytes / 2);
}

}  // namespace
}  // namespace duckdb
