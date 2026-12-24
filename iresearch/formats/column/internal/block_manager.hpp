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

#pragma once

#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/block.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/block_manager.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>

namespace duckdb {


}  // namespace duckdb
namespace irs {

class BlockManager : public duckdb::BlockManager {
 public:
  BlockManager(duckdb::optional_idx block_alloc_size,
               duckdb::idx_t block_header_size) noexcept
    : duckdb::BlockManager{irs::Runtime::Get().Buffers(),
                           block_alloc_size, block_header_size} {}


  std::unique_ptr<duckdb::Block> CreateBlock(
    duckdb::block_id_t block_id, duckdb::FileBuffer* source_buffer) override {
    if (source_buffer) {
      return std::make_unique<duckdb::Block>(*source_buffer, block_id,
                                             GetBlockHeaderSize());
    }
    return std::make_unique<duckdb::Block>(duckdb::BlockAllocator::Get(),
                                           block_id, *this);
  }

 protected:
};

}  // namespace irs
