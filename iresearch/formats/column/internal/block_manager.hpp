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

#include <iresearch/storage/block.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/block_manager.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>

#include "iresearch/utils/tracked.hpp"

namespace duckdb {

class DatabaseInstance;

}  // namespace duckdb
namespace irs {

using TrackedBlock = TrackedOf<duckdb::Block>;

class BlockManager : public duckdb::BlockManager {
 public:
  BlockManager(duckdb::DatabaseInstance& db,
               duckdb::optional_idx block_alloc_size,
               duckdb::idx_t block_header_size,
               TrackedAllocator<> alloc) noexcept
    : duckdb::BlockManager{duckdb::BufferManager::GetBufferManager(db),
                           block_alloc_size, block_header_size},
      _db{&db},
      _allocator{&duckdb::BlockAllocator::Get(db)},
      _alloc{alloc} {}

  duckdb::DatabaseInstance& Database() noexcept { return *_db; }

  duckdb::unique_ptr<duckdb::Block> CreateBlock(
    duckdb::block_id_t block_id, duckdb::FileBuffer* source_buffer) override {
    if (source_buffer) {
      return duckdb::unique_ptr<duckdb::Block>{new (_alloc) TrackedBlock(
        *source_buffer, block_id, GetBlockHeaderSize())};
    }
    return duckdb::unique_ptr<duckdb::Block>{
      new (_alloc) TrackedBlock(*_allocator, block_id, *this)};
  }

 protected:
  duckdb::DatabaseInstance* _db;
  duckdb::BlockAllocator* _allocator;
  TrackedAllocator<> _alloc;
};

}  // namespace irs
