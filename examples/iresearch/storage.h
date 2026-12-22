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

#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/storage/block_allocator.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <iresearch/storage/standard_buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <memory>

namespace examples {

struct Storage {
  static constexpr uint64_t kMemory = uint64_t{1} << 30;

  Storage() { pool->SetObjectCache(&objects); }

  duckdb::MemoryFileSystem files;
  duckdb::BlockAllocator allocator{duckdb::Allocator::DefaultAllocator(),
                                   DEFAULT_BLOCK_ALLOC_SIZE, kMemory, 0};
  std::shared_ptr<duckdb::BufferPool> pool =
    std::make_shared<duckdb::BufferPool>(allocator, kMemory, kMemory, 0);
  duckdb::StandardBufferManager buffers{*pool, files, {}};
  duckdb::ObjectCache objects{*pool};
  duckdb::SharedObjectCache shared_objects{pool};
};

}  // namespace examples
