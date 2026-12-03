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

#include <atomic>
#include <duckdb.hpp>
#include <duckdb/storage/buffer/buffer_pool.hpp>
#include <memory>

namespace irs {

class DuckDBEngine {
 public:
  static DuckDBEngine& Instance();

  ~DuckDBEngine() { Shutdown(); }

  using DBConfigMutator = void (*)(duckdb::DBConfig&);
  static void NoopMutator(duckdb::DBConfig&) noexcept {}

  static void Configure(duckdb::DBConfig& config);

  void Initialize(DBConfigMutator mutator = &NoopMutator);

  // Checkpoints and closes every attached database, ahead of Shutdown. The
  // shutdown checkpoint runs index barriers, and those read the catalog -- so
  // it has to happen while the catalog is still up, and the catalog has to go
  // down before the engine that owns the allocator its objects were built
  // from. Nothing between the two, and the logger stays alive for both.
  void CloseDatabases();
  void CloseUserDatabases();

  void Shutdown();

  duckdb::DatabaseInstance& instance();
  duckdb::unique_ptr<duckdb::Connection> CreateConnection();

  static duckdb::BufferManager* TrackingBufferManager() noexcept {
    return gBufferManager.load(std::memory_order_acquire);
  }

  static duckdb::BufferPool* TrackingPool() noexcept {
    return gBufferPool.load(std::memory_order_acquire);
  }

  static duckdb::Allocator& TrackingAllocator() noexcept;

 private:
  DuckDBEngine() = default;

  duckdb::shared_ptr<duckdb::BufferPool> _buffer_pool;
  duckdb::shared_ptr<duckdb::DatabaseInstance> _instance;
  inline static constinit std::atomic<duckdb::BufferManager*> gBufferManager{
    nullptr};
  inline static constinit std::atomic<duckdb::BufferPool*> gBufferPool{nullptr};
};

}  // namespace irs
