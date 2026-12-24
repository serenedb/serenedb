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
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/buffer/buffer_pool.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <limits>
#include <string_view>
#include <tuple>

namespace tests {

inline duckdb::SharedObjectCache& Cache() {
  return irs::Runtime::Get().SharedObjects();
}

inline irs::analysis::MakeContext MakeCtx(
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::VARCHAR) {
  return {.input = input, .cache = Cache()};
}

inline void EvictFor(uint64_t bytes,
                     const duckdb::GlobalObjectCache::Handle& requester = {}) {
  auto& pool = duckdb::BufferPool::Get();
  std::ignore = pool.Reclaim(
    [&] { return duckdb::SharedBudget::Failure{&pool.Root(), bytes}; },
    requester);
}

inline void EvictEverything() { EvictFor(std::numeric_limits<int64_t>::max()); }

class [[nodiscard]] MemoryLimit {
 public:
  explicit MemoryLimit(uint64_t spare) {
    EvictEverything();
    _pool.SetLimit(_pool.GetUsedMemory() + spare, "");
  }
  ~MemoryLimit() { _pool.SetLimit(_before, ""); }

  MemoryLimit(const MemoryLimit&) = delete;
  MemoryLimit& operator=(const MemoryLimit&) = delete;

 private:
  duckdb::BufferPool& _pool = duckdb::BufferPool::Get();
  const uint64_t _before = _pool.GetMaxMemory();
};

duckdb::ClientContext& EngineContext();

void CloseEngineContext();

class [[nodiscard]] ScopedSetting {
 public:
  explicit ScopedSetting(std::string_view name)
    : _option{*duckdb::DBConfig::GetOptionByName(name)} {}
  ScopedSetting(std::string_view name, const duckdb::Value& value)
    : ScopedSetting{name} {
    irs::Runtime::Get().Config().SetOption(_option, value);
  }
  ~ScopedSetting() { irs::Runtime::Get().Config().ResetOption(_option); }

  ScopedSetting(const ScopedSetting&) = delete;
  ScopedSetting& operator=(const ScopedSetting&) = delete;

 private:
  const duckdb::ConfigurationOption& _option;
};

void EvictFor(uint64_t bytes,
              const duckdb::GlobalObjectCache::Handle& requester = {});

void EvictEverything();

}  // namespace tests
