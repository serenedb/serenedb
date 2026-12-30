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

#include "server/catalog/tokenizer/pool.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <utility>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"

namespace irs::analysis {

struct TokenizerPool::IdleEntry final : duckdb::ObjectCacheEntry {
  explicit IdleEntry(std::shared_ptr<TokenizerPool> owner)
    : pool{std::move(owner)} {}

  ~IdleEntry() final { pool->Drain(); }

  duckdb::idx_t GetEstimatedCacheMemory() const final {
    absl::MutexLock lock{&pool->_mutex};
    size_t size = sizeof(*this);
    for (const auto& idle : pool->_idle) {
      size += idle.tokenizer->MemoryUsage();
    }
    return size;
  }

  duckdb::idx_t UnaccountedMemory() const final { return 0; }

  std::shared_ptr<TokenizerPool> pool;
};

void TokenizerPool::Deleter::operator()(Tokenizer* tokenizer) const noexcept {
  if (pool) {
    Release(pool, Tokenizer::ptr{tokenizer});
  } else {
    delete tokenizer;
  }
}

size_t TokenizerPool::MaxIdle() noexcept {
  return std::max<size_t>(4, CountLogicalCores());
}

TokenizerPool::TokenizerPool(BoundTokenizerOptions config, size_t max_idle)
  : _config{std::move(config)},
    _max_idle{max_idle},
    _reservation{duckdb::BufferAllocator::Get().Budget(),
                 duckdb::MemoryTag::OBJECT_CACHE} {
  _idle.reserve(max_idle);
}

TokenizerPool::Lease TokenizerPool::Acquire(
  const std::shared_ptr<TokenizerPool>& pool,
  duckdb::optional_ptr<duckdb::ClientContext> context) {
  SDB_ASSERT(pool);
  Tokenizer::ptr tokenizer;
  {
    absl::MutexLock lock{&pool->_mutex};
    if (!pool->_idle.empty()) {
      auto& idle = pool->_idle.back();
      tokenizer = std::move(idle.tokenizer);
      pool->_reservation.Resize(pool->_reservation.Size() - idle.bytes);
      pool->_idle.pop_back();
    }
  }
  if (!tokenizer) {
    tokenizer =
      CreateTokenizer(pool->_config, irs::Runtime::Get().SharedObjects());
  }
  Lease lease{tokenizer.release(), Deleter{pool}};
  if (context) {
    lease->Bind(*context);
  }
  return lease;
}

void TokenizerPool::Release(const std::shared_ptr<TokenizerPool>& pool,
                            Tokenizer::ptr tokenizer) noexcept {
  SDB_ASSERT(tokenizer);
  tokenizer->Unbind();
  auto* runtime = Runtime::Find();
  if (!runtime) {
    return;
  }
  const auto bytes = tokenizer->UnaccountedMemory();
  {
    absl::MutexLock lock{&pool->_mutex};
    if (pool->_idle.size() >= pool->_max_idle ||
        pool->_reservation.TryResize(pool->_reservation.Size() + bytes)) {
      return;
    }
    pool->_idle.emplace_back(std::move(tokenizer), bytes);
    if (std::exchange(pool->_entry_added, true)) {
      return;
    }
  }
  duckdb::GlobalObjectCache::Get().Put(runtime->Objects(),
                                       absl::StrCat(absl::Hex(pool.get())),
                                       std::make_shared<IdleEntry>(pool));
}

void TokenizerPool::Drain() noexcept {
  std::vector<Idle> victims;
  absl::MutexLock lock{&_mutex};
  victims.swap(_idle);
  _reservation.Resize(0);
  _entry_added = false;
}

size_t TokenizerPool::IdleCount() {
  absl::MutexLock lock{&_mutex};
  return _idle.size();
}

}  // namespace irs::analysis
