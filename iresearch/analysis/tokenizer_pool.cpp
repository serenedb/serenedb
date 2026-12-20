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

#include "iresearch/analysis/tokenizer_pool.hpp"

#include <algorithm>
#include <atomic>
#include <thread>

namespace irs::analysis {

struct TokenizerPool::IdleTokenizer final : duckdb::ObjectCacheEntry {
  IdleTokenizer(std::shared_ptr<TokenizerPool> owner,
                const duckdb::GlobalObjectCache::Handle& cache,
                Tokenizer::ptr value)
    : pool{std::move(owner)}, target{cache}, tokenizer{std::move(value)} {
    static std::atomic<uint64_t> next{0};
    key = std::to_string(next.fetch_add(1, std::memory_order_relaxed));
  }

  duckdb::idx_t GetEstimatedCacheMemory() const final {
    return sizeof(*this) + tokenizer->MemoryUsage();
  }

  std::shared_ptr<TokenizerPool> pool;
  duckdb::GlobalObjectCache::Handle target;
  Tokenizer::ptr tokenizer;
  std::string key;
};

void TokenizerPool::Deleter::operator()(Tokenizer* tokenizer) const noexcept {
  if (pool) {
    Release(pool, target, Tokenizer::ptr{tokenizer});
  } else {
    delete tokenizer;
  }
}

size_t TokenizerPool::MaxIdle() noexcept {
  static const size_t max_idle =
    std::max<size_t>(4, std::thread::hardware_concurrency());
  return max_idle;
}

TokenizerPool::TokenizerPool(duckdb::DatabaseInstance& db,
                             BoundTokenizerOptions config, size_t max_idle)
  : _db{db.shared_from_this()},
    _config{std::move(config)},
    _max_idle{max_idle} {
  _idle.reserve(max_idle);
}

TokenizerPool::Lease TokenizerPool::Acquire(
  const std::shared_ptr<TokenizerPool>& pool,
  duckdb::optional_ptr<duckdb::ClientContext> context) {
  SDB_ASSERT(pool);
  const auto db = pool->_db.lock();
  SDB_ASSERT(db);
  using Handle = duckdb::GlobalObjectCache::Handle;
  const auto target = context ? Handle{*context} : Handle{*db};
  std::shared_ptr<IdleTokenizer> idle;
  {
    absl::MutexLock lock{&pool->_mutex};
    for (auto it = pool->_idle.end(); it != pool->_idle.begin();) {
      idle = (--it)->lock();
      if (!idle || idle->target == target) {
        it = pool->_idle.erase(it);
        if (idle) {
          break;
        }
      } else {
        idle.reset();
      }
    }
  }
  Tokenizer::ptr tokenizer;
  if (idle) {
    duckdb::GlobalObjectCache::Get().Delete<IdleTokenizer>(target, idle->key);
    tokenizer = std::move(idle->tokenizer);
  } else {
    tokenizer = CreateTokenizer(pool->_config, db->GetSharedObjectCache());
  }
  Lease lease{tokenizer.release(), Deleter{pool, target}};
  if (context) {
    lease->Bind(*context);
  }
  return lease;
}

void TokenizerPool::Release(const std::shared_ptr<TokenizerPool>& pool,
                            const duckdb::GlobalObjectCache::Handle& target,
                            Tokenizer::ptr tokenizer) noexcept {
  SDB_ASSERT(tokenizer);
  tokenizer->Unbind();
  auto db = pool->_db.lock();
  if (!db) {
    return;
  }
  try {
    auto idle =
      std::make_shared<IdleTokenizer>(pool, target, std::move(tokenizer));
    auto& cache = duckdb::GlobalObjectCache::Get();
    cache.Put(target, idle->key, idle);
    {
      absl::MutexLock lock{&pool->_mutex};
      if (pool->_idle.size() == pool->_max_idle) {
        std::erase_if(pool->_idle,
                      [](const auto& entry) { return entry.expired(); });
      }
      if (pool->_idle.size() < pool->_max_idle) {
        pool->_idle.emplace_back(idle);
        return;
      }
    }
    cache.Delete<IdleTokenizer>(target, idle->key);
  } catch (const std::bad_alloc&) {
    return;
  }
}

size_t TokenizerPool::IdleCount() {
  absl::MutexLock lock{&_mutex};
  std::erase_if(_idle, [](const auto& entry) { return entry.expired(); });
  return _idle.size();
}

}  // namespace irs::analysis
