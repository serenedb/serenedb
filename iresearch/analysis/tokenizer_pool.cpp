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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/storage/buffer_manager.hpp>
#include <thread>

namespace irs::analysis {

class TokenizerPool::ShrinkHandle final : public duckdb::ObjectCacheEntry {
 public:
  static constexpr std::string_view ObjectType() {
    return "sdb_tokenizer_pool_shrink";
  }

  ShrinkHandle(duckdb::shared_ptr<TokenizerPool> pool, size_t bytes)
    : _pool{std::move(pool)}, _bytes{std::max<size_t>(bytes, 4096)} {}

  ~ShrinkHandle() final { _pool->Drain(true); }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return _bytes; }

 private:
  duckdb::shared_ptr<TokenizerPool> _pool;
  size_t _bytes;
};

void TokenizerPool::Deleter::operator()(Tokenizer* tokenizer) const noexcept {
  if (pool) {
    Release(pool, Tokenizer::ptr{tokenizer});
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
    _handle_key{absl::StrCat(ShrinkHandle::ObjectType(), "-", absl::Hex{this})},
    _max_idle{max_idle},
    _reservation{duckdb::MemoryTag::OBJECT_CACHE,
                 duckdb::BufferManager::GetBufferManager(db).GetBufferPool()} {}

TokenizerPool::~TokenizerPool() noexcept {
  const auto db = _db.lock();
  Drain(db != nullptr);
}

TokenizerPool::Idle TokenizerPool::Drain(bool buffer_pool_alive) noexcept {
  Idle victims;
  absl::MutexLock lock{&_mutex};
  std::swap(victims, _idle);
  _bytes = 0;
  if (buffer_pool_alive) [[likely]] {
    _reservation.Resize(0);
  }
  _handle_registered = false;
  return victims;
}

TokenizerPool::Lease TokenizerPool::Acquire(
  const duckdb::shared_ptr<TokenizerPool>& pool,
  duckdb::optional_ptr<duckdb::ClientContext> context) {
  SDB_ASSERT(pool);
  Tokenizer::ptr tokenizer;
  {
    absl::MutexLock lock{&pool->_mutex};
    if (!pool->_idle.empty()) {
      tokenizer = std::move(pool->_idle.back().first);
      pool->_bytes -= pool->_idle.back().second;
      pool->_idle.pop_back();
      pool->_reservation.Resize(pool->_bytes);
    }
  }
  if (!tokenizer) {
    const auto db = pool->_db.lock();
    SDB_ASSERT(db);
    tokenizer = CreateTokenizer(pool->_config, db->GetSharedObjectCache());
  }
  Lease lease{tokenizer.release(), Deleter{pool}};
  if (context) {
    lease->Bind(*context);
  }
  return lease;
}

void TokenizerPool::Release(const duckdb::shared_ptr<TokenizerPool>& pool,
                            Tokenizer::ptr tokenizer) noexcept {
  SDB_ASSERT(tokenizer);
  tokenizer->Unbind();
  auto db = pool->_db.lock();
  if (!db) {
    return;
  }
  size_t handle_bytes = 0;
  {
    absl::MutexLock lock{&pool->_mutex};
    if (pool->_idle.size() >= pool->_max_idle) {
      return;
    }
    const size_t bytes = tokenizer->MemoryUsage();
    pool->_bytes += bytes;
    pool->_reservation.Resize(pool->_bytes);
    pool->_idle.emplace_back(std::move(tokenizer), bytes);
    if (!pool->_handle_registered) {
      pool->_handle_registered = true;
      handle_bytes = std::max<size_t>(pool->_bytes, 1);
    }
  }
  if (handle_bytes != 0) {
    db->GetObjectCache().Put(
      pool->_handle_key,
      duckdb::make_shared_ptr<ShrinkHandle>(pool, handle_bytes));
  }
}

size_t TokenizerPool::IdleCount() {
  absl::MutexLock lock{&_mutex};
  return _idle.size();
}

}  // namespace irs::analysis
