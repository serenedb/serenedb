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

#include <absl/synchronization/mutex.h>

#include <iresearch/main/database.hpp>
#include <iresearch/storage/buffer/buffer_pool_reservation.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"

namespace irs::analysis {

class TokenizerPool final : public duckdb::ObjectCacheEntry {
 public:
  struct Deleter {
    std::shared_ptr<TokenizerPool> pool;

    void operator()(Tokenizer* tokenizer) const noexcept;
  };

  using Lease = std::unique_ptr<Tokenizer, Deleter>;

  template<typename Bind>
  static std::shared_ptr<TokenizerPool> Get(duckdb::DatabaseInstance& db,
                                            std::string_view key, Bind&& bind) {
    return db.GetSharedObjectCache().GetOrBuild<TokenizerPool>(key, [&] {
      return std::make_unique<TokenizerPool>(db, std::forward<Bind>(bind)());
    });
  }

  TokenizerPool(duckdb::DatabaseInstance& db, BoundTokenizerOptions config,
                size_t max_idle = MaxIdle());

  duckdb::idx_t GetEstimatedCacheMemory() const final { return 0u; }

  const BoundTokenizerOptions& Config() const noexcept { return _config; }

  [[nodiscard]] static Lease Acquire(
    const std::shared_ptr<TokenizerPool>& pool,
    duckdb::optional_ptr<duckdb::ClientContext> context);

  size_t IdleCount();

 private:
  struct IdleEntry;
  struct Idle {
    Tokenizer::ptr tokenizer;
    size_t bytes;
  };

  static size_t MaxIdle() noexcept;

  static void Release(const std::shared_ptr<TokenizerPool>& pool,
                      Tokenizer::ptr tokenizer) noexcept;

  void Drain() noexcept;

  std::weak_ptr<duckdb::DatabaseInstance> _db;
  BoundTokenizerOptions _config;
  size_t _max_idle;
  absl::Mutex _mutex;
  bool _entry_added ABSL_GUARDED_BY(_mutex) = false;
  std::vector<Idle> _idle ABSL_GUARDED_BY(_mutex);
  duckdb::BufferPoolReservation _reservation ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs::analysis
