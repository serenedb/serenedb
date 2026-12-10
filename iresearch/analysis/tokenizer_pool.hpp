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

class TokenizerPool final : public duckdb::ObjectCacheEntry, public Tracked {
 public:
  struct Deleter {
    duckdb::shared_ptr<TokenizerPool> pool;
    TrackedDelete tracked;

    void operator()(Tokenizer* tokenizer) const noexcept;
  };

  using Lease = std::unique_ptr<Tokenizer, Deleter>;

  static Lease Unpooled(Tokenizer::ptr tokenizer) noexcept {
    const auto tracked = tokenizer.get_deleter();
    return Lease{tokenizer.release(), Deleter{nullptr, tracked}};
  }

  static constexpr std::string_view ObjectType() {
    return "sdb_tokenizer_pool";
  }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  template<typename Bind>
  static duckdb::shared_ptr<TokenizerPool> Get(duckdb::DatabaseInstance& db,
                                               std::string_view key,
                                               Bind&& bind) {
    return db.GetSharedObjectCache().GetOrBuild<TokenizerPool>(key, [&] {
      return duckdb::unique_ptr<TokenizerPool>{
        new (GlobalAccount())
          TokenizerPool(GlobalAccount(), db, std::forward<Bind>(bind)())};
    });
  }

  TokenizerPool(TrackedAllocator<> alloc, duckdb::DatabaseInstance& db,
                BoundTokenizerOptions config, size_t max_idle = MaxIdle());
  ~TokenizerPool() noexcept final;

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return 0u; }

  const BoundTokenizerOptions& Config() const noexcept { return _config; }

  [[nodiscard]] static Lease Acquire(
    const duckdb::shared_ptr<TokenizerPool>& pool,
    duckdb::optional_ptr<duckdb::ClientContext> context);

  size_t IdleCount();

 private:
  class ShrinkHandle;

  struct IdleTokenizer {
    Tokenizer::ptr tokenizer;
    size_t bytes;
  };

  using Idle = TrackedVector<IdleTokenizer>;

  static size_t MaxIdle() noexcept;

  static void Release(const duckdb::shared_ptr<TokenizerPool>& pool,
                      Tokenizer::ptr tokenizer) noexcept;

  Idle Drain() noexcept;

  TrackedAllocator<> _alloc;
  duckdb::weak_ptr<duckdb::DatabaseInstance> _db;
  BoundTokenizerOptions _config;
  std::string _handle_key;
  size_t _max_idle;
  absl::Mutex _mutex;
  Idle _idle ABSL_GUARDED_BY(_mutex);
  size_t _bytes ABSL_GUARDED_BY(_mutex) = 0;
  bool _handle_registered ABSL_GUARDED_BY(_mutex) = false;
};

}  // namespace irs::analysis
