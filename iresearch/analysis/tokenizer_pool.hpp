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

#include <duckdb/main/database.hpp>
#include <duckdb/storage/buffer/buffer_pool_reservation.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <duckdb/storage/shared_object_cache.hpp>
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
  static constexpr std::string_view ObjectType() {
    return "sdb_tokenizer_pool";
  }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  template<typename Bind>
  static duckdb::shared_ptr<TokenizerPool> Get(duckdb::DatabaseInstance& db,
                                               std::string_view key,
                                               Bind&& bind) {
    return db.GetSharedObjectCache().GetOrBuild<TokenizerPool>(key, [&] {
      return duckdb::make_uniq<TokenizerPool>(db, std::string{key},
                                              std::forward<Bind>(bind)());
    });
  }

  TokenizerPool(duckdb::DatabaseInstance& db, std::string key,
                std::shared_ptr<const BoundTokenizerOptions> config,
                size_t max_idle = MaxIdle());
  ~TokenizerPool() noexcept final;

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return 0u; }

  const BoundTokenizerOptions& Config() const noexcept { return *_config; }
  const std::string& Key() const noexcept { return _key; }

  Tokenizer::ptr Acquire();

  static void Release(const duckdb::shared_ptr<TokenizerPool>& pool,
                      Tokenizer::ptr tokenizer) noexcept;

  size_t IdleCount() const;

 private:
  class ShrinkHandle;
  struct Core;

  static size_t MaxIdle() noexcept;

  duckdb::weak_ptr<duckdb::DatabaseInstance> _db;
  std::string _key;
  std::string _handle_key;
  std::shared_ptr<const BoundTokenizerOptions> _config;
  duckdb::shared_ptr<Core> _core;
};

}  // namespace irs::analysis
