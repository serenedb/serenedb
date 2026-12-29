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

#include <absl/functional/function_ref.h>

#include <concepts>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_id.hpp"

namespace duckdb {

class SharedObjectCache {
 public:
  SharedObjectCache();
  ~SharedObjectCache();

  //! Return the live entry interned under T's (type, key), building it if
  //! absent. `build` returns unique_ptr<T> and runs without holding any cache
  //! lock (building can be slow).
  template<std::derived_from<ObjectCacheEntry> T, typename Build>
  std::shared_ptr<T> GetOrBuild(std::string_view key, Build&& build) {
    return downCast<T>(GetOrBuildInternal(
      {irs::Type<T>::id(), key}, [&] { return std::forward<Build>(build)(); }));
  }

  //! Return the live entry interned under T's (type, key), or nullptr.
  template<std::derived_from<ObjectCacheEntry> T>
  std::shared_ptr<T> Get(std::string_view key) {
    return downCast<T>(GetInternal({irs::Type<T>::id(), key}));
  }

  //! Number of live entries.
  idx_t GetEntryCount() const;
  //! Total bytes currently reserved in the buffer pool by live entries.
  idx_t GetMemoryUsage() const;

 private:
  struct Slot;
  struct Registry;
  struct Deleter;

  std::shared_ptr<ObjectCacheEntry> ClaimSlot(object_cache::KeyView lookup);
  std::shared_ptr<ObjectCacheEntry> GetOrBuildInternal(
    object_cache::KeyView lookup,
    absl::FunctionRef<std::unique_ptr<ObjectCacheEntry>()> build);
  std::shared_ptr<ObjectCacheEntry> GetInternal(object_cache::KeyView lookup);

 private:
  //! Held via shared_ptr by the cache and by every entry's deleter, so an entry
  //! released after the cache's destruction still finds a live registry.
  std::shared_ptr<Registry> registry;
};

}  // namespace duckdb
