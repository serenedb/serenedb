////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/strings/str_cat.h>

#include <iresearch/common/exception.hpp>
#include <iresearch/storage/shared_object_cache.hpp>
#include <memory>
#include <streambuf>
#include <string>
#include <string_view>

#include "iresearch/utils/fasttext_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::fast_text {

fasttext::MemoryAllocator Memory(TrackedAllocator<> alloc) noexcept;

template<typename T>
fasttext::AllocatedVector<T> MakeVector(TrackedAllocator<> alloc) noexcept {
  return fasttext::AllocatedVector<T>{
    fasttext::MemoryStlAllocator<T>{Memory(alloc)}};
}

class TextBuf final : public std::streambuf {
 public:
  explicit TextBuf(std::string_view text) noexcept {
    auto* data = const_cast<char*>(text.data());
    setg(data, data, data + text.size());
  }
};

class Model final : public fasttext::ImmutableFastText,
                    public duckdb::ObjectCacheEntry,
                    public Tracked {
 public:
  static constexpr std::string_view ObjectType() {
    return "sdb_fasttext_model";
  }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  explicit Model(const std::string& location) { loadModel(location); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final;
};

template<typename T>
std::shared_ptr<const T> GetOrBuildModel(duckdb::SharedObjectCache& cache,
                                         const std::string& location) {
  try {
    const auto key = absl::StrCat(Model::ObjectType(), ":", location);
    auto model = cache.GetOrBuild<Model>(key, [&] {
      return std::unique_ptr<Model>{new (GlobalAccount()) Model(location)};
    });
    const T* raw = model.get();
    return std::shared_ptr<const T>{std::move(model), raw};
  } catch (const duckdb::OutOfMemoryException&) {
    throw;
  } catch (const std::exception& e) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("failed to load fasttext model from: ", location,
                            ", error: ", e.what()));
  } catch (...) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("failed to load fasttext model from: ", location));
  }
}

}  // namespace irs::fast_text
