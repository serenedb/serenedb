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

#include "iresearch/utils/icu/unit.hpp"

#include <absl/synchronization/mutex.h>

#include <memory>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "zstd.h"

namespace duckdb::text {
namespace {

class UnitCache {
 public:
  static UnitCache& Get() {
    static UnitCache cache;
    return cache;
  }

  LoadedUnit Load(const TextUnit& unit, std::span<const uint8_t> dictionary) {
    absl::MutexLock guard(lock);
    auto& loaded = units[&unit];
    if (!loaded) {
      auto data = std::make_unique_for_overwrite<uint8_t[]>(unit.size);
      const std::unique_ptr<ZSTD_DCtx, decltype(&ZSTD_freeDCtx)> context(
        ZSTD_createDCtx(), &ZSTD_freeDCtx);
      if (!context) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                        ERR_MSG("Failed to allocate the zstd decoder",
                                irs::pg::kOutOfMemoryAdvice));
      }
      const auto size = ZSTD_decompress_usingDict(
        context.get(), data.get(), unit.size, unit.data, unit.compressed_size,
        dictionary.data(), dictionary.size());
      if (ZSTD_isError(size) || size != unit.size) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Failed to decompress the text data"));
      }
      loaded = std::move(data);
    }
    return {loaded.get(), unit.size};
  }

 private:
  absl::Mutex lock;
  irs::containers::FlatHashMap<const TextUnit*, std::unique_ptr<uint8_t[]>>
    units;
};

}  // namespace

LoadedUnit LoadUnit(const TextUnit& unit, std::span<const uint8_t> dictionary) {
  return UnitCache::Get().Load(unit, dictionary);
}

TextUnitReader::TextUnitReader(LoadedUnit unit, uint32_t array_count)
  : counts(reinterpret_cast<const uint32_t*>(unit.data)),
    position(unit.data),
    end(unit.data + unit.size) {
  auto header = array_count * sizeof(uint32_t);
  header += (8 - header % 8) % 8;
  position += header;
  Check();
}

void TextUnitReader::Check() const {
  if (position > end) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Text data is corrupt"));
  }
}

}  // namespace duckdb::text
