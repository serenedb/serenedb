////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <optional>

#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {

template<typename OP>
class DateLookupCache {
 public:
  using CACHE_TYPE = uint16_t;
  constexpr static int32_t CACHE_MIN_DATE = 0;      // 1970-01-01
  constexpr static int32_t CACHE_MAX_DATE = 29584;  // 2050-12-31

 public:
  DateLookupCache() { BuildCache(); }

  //! Extracts the component, or returns nullopt if the date is infinite
  std::optional<int64_t> ExtractElement(date_t date) const {
    if (date.days < CACHE_MIN_DATE || date.days >= CACHE_MAX_DATE)
      [[unlikely]] {
      if (!Value::IsFinite(date)) [[unlikely]] {
        return std::nullopt;
      }
      return OP::template Operation<date_t, int64_t>(date);
    }
    return cache[GetDateCacheEntry(date)];
  }
  std::optional<int64_t> ExtractElement(timestamp_t ts) const {
    return ExtractElement(Timestamp::GetDate(ts));
  }

 private:
  static idx_t GetDateCacheEntry(date_t day) {
    return UnsafeNumericCast<idx_t>(day.days - DateLookupCache::CACHE_MIN_DATE);
  }

  void BuildCache() {
    D_ASSERT(CACHE_MAX_DATE > CACHE_MIN_DATE);
    cache = std::make_unique_for_overwrite<CACHE_TYPE[]>(CACHE_MAX_DATE -
                                                         CACHE_MIN_DATE);
    for (int32_t d = CACHE_MIN_DATE; d < CACHE_MAX_DATE; d++) {
      date_t date(d);
      auto cache_entry = OP::template Operation<date_t, int64_t>(date);
      cache[GetDateCacheEntry(date)] =
        UnsafeNumericCast<CACHE_TYPE>(cache_entry);
    }
  }

 private:
  std::unique_ptr<CACHE_TYPE[]> cache;
};

}  // namespace duckdb
