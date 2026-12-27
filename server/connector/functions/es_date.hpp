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

#include <absl/numeric/int128.h>

#include <cstdint>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/icu/datetime/timezone.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::connector {

inline constexpr std::string_view kEsDateFormat =
  "strict_date_optional_time||epoch_millis";
inline constexpr std::string_view kEsNanosFormat =
  "strict_date_optional_time_nanos||epoch_millis";
inline constexpr std::string_view kEsSlashDateFormat =
  "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis";

// What a date means in a query: without a time it is a whole day, without
// seconds a whole minute, and never less than a millisecond.
struct EsDate {
  duckdb::timestamp_t first;
  duckdb::timestamp_t last;
};

std::optional<EsDate> EsDateFromEpochMs(int64_t ms);

// The same for a date_nanos, in nanoseconds since 1970.
struct EsNanos {
  absl::int128 first;
  absl::int128 last;
};

// Why a date_nanos can't have the value, empty = it can.
std::string_view EsNanosProblem(absl::int128 value);

// When a clock in the zone shows the time, both in milliseconds. A time that
// the zone skips moves on, and one that it has twice is the first of them.
int64_t EsInstant(int64_t local, const duckdb::datetime::TimeZone& zone);

// A `format` of Elasticsearch: names and patterns, separated by `||`.
class EsDateFormat {
 public:
  explicit EsDateFormat(std::string_view format);

  bool Read(std::string_view text, duckdb::timestamp_t& out) const;
  // The zone is that of a text without an offset, null = UTC.
  std::optional<EsDate> ReadQuery(
    std::string_view text,
    const duckdb::datetime::TimeZone* zone = nullptr) const;
  std::optional<EsNanos> ReadNanos(
    std::string_view text,
    const duckdb::datetime::TimeZone* zone = nullptr) const;
  // As a clock shows it that is ahead of UTC by the offset, in milliseconds.
  std::string Write(duckdb::timestamp_t value, int64_t offset = 0) const;
  std::string WriteNanos(int64_t value) const;

  struct Piece {
    char kind;
    uint8_t min;
    uint8_t max;
    // The least number of digits to write, if it isn't `min`.
    uint8_t width = 0;
  };
  struct Option {
    enum class Kind : uint8_t {
      Iso,
      EpochMillis,
      EpochSecond,
      Pattern,
    };
    Kind kind;
    std::vector<Piece> pieces;
  };

 private:
  // `nanos` are those after the millisecond.
  std::string Write(int64_t millis, int64_t nanos, int64_t offset) const;

  std::vector<Option> _options;
};

// kEsDateFormat, for a document.
bool ReadEsDate(std::string_view text, duckdb::timestamp_t& out);

// The format that dynamic mapping gives to a string; nullopt = it is no date.
std::optional<std::string_view> DetectEsDate(std::string_view text);

}  // namespace sdb::connector
