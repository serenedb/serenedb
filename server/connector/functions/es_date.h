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

#include <cstdint>
#include <iresearch/common/types/timestamp.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::connector {

inline constexpr std::string_view kEsDateFormat =
  "strict_date_optional_time||epoch_millis";
inline constexpr std::string_view kEsSlashDateFormat =
  "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis";

// What a date means in a query: without a time it is a whole day, without
// seconds a whole minute, and never less than a millisecond.
struct EsDate {
  duckdb::timestamp_t first;
  duckdb::timestamp_t last;
};

std::optional<EsDate> EsDateFromEpochMs(int64_t ms);

// A `format` of Elasticsearch: names and patterns, separated by `||`.
class EsDateFormat {
 public:
  explicit EsDateFormat(std::string_view format);

  // The format to read the documents of a date field with, nullopt = the
  // default one. `format` is what the field was declared with. An old index
  // reads all but the formats it didn't have the way it always did.
  static std::optional<EsDateFormat> OfField(std::string_view format,
                                             bool old_index);

  bool IsOld() const;
  bool Read(std::string_view text, duckdb::timestamp_t& out) const;
  std::optional<EsDate> ReadQuery(std::string_view text) const;
  std::string Write(duckdb::timestamp_t value) const;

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
      Old,
    };
    Kind kind;
    std::vector<Piece> pieces;
  };

 private:
  EsDateFormat() = default;

  std::vector<Option> _options;
};

// kEsDateFormat, for a document.
bool ReadEsDate(std::string_view text, duckdb::timestamp_t& out);

// The format that dynamic mapping gives to a string; nullopt = it is no date.
std::optional<std::string_view> DetectEsDate(std::string_view text,
                                             bool old_index);

}  // namespace sdb::connector
