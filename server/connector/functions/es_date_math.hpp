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
#include <expected>
#include <iresearch/icu/datetime/timezone.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "connector/functions/es_date.hpp"

namespace sdb::connector {

// What `now` is in a request: the same in all of it, and read only if asked
// for.
class EsClock {
 public:
  EsClock() = default;
  explicit EsClock(std::optional<int64_t> now) : _now{now} {}

  // In milliseconds since 1970.
  int64_t Now();
  std::optional<int64_t> Asked() const { return _now; }

 private:
  std::optional<int64_t> _now;
};

struct EsDateContext {
  EsClock* clock = nullptr;
  // Of dates that don't name an offset; null = UTC.
  const duckdb::datetime::TimeZone* zone = nullptr;
};

// A `time_zone`: an offset or the name of a zone. The error is why it is none.
std::expected<std::unique_ptr<duckdb::datetime::TimeZone>, std::string>
ReadEsTimeZone(std::string_view text);

// A date of a query: one in the format, "now", or one of them with steps, as in
// "now-1d/d" and "2026-01-01||+1M". A rounded date is all of what it is rounded
// to. The error is why it is none.
std::expected<EsDate, std::string> ReadEsQueryDate(
  std::string_view text, std::string_view format, const EsDateContext& context);

// The same for a date_nanos, which can still be out of its range.
std::expected<EsNanos, std::string> ReadEsQueryNanos(
  std::string_view text, std::string_view format, const EsDateContext& context);

}  // namespace sdb::connector
