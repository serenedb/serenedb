////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>

#include "iresearch/types/interval.hpp"

namespace duckdb {

class BuiltinFunctions;

[[noreturn]] void ThrowZoneOfDays(interval_t zone);

//! The seconds east of Greenwich of a zone that is given as an interval
inline int64_t SecondsOfZone(interval_t zone) {
  if (zone.months != 0 || zone.days != 0) [[unlikely]] {
    ThrowZoneOfDays(zone);
  }
  return zone.micros / Interval::MICROS_PER_SEC;
}

void RegisterICUTimeZoneFunctions(BuiltinFunctions& loader);

}  // namespace duckdb
