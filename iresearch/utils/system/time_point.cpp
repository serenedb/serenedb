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

#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {

static double TicksPerNano() {
  static const double ticks_per_nano =
    absl::base_internal::CycleClock::Frequency() / 1e9;
  return ticks_per_nano;
}

int64_t TimePoint::FromNanos(int64_t nanos) {
  return static_cast<int64_t>(static_cast<double>(nanos) * TicksPerNano());
}

int64_t TimePoint::ToNanos(int64_t ticks) {
  return static_cast<int64_t>(static_cast<double>(ticks) / TicksPerNano());
}

}  // namespace duckdb
