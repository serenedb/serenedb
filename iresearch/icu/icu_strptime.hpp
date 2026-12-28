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

#include <string>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/icu/icu_datefunc.hpp"

namespace duckdb {

class BuiltinFunctions;

void RegisterICUStrptimeFunctions(BuiltinFunctions& loader);

class TimestampTzReader {
 public:
  explicit TimestampTzReader(ClientContext& context);
  TimestampTzReader(const TimestampTzReader&) = delete;
  TimestampTzReader& operator=(const TimestampTzReader&) = delete;

  bool TryRead(string_t text, const StrpTimeFormat& format,
               timestamp_tz_t& result);
  bool TryRead(string_t text, const StrpTimeFormat& format,
               timestamp_tz_ns_t& result);

 private:
  ICUDateFunc::CalendarCacheState _calendars;
  std::string _error;
  CastParameters _parameters{false, &_error};
};

}  // namespace duckdb
