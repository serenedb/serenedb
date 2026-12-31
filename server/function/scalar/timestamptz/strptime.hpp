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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/string_type.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"

namespace duckdb {

class BuiltinFunctions;

void RegisterICUStrptimeFunctions(BuiltinFunctions& loader);

std::unique_ptr<FunctionData> BindZonedStrptime(
  BindScalarFunctionInput& input, std::vector<StrpTimeFormat> formats,
  bool has_nanos);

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
  explicit TimestampTzReader(const ICUDateFunc::BindData& zone)
    : _calendars(zone), _gregorian(zone.IsGregorian()) {}

  ICUDateFunc::CalendarCacheState _calendars;
  bool _gregorian;
  std::string _error;
  CastParameters _parameters{false, &_error};
};

}  // namespace duckdb
