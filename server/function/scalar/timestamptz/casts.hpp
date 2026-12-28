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

#include "server/function/scalar/timestamptz/date_func.hpp"

namespace duckdb {

class BuiltinFunctions;

struct ICUMakeDate : public ICUDateFunc {
  static date_t Operation(Calendar* calendar, timestamp_tz_t instant);

  static bool CastToDate(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters);
  static bool CastNsToDate(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters);

  static BoundCastInfo BindCastToDate(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo BindCastNsToDate(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);

  static void AddCasts(BuiltinFunctions& loader);

  static date_t ToDate(ClientContext& context, timestamp_tz_t instant);
};

struct ICUToTimeTZ : public ICUDateFunc {
  static dtime_tz_t Operation(Calendar* calendar, dtime_tz_t timetz);

  //! Returns false if the instant cannot be converted. If no error_message is
  //! provided, an out-of-range time zone offset throws, otherwise the error is
  //! written to error_message.
  static bool ToTimeTZ(Calendar* calendar, timestamp_tz_t instant,
                       dtime_tz_t& result,
                       optional_ptr<std::string> error_message = nullptr);

  static bool CastToTimeTZ(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters);
  static bool CastToTimeTZNs(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters);
  template<typename SOURCE>
  static bool CastFromTime(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters);
  template<typename SOURCE>
  static bool CastFromTimestamp(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters);

  static BoundCastInfo BindCastToTimeTZ(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo BindCastFromTime(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);

  static void AddCasts(BuiltinFunctions& loader);
};

}  // namespace duckdb
