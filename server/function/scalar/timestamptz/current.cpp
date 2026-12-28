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

#include "server/function/scalar/timestamptz/current.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/catalog/transaction.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"
#include "server/function/scalar/timestamptz/date_add.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

static void CurrentTimeFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(input.ColumnCount() == 0);
  auto& context = state.GetContext();
  ICUDateFunc::BindData data(context);

  dtime_tz_t result_time(dtime_t(0), 0);
  ICUToTimeTZ::ToTimeTZ(
    data.calendar.get(),
    sdb::ConnectionContext::Get(context).Transaction().Start(), result_time);
  auto val = Value::TIMETZ(result_time);
  result.Reference(val, count_t(input.size()));
}

static void CurrentDateFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(input.ColumnCount() == 0);
  auto& context = state.GetContext();
  auto val = Value::DATE(ICUMakeDate::ToDate(
    context, sdb::ConnectionContext::Get(context).Transaction().Start()));
  result.Reference(val, count_t(input.size()));
}

static ScalarFunction GetCurrentTimeFunction() {
  ScalarFunction current_time({}, LogicalType::TIME_TZ, CurrentTimeFunction);
  current_time.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  current_time.SetFallible();
  return current_time;
}

static ScalarFunction GetCurrentDateFunction() {
  ScalarFunction current_date({}, LogicalType::DATE, CurrentDateFunction);
  current_date.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return current_date;
}

void RegisterICUCurrentFunctions(BuiltinFunctions& loader) {
  ScalarFunctionSet current_time("get_current_time");
  current_time.AddFunction(GetCurrentTimeFunction());
  loader.AddFunction(std::move(current_time));

  for (const auto name : {"current_date", "today"}) {
    ScalarFunctionSet current_date(name);
    current_date.AddFunction(GetCurrentDateFunction());
    loader.AddFunction(std::move(current_date));
  }
}

}  // namespace duckdb
