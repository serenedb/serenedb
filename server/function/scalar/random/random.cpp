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

#include <bit>
#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/random/functions.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/scalar_fast.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

uint64_t UpperBits(hugeint_t uuid) {
  return static_cast<uint64_t>(uuid.upper) ^ (uint64_t{1} << 63);
}

std::optional<uint32_t> VersionOf(hugeint_t uuid) {
  const bool standard = uuid.lower >> 62 == 0b10;
  return standard
           ? std::optional(static_cast<uint32_t>(UpperBits(uuid) >> 12 & 0xF))
           : std::nullopt;
}

std::optional<timestamp_t> TimestampOf(hugeint_t uuid) {
  const auto bits = UpperBits(uuid);
  switch (VersionOf(uuid).value_or(0)) {
    case 1: {
      constexpr int64_t gregorian_to_unix_epoch =
        141427 * Interval::MICROS_PER_DAY;
      const auto ticks =
        (bits & 0xFFF) << 48 | (bits >> 16 & 0xFFFF) << 32 | bits >> 32;
      return timestamp_t{static_cast<int64_t>(ticks / 10) -
                         gregorian_to_unix_epoch};
    }
    case 7:
      return timestamp_t{static_cast<int64_t>(bits >> 16) *
                         Interval::MICROS_PER_MSEC};
    default:
      return std::nullopt;
  }
}

void ExtractVersionFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::Execute<hugeint_t, uint32_t>(args.data[0], result, VersionOf);
}

void ExtractTimestampFunction(DataChunk& args, ExpressionState&,
                              Vector& result) {
  UnaryExecutor::Execute<hugeint_t, timestamp_t>(args.data[0], result,
                                                 TimestampOf);
}

struct RandomLocalState : public FunctionLocalState {
  explicit RandomLocalState(uint64_t seed) : random_engine(0) {
    random_engine.SetSeed(seed);
  }

  RandomEngine random_engine;
};

void RandomFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() == 0);
  auto& lstate =
    downCast<RandomLocalState>(*ExecuteFunctionState::GetFunctionState(state));

  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, args.size());
  lstate.random_engine.NextRandom(FlatVector::GetDataMutable<double>(result),
                                  args.size());
}

template<typename T>
T RandomBetween(RandomEngine& engine, T min, T max) {
  if (min > max) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("lower bound must be less than or equal to upper bound"));
  }
  const auto range = static_cast<uint64_t>(max) - static_cast<uint64_t>(min);
  const auto mask = ~uint64_t{0} >> std::countl_zero(range | 1);
  uint64_t offset;
  do {
    offset = engine.NextRandomInteger64() & mask;
  } while (offset > range);
  return static_cast<T>(static_cast<uint64_t>(min) + offset);
}

template<typename T>
void RandomBetweenFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& engine =
    downCast<RandomLocalState>(*ExecuteFunctionState::GetFunctionState(state))
      .random_engine;
  const auto mins = args.data[0].Values<T>();
  const auto maxs = args.data[1].Values<T>();
  auto rows = FlatVector::Writer<T>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    const auto min = mins[row];
    const auto max = maxs[row];
    if (min.IsValid() && max.IsValid()) {
      rows.WriteValue(RandomBetween(engine, min.GetValue(), max.GetValue()));
    } else {
      rows.WriteNull();
    }
  }
}

std::unique_ptr<FunctionLocalState> RandomInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& random_engine =
    sdb::ConnectionContext::Get(state.GetContext()).random_engine;
  absl::MutexLock guard(random_engine.lock);
  return std::make_unique<RandomLocalState>(
    random_engine.NextRandomInteger64());
}

void GenerateUUIDv4Function(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  D_ASSERT(args.ColumnCount() == 0);
  auto& lstate =
    downCast<RandomLocalState>(*ExecuteFunctionState::GetFunctionState(state));

  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, args.size());
  UUIDv4::GenerateRandomUUIDs(lstate.random_engine,
                              FlatVector::GetDataMutable<hugeint_t>(result),
                              args.size());
}

void GenerateUUIDv7Function(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  D_ASSERT(args.ColumnCount() == 0);
  auto& lstate =
    downCast<RandomLocalState>(*ExecuteFunctionState::GetFunctionState(state));

  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<hugeint_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); i++) {
    result_data.WriteValue(UUIDv7::GenerateRandomUUID(lstate.random_engine));
  }
}

void GenerateShiftedUUIDv7Function(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& engine =
    downCast<RandomLocalState>(*ExecuteFunctionState::GetFunctionState(state))
      .random_engine;
  const auto& info = downCast<ICUDateFunc::BindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  std::optional<TZCalendar> calendar;
  const auto shifts = args.data[0].Values<interval_t>();
  auto rows = FlatVector::Writer<hugeint_t>(result, args.size());
  std::optional<interval_exact_t> added;
  std::optional<ICUScalarFast::Moment> moment;
  int64_t second = 0;
  int64_t offset = 0;
  for (idx_t row = 0; row < args.size(); row++) {
    const auto entry = shifts[row];
    if (!entry.IsValid()) {
      rows.WriteNull();
      continue;
    }
    const interval_exact_t shift{entry.GetValue()};
    const timestamp_tz_t now{Timestamp::GetCurrentTimestamp()};
    if (static_cast<uint64_t>(now.value - second) >= Interval::MICROS_PER_SEC) {
      second = now.value - now.value % Interval::MICROS_PER_SEC;
      moment =
        info.lut ? ICUScalarFast::Moment::Of(*info.lut, second) : std::nullopt;
      added.reset();
    }
    timestamp_tz_t at;
    if (!moment || !moment->TryAddWithinPeriod(shift, at.value)) {
      if (!added || *added != shift) {
        if (!moment || !moment->TryAdd(*info.lut, shift, at.value)) {
          if (!calendar) {
            calendar.emplace(*info.calendar, info.cal_setting);
          }
          at = ICUDateFunc::Add(*calendar, timestamp_tz_t{second}, shift);
        }
        offset = at.value - second;
        added = shift;
      }
      at.value = second + offset;
    }
    const auto millis = (static_cast<uint64_t>(at.value) +
                         static_cast<uint64_t>(now.value - second)) /
                        static_cast<uint64_t>(Interval::MICROS_PER_MSEC);
    if (millis >= uint64_t{1} << 48) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("timestamp out of range for UUID version 7"),
        ERR_DETAIL("UUID version 7 supports timestamps from 1970-01-01 to "
                   "approximately year 10889."));
    }
    rows.WriteValue(UUIDv7::GenerateRandomUUID(engine, millis));
  }
}

ScalarFunction VolatileFunction(std::vector<LogicalType> arguments,
                                const LogicalType& type,
                                scalar_function_t function) {
  ScalarFunction result(std::move(arguments), type, std::move(function),
                        nullptr, nullptr, RandomInitLocalState);
  result.SetStability(FunctionStability::VOLATILE);
  return result;
}

}  // namespace

ScalarFunctionSet RandomFun::GetFunctions() {
  ScalarFunctionSet set("random");
  set.AddFunction(VolatileFunction({}, LogicalType::DOUBLE, RandomFunction));
  for (const auto& [type, function] : {
         std::pair{LogicalType::INTEGER, RandomBetweenFunction<int32_t>},
         std::pair{LogicalType::BIGINT, RandomBetweenFunction<int64_t>},
       }) {
    auto between = VolatileFunction({}, type, function);
    between.GetSignature().AddParameter("min", type).AddParameter("max", type);
    between.SetFallible();
    set.AddFunction(std::move(between));
  }
  return set;
}

ScalarFunction UUIDFun::GetFunction() { return UUIDv4Fun::GetFunction(); }

ScalarFunction UUIDv4Fun::GetFunction() {
  ScalarFunction uuid_v4_function({}, LogicalType::UUID, GenerateUUIDv4Function,
                                  nullptr, nullptr, RandomInitLocalState);
  // generate a random uuid v4
  uuid_v4_function.SetStability(FunctionStability::VOLATILE);
  return uuid_v4_function;
}

ScalarFunctionSet UUIDv7Fun::GetFunctions() {
  ScalarFunctionSet set("uuidv7");
  set.AddFunction(
    VolatileFunction({}, LogicalType::UUID, GenerateUUIDv7Function));
  auto shifted =
    VolatileFunction({}, LogicalType::UUID, GenerateShiftedUUIDv7Function);
  shifted.GetSignature().AddParameter("shift", LogicalType::INTERVAL);
  shifted.SetBindCallback(ICUDateFunc::Bind);
  shifted.SetFallible();
  set.AddFunction(std::move(shifted));
  return set;
}

ScalarFunction UUIDExtractVersionFun::GetFunction() {
  ScalarFunction function({}, LogicalType::UINTEGER, ExtractVersionFunction);
  function.GetSignature().AddParameter("uuid", LogicalType::UUID);
  return function;
}

ScalarFunction UUIDExtractTimestampFun::GetFunction() {
  ScalarFunction function({}, LogicalType::TIMESTAMP_TZ,
                          ExtractTimestampFunction);
  function.GetSignature().AddParameter("uuid", LogicalType::UUID);
  return function;
}

}  // namespace duckdb
