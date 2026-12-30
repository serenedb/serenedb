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

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

template<typename SRC_TYPE, typename RES_TYPE>
static bool EnumEnumCast(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  auto& enum_dictionary = EnumType::GetValuesInsertOrder(source.GetType());
  auto dictionary_data = FlatVector::GetData<string_t>(enum_dictionary);
  auto res_enum_type = result.GetType();

  VectorTryCastData vector_cast_data(result, parameters);
  UnaryExecutor::Execute<SRC_TYPE, RES_TYPE>(
    source, result, count, [&](SRC_TYPE value) -> std::optional<RES_TYPE> {
      auto key = EnumType::GetPos(res_enum_type, dictionary_data[value]);
      if (key == -1) {
        if (!parameters.error_message) {
          HandleCastError::AssignError(
            CastExceptionText<string_t>(dictionary_data[value],
                                        source.GetType(), res_enum_type),
            vector_cast_data.parameters, ERRCODE_INVALID_TEXT_REPRESENTATION);
          vector_cast_data.all_converted = false;
        }
        return std::nullopt;
      } else {
        return UnsafeNumericCast<RES_TYPE>(key);
      }
    });
  return vector_cast_data.all_converted;
}

template<typename SRC_TYPE>
static BoundCastInfo EnumEnumCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target) {
  return irs::Resolve<EnumTypes>(target.InternalType(), [&]<typename T> {
    return EnumEnumCast<SRC_TYPE, T>;
  });
}

template<typename SRC>
static bool EnumToVarcharCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  auto& enum_dictionary = EnumType::GetValuesInsertOrder(source.GetType());
  auto dictionary_data = FlatVector::GetData<string_t>(enum_dictionary);

  UnaryExecutor::Execute<SRC, string_t>(
    source, result, count,
    [&](SRC enum_idx) { return dictionary_data[enum_idx]; });
  return true;
}

struct EnumBoundCastData : public BoundCastData {
  EnumBoundCastData(BoundCastInfo to_varchar_cast,
                    BoundCastInfo from_varchar_cast)
    : to_varchar_cast(std::move(to_varchar_cast)),
      from_varchar_cast(std::move(from_varchar_cast)) {}

  BoundCastInfo to_varchar_cast;
  BoundCastInfo from_varchar_cast;

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<EnumBoundCastData>(to_varchar_cast.Copy(),
                                               from_varchar_cast.Copy());
  }
};

static std::unique_ptr<BoundCastData> BindEnumCast(BindCastInput& input,
                                                   const LogicalType& source,
                                                   const LogicalType& target) {
  auto to_varchar_cast = input.GetCastFunction(source, LogicalType::VARCHAR);
  auto from_varchar_cast = input.GetCastFunction(LogicalType::VARCHAR, target);
  return std::make_unique<EnumBoundCastData>(std::move(to_varchar_cast),
                                             std::move(from_varchar_cast));
}

struct EnumCastLocalState : public FunctionLocalState {
 public:
  std::unique_ptr<FunctionLocalState> to_varchar_local;
  std::unique_ptr<FunctionLocalState> from_varchar_local;
};

static std::unique_ptr<FunctionLocalState> InitEnumCastLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<EnumBoundCastData>(*parameters.cast_data);
  auto result = std::make_unique<EnumCastLocalState>();

  if (cast_data.from_varchar_cast.HasInitLocalState()) {
    CastLocalStateParameters from_varchar_params(
      parameters, cast_data.from_varchar_cast.GetCastData());
    result->from_varchar_local =
      cast_data.from_varchar_cast.InitLocalState(from_varchar_params);
  }
  if (cast_data.to_varchar_cast.HasInitLocalState()) {
    CastLocalStateParameters to_varchar_params(
      parameters, cast_data.to_varchar_cast.GetCastData());
    result->to_varchar_local =
      cast_data.to_varchar_cast.InitLocalState(to_varchar_params);
  }
  return std::move(result);
}

static bool EnumToAnyCast(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
  auto& cast_data = downCast<EnumBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<EnumCastLocalState>(*parameters.local_state);

  Vector varchar_cast(LogicalType::VARCHAR, count);

  // cast to varchar
  CastParameters to_varchar_params(parameters,
                                   cast_data.to_varchar_cast.GetCastData(),
                                   lstate.to_varchar_local);
  if (!cast_data.to_varchar_cast.Cast(source, varchar_cast, count,
                                      to_varchar_params)) {
    return false;
  }

  // cast from varchar to the target
  CastParameters from_varchar_params(parameters,
                                     cast_data.from_varchar_cast.GetCastData(),
                                     lstate.from_varchar_local);
  return cast_data.from_varchar_cast.Cast(varchar_cast, result, count,
                                          from_varchar_params);
}

BoundCastInfo DefaultCasts::EnumCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  auto enum_physical_type = source.InternalType();

  if (target.id() == LogicalTypeId::ENUM) {
    // This means they are both ENUMs, but of different types.
    return irs::Resolve<EnumTypes>(enum_physical_type, [&]<typename T> {
      return EnumEnumCastSwitch<T>(input, source, target);
    });
  }
  if (target == LogicalType::VARCHAR) {
    return irs::Resolve<EnumTypes>(
      enum_physical_type, [&]<typename T> { return EnumToVarcharCast<T>; });
  }
  // Otherwise, fall back to ANY cast
  return BoundCastInfo(EnumToAnyCast, BindEnumCast(input, source, target),
                       InitEnumCastLocalState);
}

}  // namespace duckdb
