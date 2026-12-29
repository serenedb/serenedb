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
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/operator/string_cast.hpp"

namespace duckdb {
namespace {

template<LogicalTypeId ID, typename T>
struct TemporalType {
  static constexpr auto kId = ID;
  using Type = T;
};

template<typename... TYPES>
struct BasicTemporalAxis : irs::Axis<TYPES::kId...> {
  static constexpr LogicalTypeId Of(LogicalTypeId id) noexcept { return id; }

  static constexpr bool Contains(LogicalTypeId id) noexcept {
    return ((id == TYPES::kId) || ...);
  }

  template<LogicalTypeId K, typename F>
  static decltype(auto) Call(F&& f) {
    constexpr auto& kKeys = BasicTemporalAxis::kKeys;
    constexpr auto kAt = absl::c_find(kKeys, K) - kKeys.begin();
    return std::forward<F>(f)
      .template operator()<typename TYPES...[kAt] ::Type>();
  }
};

using TemporalAxis = BasicTemporalAxis<
  TemporalType<LogicalTypeId::DATE, date_t>,
  TemporalType<LogicalTypeId::TIME, dtime_t>,
  TemporalType<LogicalTypeId::TIME_NS, dtime_ns_t>,
  TemporalType<LogicalTypeId::TIME_TZ, dtime_tz_t>,
  TemporalType<LogicalTypeId::TIMESTAMP, timestamp_t>,
  TemporalType<LogicalTypeId::TIMESTAMP_TZ, timestamp_tz_t>,
  TemporalType<LogicalTypeId::TIMESTAMP_NS, timestamp_ns_t>,
  TemporalType<LogicalTypeId::TIMESTAMP_TZ_NS, timestamp_tz_ns_t>,
  TemporalType<LogicalTypeId::TIMESTAMP_MS, timestamp_ms_t>,
  TemporalType<LogicalTypeId::TIMESTAMP_SEC, timestamp_sec_t>,
  TemporalType<LogicalTypeId::INTERVAL, interval_t>>;

template<typename T>
struct WithoutZone {
  using Type = T;
};

template<int64_t P>
struct WithoutZone<timestamp_base_t<P, true>> {
  using Type = timestamp_base_t<P, false>;
};

template<typename SRC, typename DST>
[[gnu::noinline]] bool TimestampFailure(CastParameters& parameters) {
  HandleCastError::AssignError(TemporalCast::ErrorText<SRC, DST>(), parameters,
                               TemporalCast::COARSENS_TIMESTAMP<SRC, DST>
                                 ? HandleCastError::DATETIME_VALUE_OUT_OF_RANGE
                                 : std::string_view{});
  return false;
}

struct TryCastTimestamp {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters) {
    if (TemporalCast::Try(input, result)) [[likely]] {
      return true;
    }
    return TimestampFailure<SRC, DST>(parameters);
  }
};

template<typename SRC, typename DST>
bool TimeOfDayCast(Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
  bool all_converted = true;
  UnaryExecutor::Execute<SRC, DST>(
    source, result, count, [&](SRC input) -> std::optional<DST> {
      DST output;
      if (TemporalCast::Try(input, output)) [[likely]] {
        return output;
      }
      if (input.IsFinite()) {
        all_converted = TimestampFailure<SRC, DST>(parameters);
      }
      return std::nullopt;
    });
  return all_converted;
}

template<typename SRC, typename DST>
BoundCastInfo TemporalCastInfo() {
  if constexpr (std::is_same_v<SRC, DST>) {
    return DefaultCasts::ReinterpretCast;
  } else if constexpr (!TemporalCast::IS_TIMESTAMP<SRC>) {
    return BoundCastInfo(
      &VectorCastHelpers::TryCastLoop<SRC, DST, duckdb::TryCast>);
  } else if constexpr (TemporalCast::IS_TIME<DST>) {
    return BoundCastInfo(&TimeOfDayCast<SRC, DST>);
  } else {
    return BoundCastInfo(
      &VectorCastHelpers::TryCastErrorLoop<SRC, DST, TryCastTimestamp>);
  }
}

}  // namespace

BoundCastInfo DefaultCasts::TemporalCastSwitch(BindCastInput&,
                                               const LogicalType& source,
                                               const LogicalType& target) {
  if (target.id() == LogicalTypeId::VARCHAR) {
    return irs::Resolve<TemporalAxis>(source.id(), []<typename SRC> {
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<SRC, duckdb::StringCast>);
    });
  }
  if (!TemporalAxis::Contains(target.id()) ||
      (source.id() == LogicalTypeId::TIMESTAMP_TZ_NS &&
       target.id() == LogicalTypeId::TIMESTAMP)) {
    return TryVectorNullCast;
  }
  return irs::Resolve<TemporalAxis>(source.id(), [&]<typename SRC> {
    return irs::Resolve<TemporalAxis>(
      target.id(), []<typename DST> -> BoundCastInfo {
        using To = typename WithoutZone<DST>::Type;
        if constexpr (TemporalCast::Exists<SRC, To>()) {
          return TemporalCastInfo<typename WithoutZone<SRC>::Type, To>();
        } else {
          return TryVectorNullCast;
        }
      });
  });
}

}  // namespace duckdb
