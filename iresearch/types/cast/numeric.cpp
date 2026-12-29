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

#include "iresearch/types/statistics/numeric.hpp"

#include <type_traits>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/operator/numeric_cast.hpp"
#include "iresearch/types/operator/string_cast.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/uuid.hpp"

namespace duckdb {

struct UncheckedNumericCast {
  template<typename SRC, typename DST>
  static DST Operation(SRC input) {
    return static_cast<DST>(input);
  }
};

template<typename SRC, typename DST>
static std::unique_ptr<BaseStatistics> PropagateNumericCastStatistics(
  CastStatisticsInput& input) {
  input.SetFunction(
    &VectorCastHelpers::TryCastLoop<SRC, DST, duckdb::NumericTryCast>);
  const auto& stats = input.child_stats;
  auto result = CastStatistics::PropagateBounds(
    stats, input.target_type, [&](BaseStatistics& bounds) {
      D_ASSERT(stats.GetType().InternalType() == GetTypeId<SRC>());
      DST min;
      DST max;
      if (!duckdb::NumericTryCast::Operation(
            NumericStats::GetMinUnsafe<SRC>(stats), min) ||
          !duckdb::NumericTryCast::Operation(
            NumericStats::GetMaxUnsafe<SRC>(stats), max)) {
        return false;
      }
      NumericStats::SetMin<DST>(bounds, min);
      NumericStats::SetMax<DST>(bounds, max);
      return true;
    });
  if (result) {
    input.SetFunction(
      &VectorCastHelpers::TemplatedCastLoop<SRC, DST, UncheckedNumericCast>);
  }
  return result;
}

template<typename SRC, typename DST>
static BoundCastInfo GetNumericCast() {
  auto result = BoundCastInfo(
    &VectorCastHelpers::TryCastLoop<SRC, DST, duckdb::NumericTryCast>);
  if constexpr (std::is_integral<SRC>::value && std::is_integral<DST>::value &&
                !std::is_same<SRC, bool>::value &&
                !std::is_same<DST, bool>::value) {
    result.SetStatisticsCallback(PropagateNumericCastStatistics<SRC, DST>);
  }
  return result;
}

template<typename ARCH, typename SRC>
[[gnu::always_inline]] static inline void IntegerToVarcharLoop(
  const UnifiedVectorFormat& data, bool constant, idx_t rows, Vector& result) {
  const auto values = UnifiedVectorFormat::GetData<SRC>(data);
  if (constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  } else {
    result.SetVectorType(VectorType::FLAT_VECTOR);
  }
  auto strings = constant ? ConstantVector::GetData<string_t>(result)
                          : FlatVector::GetDataMutable<string_t>(result);
  auto& validity = constant ? ConstantVector::Validity(result)
                            : FlatVector::ValidityMutable(result);
  auto& heap = StringVector::GetStringHeap(result);
  for (idx_t row = 0; row < rows; row++) {
    const auto idx = data.sel->get_index(row);
    if (!data.validity.RowIsValid(idx)) {
      validity.SetInvalid(row);
      continue;
    }
    const SRC value = values[idx];
    bool negative = false;
    if constexpr (std::is_signed<SRC>::value && !ARCH::NON_NEGATIVE) {
      negative = value < 0;
    }
    const uint64_t magnitude = NumberText::Magnitude(value);
    const uint32_t digits = NumberText::Digits(magnitude);
    auto& target = strings[row];
    target = heap.EmptyString(digits + negative);
    char* out = target.GetDataWriteable();
    *out = '-';
    ARCH::WriteUnsignedExact(magnitude, digits, out + negative);
    target.Finalize();
  }
}

template<typename SRC>
static bool IntegerToVarchar(Vector& source, Vector& result, idx_t count,
                             CastParameters&) {
  UnifiedVectorFormat data;
  source.ToUnifiedFormat(data);
  const auto values = UnifiedVectorFormat::GetData<SRC>(data);
  const bool constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const idx_t rows = constant ? 1 : count;
  const auto choice = NumberText::ChooseIntegers<SRC>(rows, [&](idx_t row) {
    const auto idx = data.sel->get_index(row);
    return data.validity.RowIsValid(idx) ? values[idx] : SRC();
  });
  NumberText::WithIntegers<SRC>(
    choice, [&](auto arch) __attribute__((always_inline)) {
      IntegerToVarcharLoop<decltype(arch), SRC>(data, constant, rows, result);
    });
  return true;
}

static bool UHugeintToUUID(Vector& source, Vector& result, idx_t count,
                           CastParameters&) {
  UnaryExecutor::Execute<uhugeint_t, hugeint_t>(
    source, result, count,
    [](uhugeint_t input) { return BaseUUID::FromUHugeint(input); });
  return true;
}

template<typename SRC>
static BoundCastInfo NumericToOther(const LogicalType& source,
                                    const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::DECIMAL:
      return BoundCastInfo(&VectorCastHelpers::ToDecimalCast<SRC>);
    case LogicalTypeId::VARCHAR:
      if constexpr (std::is_integral<SRC>::value &&
                    !std::is_same<SRC, bool>::value) {
        return BoundCastInfo(&IntegerToVarchar<SRC>);
      } else {
        return BoundCastInfo(
          &VectorCastHelpers::StringCast<SRC, duckdb::StringCast>);
      }
    case LogicalTypeId::BIT:
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<SRC, duckdb::NumericTryCastToBit>);
    case LogicalTypeId::BIGNUM:
      return Bignum::NumericToBignumCastSwitch(source);
    case LogicalTypeId::UUID:
      if constexpr (std::is_same_v<SRC, uhugeint_t>) {
        return BoundCastInfo(&UHugeintToUUID);
      } else {
        return DefaultCasts::TryVectorNullCast;
      }
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

BoundCastInfo DefaultCasts::NumericCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  return irs::Resolve<LogicalNumericAndBoolTypes>(
    source.id(), [&]<typename SRC> {
      return irs::ResolveOr<LogicalNumericAndBoolTypes>(
        target.id(), []<typename DST> { return GetNumericCast<SRC, DST>(); },
        [&] { return NumericToOther<SRC>(source, target); });
    });
}

}  // namespace duckdb
