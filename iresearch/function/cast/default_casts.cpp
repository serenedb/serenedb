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

#include "iresearch/function/cast/default_casts.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/text_parse.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/null_value.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/cast/cast_statistics.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

void CastParameters::InterruptCheck() const {
  if (context) {
    context->InterruptCheck();
  }
}

BindCastInfo::~BindCastInfo() = default;

BoundCastData::~BoundCastData() = default;

CastStatisticsInput::CastStatisticsInput(BoundCastInfo& bound_cast_p,
                                         const LogicalType& source_type_p,
                                         const LogicalType& target_type_p,
                                         const BaseStatistics& child_stats_p,
                                         optional_ptr<ClientContext> context_p)
  : source_type(source_type_p),
    target_type(target_type_p),
    child_stats(child_stats_p),
    context(context_p),
    bound_cast(bound_cast_p) {}

void CastStatisticsInput::SetFunction(cast_function_t new_function) {
  bound_cast.function = new_function;
}

optional_ptr<BoundCastData> CastStatisticsInput::CastData() const {
  return bound_cast.GetCastData();
}

BoundCastInfo::BoundCastInfo(cast_function_t function_p,
                             std::unique_ptr<BoundCastData> cast_data_p,
                             init_cast_local_state_t init_local_state_p)
  : function(function_p),
    init_local_state(init_local_state_p),
    cast_data(std::move(cast_data_p)) {}

BoundCastInfo BoundCastInfo::Copy() const {
  auto result = BoundCastInfo(function, cast_data ? cast_data->Copy() : nullptr,
                              init_local_state);
  result.statistics = statistics;
  result.bucket_rewrite = bucket_rewrite;
  result.annotates_predicate = annotates_predicate;
  return result;
}

std::unique_ptr<BaseStatistics> BoundCastInfo::PropagateStatistics(
  const LogicalType& source_type, const LogicalType& target_type,
  const BaseStatistics& child_stats, optional_ptr<ClientContext> context) {
  if (!statistics) {
    return nullptr;
  }
  CastStatisticsInput input(*this, source_type, target_type, child_stats,
                            context);
  return statistics(input);
}

bool DefaultCasts::NopCast(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters) {
  result.Reference(source);
  return true;
}

void HandleCastError::AssignError(std::string_view error_message,
                                  CastParameters& parameters,
                                  std::string_view error_subtype) {
  AssignError(error_message, parameters.error_message, parameters.cast_source,
              parameters.query_location, error_subtype);
}

void HandleCastError::AssignError(std::string_view error_message,
                                  std::string* error_message_ptr,
                                  optional_ptr<const Expression> cast_source,
                                  QueryLocation error_location,
                                  std::string_view error_subtype) {
  std::string_view column_prefix;
  std::string_view column;
  if (cast_source && cast_source->HasAlias()) {
    column_prefix = " when casting from source column ";
    column = cast_source->GetAlias().GetIdentifierName();
  }
  if (!error_message_ptr) {
    if (error_subtype.empty()) {
      throw ConversionException(
        error_location, absl::StrCat(error_message, column_prefix, column));
    }
    throw ConversionException(
      Exception::InitializeExtraInfo(error_subtype, error_location),
      absl::StrCat(error_message, column_prefix, column));
  }
  if (error_message_ptr->empty()) {
    *error_message_ptr = absl::StrCat(error_message, column_prefix, column);
  }
}

namespace {

std::string_view StringToDecimalErrorSubtype(string_t input,
                                             char decimal_separator) {
  std::string_view text(input.GetData(), input.GetSize());
  while (!text.empty() && absl::ascii_isspace(text.front())) {
    text.remove_prefix(1);
  }
  while (!text.empty() && absl::ascii_isspace(text.back())) {
    text.remove_suffix(1);
  }
  if (absl::EqualsIgnoreCase(text, "nan")) {
    return HandleCastError::FEATURE_NOT_SUPPORTED;
  }
  if (!text.empty() && (text.front() == '+' || text.front() == '-')) {
    text.remove_prefix(1);
  }
  if (absl::EqualsIgnoreCase(text, "infinity") ||
      absl::EqualsIgnoreCase(text, "inf")) {
    return HandleCastError::NUMERIC_VALUE_OUT_OF_RANGE;
  }
  if (TextParse::DecimalSyntax(input.GetData(), input.GetSize(),
                               decimal_separator)) {
    return HandleCastError::NUMERIC_VALUE_OUT_OF_RANGE;
  }
  return std::string_view();
}

}  // namespace

void HandleCastError::AssignStringToDecimalError(string_t input, uint8_t width,
                                                 uint8_t scale,
                                                 char decimal_separator,
                                                 CastParameters& parameters) {
  const auto error = absl::StrCat("Could not convert string \"", input.AsView(),
                                  "\" to DECIMAL(", width, ",", scale, ")");
  AssignError(error, parameters,
              parameters.error_message
                ? std::string_view()
                : StringToDecimalErrorSubtype(input, decimal_separator));
}

// NULL cast only works if all values in source are NULL, otherwise an
// unimplemented cast exception is thrown
bool DefaultCasts::TryVectorNullCast(Vector& source, Vector& result,
                                     idx_t count, CastParameters& parameters) {
  bool success = true;
  if (VectorOperations::HasNotNull(source)) {
    HandleCastError::AssignError(
      TryCast::UnimplementedCastMessage(source.GetType(), result.GetType()),
      parameters);
    success = false;
  }
  ConstantVector::SetNull(result, count_t(count));
  return success;
}

bool DefaultCasts::ReinterpretCast(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
  result.Reinterpret(source);
  return true;
}

bool BoundCastInfo::IsNopCast() const {
  return function == DefaultCasts::NopCast;
}

bool BoundCastInfo::IsNullCast() const {
  return function == DefaultCasts::TryVectorNullCast;
}

static bool NullTypeCast(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  // cast a NULL to another type, just copy the properties and change the type
  ConstantVector::SetNull(result, count_t(count));
  return true;
}

BoundCastInfo DefaultCasts::Reinterpreting(BoundCastInfo cast) {
  if (cast.IsNopCast()) {
    cast.SetFunction(ReinterpretCast);
    cast.SetStatisticsCallback(CastStatistics::Propagate);
  }
  return cast;
}

BoundCastInfo DefaultCasts::GetDefaultCastFunction(BindCastInput& input,
                                                   const LogicalType& source,
                                                   const LogicalType& target) {
  D_ASSERT(source != target);

  if (target.id() == LogicalTypeId::VARIANT) {
    return ImplicitToVariantCast(input, source, target);
  }

  // then check if were casting to a union
  if (source.id() != LogicalTypeId::UNION &&
      source.id() != LogicalTypeId::SQLNULL &&
      source.id() != LogicalTypeId::VARIANT &&
      target.id() == LogicalTypeId::UNION) {
    return ImplicitToUnionCast(input, source, target);
  }

  // else, switch on source type
  switch (source.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return NumericCastSwitch(input, source, target);
    case LogicalTypeId::POINTER:
      return PointerCastSwitch(input, source, target);
    case LogicalTypeId::UUID:
      return UUIDCastSwitch(input, source, target);
    case LogicalTypeId::DECIMAL:
      return DecimalCastSwitch(input, source, target);
    case LogicalTypeId::DATE:
      return DateCastSwitch(input, source, target);
    case LogicalTypeId::TIME:
      return TimeCastSwitch(input, source, target);
    case LogicalTypeId::TIME_NS:
      return TimeNsCastSwitch(input, source, target);
    case LogicalTypeId::TIME_TZ:
      return TimeTzCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP:
      return TimestampCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP_TZ:
      return TimestampTzCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TimestampTzNsCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP_NS:
      return TimestampNsCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP_MS:
      return TimestampMsCastSwitch(input, source, target);
    case LogicalTypeId::TIMESTAMP_SEC:
      return TimestampSecCastSwitch(input, source, target);
    case LogicalTypeId::INTERVAL:
      return IntervalCastSwitch(input, source, target);
    case LogicalTypeId::VARCHAR:
      return StringCastSwitch(input, source, target);
    case LogicalTypeId::BLOB:
      return BlobCastSwitch(input, source, target);
    case LogicalTypeId::BIT:
      return BitCastSwitch(input, source, target);
    case LogicalTypeId::SQLNULL:
      return NullTypeCast;
    case LogicalTypeId::MAP:
      return MapCastSwitch(input, source, target);
    case LogicalTypeId::STRUCT:
      return StructCastSwitch(input, source, target);
    case LogicalTypeId::TUPLE:
      return TupleCastSwitch(input, source, target);
    case LogicalTypeId::LIST:
      return ListCastSwitch(input, source, target);
    case LogicalTypeId::UNION:
      return UnionCastSwitch(input, source, target);
    case LogicalTypeId::VARIANT:
      return VariantCastSwitch(input, source, target);
    case LogicalTypeId::ENUM:
      return EnumCastSwitch(input, source, target);
    case LogicalTypeId::ARRAY:
      return ArrayCastSwitch(input, source, target);
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return GeoCastSwitch(input, source, target);
    case LogicalTypeId::TYPE:
      return TypeCastSwitch(input, source, target);
    case LogicalTypeId::BIGNUM:
      return BignumCastSwitch(input, source, target);
    default:
      return nullptr;
  }
}

}  // namespace duckdb
