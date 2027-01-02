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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

void CastParameters::InterruptCheck() const {
  if (context) {
    context->InterruptCheck();
  }
}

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
  result.parallel_unsafe = parallel_unsafe;
  result.SetTextForm(text_form, extra_float_digits);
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
                                  CastParameters& parameters, int errcode,
                                  std::string_view hint) {
  AssignError(error_message, parameters.error_message, errcode,
              parameters.source_name, parameters.query_location, hint);
}

void HandleCastError::AssignError(std::string_view error_message,
                                  std::string* error_message_ptr, int errcode,
                                  optional_ptr<const Identifier> source_name,
                                  QueryLocation error_location,
                                  std::string_view hint) {
  std::string_view column_prefix;
  std::string_view column;
  if (source_name && !source_name->empty()) {
    column_prefix = " when casting from source column ";
    column = source_name->GetIdentifierName();
  }
  if (!error_message_ptr) {
    THROW_SQL_ERROR(ERR_CODE(errcode),
                    ERR_MSG(error_message, column_prefix, column),
                    ERR_HINT(hint), CURSOR_POS(error_location));
  }
  if (error_message_ptr->empty()) {
    *error_message_ptr = absl::StrCat(error_message, column_prefix, column,
                                      hint.empty() ? "" : "\n", hint);
  }
}

namespace {

int StringToDecimalErrcode(string_t input, char decimal_separator) {
  std::string_view text(input.GetData(), input.GetSize());
  while (!text.empty() && absl::ascii_isspace(text.front())) {
    text.remove_prefix(1);
  }
  while (!text.empty() && absl::ascii_isspace(text.back())) {
    text.remove_suffix(1);
  }
  if (absl::EqualsIgnoreCase(text, "nan")) {
    return ERRCODE_FEATURE_NOT_SUPPORTED;
  }
  if (!text.empty() && (text.front() == '+' || text.front() == '-')) {
    text.remove_prefix(1);
  }
  if (absl::EqualsIgnoreCase(text, "infinity") ||
      absl::EqualsIgnoreCase(text, "inf")) {
    return ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE;
  }
  if (TextParse::DecimalSyntax(input.GetData(), input.GetSize(),
                               decimal_separator)) {
    return ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE;
  }
  return ERRCODE_INVALID_TEXT_REPRESENTATION;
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
                ? ERRCODE_INVALID_TEXT_REPRESENTATION
                : StringToDecimalErrcode(input, decimal_separator));
}

void HandleCastError::AssignStringToTimeError(string_t input,
                                              CastParameters& parameters) {
  AssignError(Time::ConversionError(input.AsView()), parameters,
              parameters.error_message
                ? ERRCODE_INVALID_DATETIME_FORMAT
                : Time::ConversionErrcode(input.AsView()));
}

// NULL cast only works if all values in source are NULL, otherwise an
// unimplemented cast exception is thrown
bool DefaultCasts::TryVectorNullCast(Vector& source, Vector& result,
                                     idx_t count, CastParameters& parameters) {
  bool success = true;
  if (VectorOperations::HasNotNull(source)) {
    HandleCastError::AssignError(
      TryCast::NoCastText(source.GetType().ToString(),
                          result.GetType().ToString()),
      parameters, ERRCODE_CANNOT_COERCE);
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
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::INTERVAL:
      return TemporalCastSwitch(input, source, target);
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
    case LogicalTypeId::TUPLE:
      return StructCastSwitch(input, source, target);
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
