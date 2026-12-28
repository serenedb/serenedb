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

#include "iresearch/planner/expression/bound_cast_expression.hpp"

#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/pg/types/logical.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_default_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

enum class CastBindSource : uint8_t {
  CONTEXT,
  DEFAULT,
};

static std::unique_ptr<Expression> AddCastExpressionInternal(
  std::unique_ptr<Expression> expr, const LogicalType& target_type,
  BoundCastInfo bound_cast, bool try_cast, CastBindSource bind_source,
  optional_ptr<Binder> binder) {
  if (ExpressionBinder::GetExpressionReturnType(*expr) == target_type) {
    return expr;
  }
  if (target_type.id() == LogicalTypeId::LIST &&
      expr->GetReturnType().id() == LogicalTypeId::LIST &&
      ListType::GetChildType(target_type).id() == LogicalTypeId::ANY) {
    return expr;
  }
  if (bind_source == CastBindSource::DEFAULT) {
    return BoundCastExpression::CreateDefault(std::move(expr), target_type,
                                              std::move(bound_cast), try_cast);
  }
  auto cast = BoundCastExpression::Create(std::move(expr), target_type,
                                          std::move(bound_cast), try_cast);
  if (binder) {
    downCast<BoundFunctionExpression>(*cast).SetScope(binder->GetRunScope());
  }
  return cast;
}

static std::unique_ptr<Expression> AddCastToTypeInternal(
  std::unique_ptr<Expression> expr, const LogicalType& target_type,
  CastFunctionSet& cast_functions, GetCastFunctionInput& get_input,
  bool try_cast, CastBindSource bind_source, optional_ptr<Binder> binder) {
  D_ASSERT(expr);
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
    auto& parameter = downCast<BoundParameterExpression>(*expr);
    if (!target_type.IsValid()) {
      // invalidate the parameter
      parameter.ParameterData()->return_type = LogicalType::INVALID;
      parameter.SetReturnType(target_type);
      return expr;
    }
    if (parameter.ParameterData()->return_type.id() == LogicalTypeId::INVALID) {
      // we don't know the type of this parameter
      parameter.SetReturnType(target_type);
      return expr;
    }
    if (parameter.ParameterData()->return_type.id() == LogicalTypeId::UNKNOWN) {
      // prepared statement parameter cast - but there is no type, convert the
      // type
      parameter.ParameterData()->return_type = target_type.WithBases();
      parameter.SetReturnType(parameter.ParameterData()->return_type);
    }
    // prepared statement parameter already has a type
    if (parameter.ParameterData()->return_type == target_type) {
      // this type! we are done
      parameter.SetReturnType(parameter.ParameterData()->return_type);
      return expr;
    }
    // If this occurrence's own return_type still matches
    // parameter_data->return_type, the parameter was pinned by an inner cast on
    // this same occurrence (e.g. CAST(CAST($1 AS A) AS B)). Add a regular cast
    // on top instead of invalidating.
    if (parameter.GetReturnType() == parameter.ParameterData()->return_type) {
      auto cast_function = cast_functions.GetCastFunction(
        parameter.GetReturnType(), target_type, get_input);
      return AddCastExpressionInternal(std::move(expr), target_type,
                                       std::move(cast_function), try_cast,
                                       bind_source, binder);
    }
    // invalidate the type
    parameter.ParameterData()->return_type = LogicalType::INVALID;
    parameter.SetReturnType(target_type);
    return expr;
  } else if (expr->GetExpressionClass() == ExpressionClass::BOUND_DEFAULT) {
    D_ASSERT(target_type.IsValid());
    auto& def = downCast<BoundDefaultExpression>(*expr);
    def.SetReturnType(target_type);
  }
  if (!target_type.IsValid()) {
    return expr;
  }

  auto cast_function = cast_functions.GetCastFunction(expr->GetReturnType(),
                                                      target_type, get_input);
  return AddCastExpressionInternal(std::move(expr), target_type,
                                   std::move(cast_function), try_cast,
                                   bind_source, binder);
}

std::unique_ptr<Expression> BoundCastExpression::AddSessionFreeCastToType(
  std::unique_ptr<Expression> expr, const LogicalType& target_type,
  bool try_cast) {
  CastFunctionSet default_set;
  GetCastFunctionInput get_input;
  get_input.query_location = expr->GetQueryLocation();
  return AddCastToTypeInternal(std::move(expr), target_type, default_set,
                               get_input, try_cast, CastBindSource::DEFAULT,
                               nullptr);
}

static std::unique_ptr<Expression> AddContextCastToType(
  ClientContext& context, std::unique_ptr<Expression> expr,
  const LogicalType& target_type, bool try_cast, optional_ptr<Binder> binder) {
  GetCastFunctionInput get_input(context);
  get_input.binder = binder;
  get_input.query_location = expr->GetQueryLocation();
  return AddCastToTypeInternal(std::move(expr), target_type,
                               CastFunctionSet::Get(), get_input, try_cast,
                               CastBindSource::CONTEXT, binder);
}

std::unique_ptr<Expression> BoundCastExpression::AddCastToType(
  ClientContext& context, std::unique_ptr<Expression> expr,
  const LogicalType& target_type, bool try_cast) {
  return AddContextCastToType(context, std::move(expr), target_type, try_cast,
                              nullptr);
}

std::unique_ptr<Expression> BoundCastExpression::AddCastToType(
  Binder& binder, std::unique_ptr<Expression> expr,
  const LogicalType& target_type, bool try_cast) {
  std::string name;
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
      irs::pg::IsRegLike(target_type)) {
    const auto& value = downCast<BoundConstantExpression>(*expr).GetValue();
    if (!value.IsNull() &&
        value.type().InternalType() == PhysicalType::VARCHAR) {
      name = StringValue::Get(value);
    }
  }
  auto cast = AddContextCastToType(binder.context, std::move(expr), target_type,
                                   try_cast, &binder);
  return name.empty() ? std::move(cast)
                      : binder.BindName(name, std::move(cast));
}

std::unique_ptr<Expression> BoundCastExpression::AddArrayCastToList(
  ClientContext& context, std::unique_ptr<Expression> expr) {
  if (expr->GetReturnType().id() != LogicalTypeId::ARRAY) {
    return expr;
  }
  auto& child_type = ArrayType::GetChildType(expr->GetReturnType());
  return BoundCastExpression::AddCastToType(context, std::move(expr),
                                            LogicalType::LIST(child_type));
}

namespace {

bool HoldsEveryInteger(const LogicalType& source_type,
                       const LogicalType& target_type) {
  const auto source_size = GetTypeIdSize(source_type.InternalType());
  const auto target_size = GetTypeIdSize(target_type.InternalType());
  if (source_type.IsSigned() == target_type.IsSigned()) {
    return source_size <= target_size;
  }
  return target_type.IsSigned() && source_size < target_size;
}

bool HoldsEveryDecimal(const LogicalType& source_type,
                       const LogicalType& target_type) {
  if (target_type.IsUnsigned()) {
    return false;
  }
  uint8_t source_width, source_scale, target_width, target_scale;
  source_type.GetDecimalProperties(source_width, source_scale);
  target_type.GetDecimalProperties(target_width, target_scale);
  const bool is_huge = source_type.id() == LogicalTypeId::HUGEINT ||
                       source_type.id() == LogicalTypeId::UHUGEINT;
  const auto source_digits = source_width - source_scale + int(is_huge);
  const auto target_digits =
    target_width - target_scale - int(target_type.IsIntegral());
  return source_digits <= target_digits;
}

CastFidelity ExactNumericCastFidelity(const LogicalType& source_type,
                                      const LogicalType& target_type) {
  if (target_type.IsFloating()) {
    const auto mantissa = target_type.id() == LogicalTypeId::DOUBLE
                            ? std::numeric_limits<double>::digits
                            : std::numeric_limits<float>::digits;
    const bool is_exact =
      source_type.IsIntegral() &&
      GetTypeIdSize(source_type.InternalType()) * 8 <= idx_t(mantissa);
    return is_exact ? CastFidelity::Value : CastFidelity::Order;
  }
  if (target_type.id() == LogicalTypeId::BIGNUM) {
    return source_type.IsIntegral() ? CastFidelity::Value
                                    : CastFidelity::Nothing;
  }
  if (target_type.id() == LogicalTypeId::UUID) {
    return source_type.id() == LogicalTypeId::UHUGEINT ? CastFidelity::Value
                                                       : CastFidelity::Nothing;
  }
  if (!target_type.IsNumeric()) {
    return CastFidelity::Nothing;
  }
  if (source_type.IsIntegral() && target_type.IsIntegral()) {
    return HoldsEveryInteger(source_type, target_type)
             ? CastFidelity::Value
             : CastFidelity::ValueOrError;
  }
  uint8_t width, source_scale, target_scale;
  source_type.GetDecimalProperties(width, source_scale);
  target_type.GetDecimalProperties(width, target_scale);
  if (target_scale < source_scale) {
    return CastFidelity::Order;
  }
  return HoldsEveryDecimal(source_type, target_type)
           ? CastFidelity::Value
           : CastFidelity::ValueOrError;
}

struct TimestampPrecision {
  uint8_t digits;
  bool has_zone;
};

std::optional<TimestampPrecision> GetTimestampPrecision(LogicalTypeId type) {
  switch (type) {
    case LogicalTypeId::TIMESTAMP_SEC:
      return TimestampPrecision{.digits = 0, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_MS:
      return TimestampPrecision{.digits = 3, .has_zone = false};
    case LogicalTypeId::TIMESTAMP:
      return TimestampPrecision{.digits = 6, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_NS:
      return TimestampPrecision{.digits = 9, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_TZ:
      return TimestampPrecision{.digits = 6, .has_zone = true};
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TimestampPrecision{.digits = 9, .has_zone = true};
    default:
      return std::nullopt;
  }
}

CastFidelity TimestampCastFidelity(LogicalTypeId source, LogicalTypeId target) {
  const auto from = *GetTimestampPrecision(source);
  if (target == LogicalTypeId::VARCHAR) {
    return CastFidelity::Distinctness;
  }
  if (target == LogicalTypeId::DATE) {
    return from.has_zone ? CastFidelity::Nothing : CastFidelity::Order;
  }
  const auto to = GetTimestampPrecision(target);
  if (!to || to->has_zone != from.has_zone) {
    return CastFidelity::Nothing;
  }
  return to->digits >= from.digits ? CastFidelity::Value : CastFidelity::Order;
}

CastFidelity ElementCastFidelity(const LogicalType& source_type,
                                 const LogicalType& target_type) {
  const auto kept =
    BoundCastExpression::GetCastFidelity(source_type, target_type);
  return kept == CastFidelity::Order ? CastFidelity::Nothing : kept;
}

CastFidelity NestedCastFidelity(const LogicalType& source_type,
                                const LogicalType& target_type) {
  if (source_type.id() != target_type.id()) {
    return CastFidelity::Nothing;
  }
  switch (source_type.id()) {
    case LogicalTypeId::LIST:
      return ElementCastFidelity(ListType::GetChildType(source_type),
                                 ListType::GetChildType(target_type));
    case LogicalTypeId::ARRAY:
      if (ArrayType::IsAnySize(source_type) ||
          ArrayType::IsAnySize(target_type) ||
          ArrayType::GetSize(source_type) != ArrayType::GetSize(target_type)) {
        return CastFidelity::Nothing;
      }
      return ElementCastFidelity(ArrayType::GetChildType(source_type),
                                 ArrayType::GetChildType(target_type));
    case LogicalTypeId::MAP:
      return std::min(ElementCastFidelity(MapType::KeyType(source_type),
                                          MapType::KeyType(target_type)),
                      ElementCastFidelity(MapType::ValueType(source_type),
                                          MapType::ValueType(target_type)));
    default: {
      auto& source_children = StructType::GetChildTypes(source_type);
      auto& target_children = StructType::GetChildTypes(target_type);
      if (source_type.Oid() != target_type.Oid() ||
          source_children.size() != target_children.size()) {
        return CastFidelity::Nothing;
      }
      auto kept = CastFidelity::Value;
      for (idx_t i = 0; i < source_children.size(); i++) {
        if (source_children[i].first != target_children[i].first) {
          return CastFidelity::Nothing;
        }
        kept = std::min(kept, ElementCastFidelity(source_children[i].second,
                                                  target_children[i].second));
      }
      return kept;
    }
  }
}

}  // namespace

CastFidelity BoundCastExpression::GetCastFidelity(
  const LogicalType& source_type, const LogicalType& target_type) {
  D_ASSERT(source_type.IsValid() && target_type.IsValid());
  if (source_type.IsDomain() || target_type.IsDomain()) {
    return CastFidelity::Nothing;
  }
  if (source_type == target_type) {
    return CastFidelity::Value;
  }
  if (source_type.HasBase() || target_type.HasBase()) {
    return GetCastFidelity(source_type.Base(), target_type.Base());
  }
  if ((source_type.IsNamed() || target_type.IsNamed()) &&
      CastFunctionSet::Get().HasRegisteredConversion(source_type,
                                                     target_type)) {
    return CastFidelity::Nothing;
  }
  const auto target = target_type.id();
  switch (source_type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DECIMAL:
      return ExactNumericCastFidelity(source_type, target_type);
    case LogicalTypeId::FLOAT:
      if (target == LogicalTypeId::DOUBLE) {
        return CastFidelity::Value;
      }
      [[fallthrough]];
    case LogicalTypeId::DOUBLE:
      return target_type.IsNumeric() ? CastFidelity::Order
                                     : CastFidelity::Nothing;
    case LogicalTypeId::BIGNUM:
      return target_type.IsIntegral() ? CastFidelity::Value
                                      : CastFidelity::Nothing;
    case LogicalTypeId::DATE: {
      const auto to = GetTimestampPrecision(target);
      if (to && !to->has_zone) {
        return CastFidelity::Value;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    }
    case LogicalTypeId::TIME:
      if (target == LogicalTypeId::TIME_NS ||
          target == LogicalTypeId::INTERVAL) {
        return CastFidelity::Value;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    case LogicalTypeId::TIME_NS:
      if (target == LogicalTypeId::TIME) {
        return CastFidelity::Order;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TimestampCastFidelity(source_type.id(), target);
    case LogicalTypeId::UUID:
      return target == LogicalTypeId::UHUGEINT || target == LogicalTypeId::BLOB
               ? CastFidelity::Value
               : CastFidelity::Nothing;
    case LogicalTypeId::BLOB:
      return target == LogicalTypeId::UUID ? CastFidelity::Value
                                           : CastFidelity::Nothing;
    case LogicalTypeId::GEOMETRY:
      return target == LogicalTypeId::GEOMETRY ? CastFidelity::Value
                                               : CastFidelity::Nothing;
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::MAP:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return NestedCastFidelity(source_type, target_type);
    case LogicalTypeId::ENUM:
      return target == LogicalTypeId::ENUM ? CastFidelity::UnorderedValue
                                           : CastFidelity::Nothing;
    case LogicalTypeId::INVALID:
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::UNKNOWN:
    case LogicalTypeId::ANY:
    case LogicalTypeId::UNBOUND:
    case LogicalTypeId::TEMPLATE:
    case LogicalTypeId::TYPE:
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::CHAR:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BIT:
    case LogicalTypeId::STRING_LITERAL:
    case LogicalTypeId::INTEGER_LITERAL:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::UNION:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::POINTER:
    case LogicalTypeId::VALIDITY:
    case LogicalTypeId::TABLE:
    case LogicalTypeId::LAMBDA:
      return CastFidelity::Nothing;
  }
  return CastFidelity::Nothing;
}

bool BoundCastExpression::CastIsInvertible(const LogicalType& source_type,
                                           const LogicalType& target_type) {
  const auto kept = GetCastFidelity(source_type, target_type);
  return kept == CastFidelity::Distinctness ||
         kept == CastFidelity::UnorderedValue || kept == CastFidelity::Value;
}

bool BoundCastExpression::CastKeepsOrder(const LogicalType& source_type,
                                         const LogicalType& target_type) {
  const auto kept = GetCastFidelity(source_type.Base(), target_type.Base());
  return kept == CastFidelity::Order || kept == CastFidelity::ValueOrError ||
         kept == CastFidelity::Value;
}

bool BoundCastExpression::CanCompareSource(
  const BoundFunctionExpression& cast_expr, ExpressionType comparison) {
  const auto source_type = SourceType(cast_expr);
  auto& target_type = TargetType(cast_expr);
  const auto kept = GetCastFidelity(source_type, target_type);
  const bool by_order =
    !IsEqualityComparison(comparison) &&
    !IsEqualityComparison(NegateComparisonExpression(comparison));
  return (kept == CastFidelity::Value ||
          (kept == CastFidelity::UnorderedValue && !by_order)) &&
         (!IsTryCast(cast_expr) ||
          !CastCanThrow(source_type, target_type, false));
}

std::optional<Value> BoundCastExpression::TryInvertConstant(
  const LogicalType& source_type, const Value& constant) {
  auto source_constant = constant.DefaultTryCastAs(source_type, nullptr, true);
  if (!source_constant) {
    return std::nullopt;
  }
  const auto roundtrip =
    source_constant->DefaultTryCastAs(constant.type(), nullptr, true);
  if (!roundtrip || !Value::NotDistinctFrom(*roundtrip, constant)) {
    return std::nullopt;
  }
  return source_constant;
}

//! Whether a cast of a nested type can throw a runtime error
//! Nested casts are executed on the child types, so they throw if any of the
//! child casts throws, or if the structure of the source does not fit into the
//! structure of the target
static bool NestedCastCanThrow(const LogicalType& source_type,
                               const LogicalType& target_type) {
  // Casts to and from UNION validate the union tags, which can throw
  if (source_type.id() == LogicalTypeId::UNION ||
      target_type.id() == LogicalTypeId::UNION) {
    return true;
  }
  switch (source_type.id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
      if (target_type.id() == LogicalTypeId::ARRAY) {
        // Casting into a fixed-size ARRAY throws whenever the source length
        // differs
        if (source_type.id() != LogicalTypeId::ARRAY ||
            ArrayType::IsAnySize(source_type) ||
            ArrayType::IsAnySize(target_type) ||
            ArrayType::GetSize(source_type) !=
              ArrayType::GetSize(target_type)) {
          return true;
        }
      } else if (target_type.id() != LogicalTypeId::LIST) {
        return true;
      }
      return BoundCastExpression::CastCanThrow(
        ListOrArrayChildType(source_type), ListOrArrayChildType(target_type),
        false);
    case LogicalTypeId::STRUCT: {
      if (target_type.id() != LogicalTypeId::STRUCT) {
        return true;
      }
      auto& source_children = StructType::GetChildTypes(source_type);
      auto& target_children = StructType::GetChildTypes(target_type);
      if (source_children.size() != target_children.size() &&
          (source_children.empty() || target_children.empty() ||
           StructType::IsUnnamed(source_type) ||
           StructType::IsUnnamed(target_type))) {
        return true;
      }
      const auto matches = MatchFields(target_type, source_type);
      bool matched = false;
      for (size_t i = 0; i < matches.size(); ++i) {
        if (!matches[i].IsValid()) {
          continue;
        }
        matched = true;
        if (BoundCastExpression::CastCanThrow(
              source_children[i].second,
              target_children[matches[i].GetIndex()].second, false)) {
          return true;
        }
      }
      return !matched;
    }
    case LogicalTypeId::MAP:
      if (target_type.id() != LogicalTypeId::MAP) {
        return true;
      }
      // Map keys must stay unique and cannot be NULL, so a key cast that can
      // make two keys equal or fail throws even when the value cast would
      // default to NULL
      return !BoundCastExpression::CastIsInvertible(
               MapType::KeyType(source_type), MapType::KeyType(target_type)) ||
             BoundCastExpression::CastCanThrow(MapType::KeyType(source_type),
                                               MapType::KeyType(target_type),
                                               false) ||
             BoundCastExpression::CastCanThrow(MapType::ValueType(source_type),
                                               MapType::ValueType(target_type),
                                               false);
    default:
      return true;
  }
}

bool BoundCastExpression::CastCanThrow(const LogicalType& source_type,
                                       const LogicalType& target_type,
                                       bool try_cast) {
  if (source_type == target_type) {
    return false;
  }
  if (target_type.IsDomain()) {
    return true;
  }
  if (source_type.HasBase() || target_type.HasBase()) {
    return CastCanThrow(source_type.Base(), target_type.Base(), try_cast);
  }
  // Converting VARIANT can hit its traversal depth limit, regardless of the
  // target type or TRY_CAST.
  if (source_type.id() == LogicalTypeId::VARIANT) {
    return true;
  }
  // Casts involving custom types are implemented by extensions, so we cannot
  // reason about them - they can throw even for a try_cast, e.g. casting JSON
  // into a MAP throws when a key fails to cast, since map keys cannot be NULL
  if (source_type.IsNamed() || target_type.IsNamed()) {
    return true;
  }
  if (try_cast) {
    // try_cast turns conversion errors into NULL values instead of throwing
    return false;
  }
  // Every value has a string representation, so casting to VARCHAR never
  // throws. VARCHAR is not the maximum of the coercion lattice (you do not
  // implicitly widen to it), so the max-type check below would miss this.
  if (target_type.id() == LogicalTypeId::VARCHAR) {
    return false;
  }
  // Casting from a string requires parsing it, which throws whenever the string
  // is not a valid representation of the target type. Types that sit above
  // VARCHAR in the coercion lattice (e.g. UUID, BLOB, BIT, nested types) would
  // otherwise be considered safe by the max-type check below. ENUM values are
  // cast through their string value, so casting from an ENUM parses a string as
  // well
  if (source_type.id() == LogicalTypeId::VARCHAR ||
      source_type.id() == LogicalTypeId::ENUM) {
    return true;
  }
  // BIGNUM has arbitrary precision, so its values do not necessarily fit in any
  // other type, e.g. BIGNUM -> DOUBLE overflows for large values, even though
  // BIGNUM implicitly casts to DOUBLE
  if (source_type.id() == LogicalTypeId::BIGNUM) {
    return true;
  }
  if (target_type.id() == LogicalTypeId::BIGNUM && source_type.IsFloating()) {
    return true;
  }
  // Casts of nested types are executed on the child types - recurse into them
  if (source_type.IsNested() || target_type.IsNested()) {
    return NestedCastCanThrow(source_type, target_type);
  }
  // Casting to DECIMAL overflows whenever the value does not fit in the width
  // and scale, e.g. 100 -> DECIMAL(38,37)
  if (target_type.id() == LogicalTypeId::DECIMAL) {
    return true;
  }
  // Casting to a TIMESTAMP overflows for values outside of the timestamp range,
  // even when widening the type, e.g. a DATE far in the future does not fit in
  // a TIMESTAMP
  if (LogicalType::TypeIsTimestamp(target_type) ||
      target_type.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
    return true;
  }
  if (target_type.id() == LogicalTypeId::TIME_TZ) {
    return true;
  }
  // A cast only succeeds for every input if the target type can represent every
  // value of the source type, i.e. if the target is the maximum of the two
  // types. Narrowing casts can overflow, and casts between types that have no
  // ordering in the lattice can fail to convert - or not be implemented at all,
  // e.g. INTEGER -> DATE
  LogicalType max_type;
  if (!LogicalType::DefaultTryGetMaxLogicalType(source_type, target_type,
                                                max_type)) {
    return true;
  }
  return max_type != target_type;
}

}  // namespace duckdb
