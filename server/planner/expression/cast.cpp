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

#include "server/planner/expression/cast.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/geo.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/default.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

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
    auto& function = downCast<BoundFunctionExpression>(*cast);
    function.SetScope(binder->GetRunScope());
    binder->GetStatementProperties().parallel_unsafe |=
      function.Function().IsParallelUnsafe();
  }
  return cast;
}

static std::unique_ptr<Expression> TypeParametersInside(
  ClientContext& context, std::unique_ptr<Expression> expr,
  const LogicalType& type) {
  const bool is_row = StructType::IsStruct(type);
  if ((!is_row && type.id() != LogicalTypeId::LIST) ||
      expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return expr;
  }
  const std::string_view constructor_name = is_row ? "row" : "list_value";
  auto& constructor = downCast<BoundFunctionExpression>(*expr);
  auto& parts = constructor.GetChildrenMutable();
  if (constructor.Function().GetName() != constructor_name ||
      (is_row && StructType::GetChildTypes(type).size() != parts.size()) ||
      absl::c_none_of(parts,
                      [](const auto& part) {
                        return BoundParameterExpression::IsUntyped(*part);
                      }) ||
      !type.IsComplete()) {
    return expr;
  }
  for (idx_t i = 0; i < parts.size(); ++i) {
    BoundParameterExpression::TakeType(
      *parts[i], is_row ? StructType::GetChildType(type, i)
                        : ListType::GetChildType(type));
  }
  auto typed =
    BindBuiltinScalarFunction(context, constructor_name, std::move(parts));
  typed->SetQueryLocation(expr->GetQueryLocation());
  return typed;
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
  if (get_input.context) {
    expr =
      TypeParametersInside(*get_input.context, std::move(expr), target_type);
  }

  auto cast_function = cast_functions.GetCastFunction(expr->GetReturnType(),
                                                      target_type, get_input);
  return AddCastExpressionInternal(std::move(expr), target_type,
                                   std::move(cast_function), try_cast,
                                   bind_source, binder);
}

namespace {

void AddSrids(ClientContext& context, const Value& shapes,
              const LogicalType& type, SridOfShapes& srid) {
  if (shapes.IsNull()) {
    return;
  }
  const auto source = shapes.type().id();
  if (type.IsNested() && source == LogicalTypeId::VARCHAR) {
    const auto texts =
      shapes.TryCastAs(context, WithInnermostType(type, LogicalType::VARCHAR));
    if (texts) {
      AddSrids(context, *texts, type, srid);
    }
    return;
  }
  if (source == LogicalTypeId::LIST || source == LogicalTypeId::ARRAY) {
    const auto& child_type =
      type.IsNested() ? ListOrArrayChildType(type) : type;
    for (const auto& child : source == LogicalTypeId::LIST
                               ? ListValue::GetChildren(shapes)
                               : ArrayValue::GetChildren(shapes)) {
      AddSrids(context, child, child_type, srid);
    }
    return;
  }
  srid.Add(Geometry::SridOf(StringValue::Get(shapes)).value_or(0));
}

}  // namespace

LogicalType BoundCastExpression::WithSourceSrid(ClientContext& context,
                                                const Expression& child,
                                                const LogicalType& type) {
  const auto& shape = InnermostType(type);
  if (!GeoType::IsGeo(shape) || GeoType::FixesSrid(shape)) {
    return type;
  }
  const auto& source = InnermostType(child.GetReturnType());
  if (GeoType::IsGeo(source)) {
    const auto* crs = GeoType::GetCRS(source);
    return crs ? WithInnermostType(type, GeoType::WithCRS(shape, *crs)) : type;
  }
  if (source.InternalType() != PhysicalType::VARCHAR) {
    return type;
  }
  if (child.HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (!child.IsFoldable()) {
    return type;
  }
  Value constant;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, child, constant) ||
      constant.IsNull()) {
    return type;
  }
  SridOfShapes srid;
  AddSrids(context, constant, type, srid);
  return WithInnermostType(type, GeoType::WithSrid(shape, srid.Get()));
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
  get_input.scope = binder ? &binder->Scope() : nullptr;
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
  const auto* value = BoundConstantExpression::TryGetNotNull(*expr);
  if (value && irs::pg::IsRegLike(target_type) &&
      value->type().InternalType() == PhysicalType::VARCHAR) {
    name = StringValue::Get(*value);
  }
  auto cast = AddContextCastToType(binder.context, std::move(expr), target_type,
                                   try_cast, &binder);
  return name.empty() ? std::move(cast)
                      : binder.BindName(name, std::move(cast));
}

std::unique_ptr<Expression> BoundCastExpression::AddCastToType(
  ClientContext& context, optional_ptr<Binder> binder,
  std::unique_ptr<Expression> expr, const LogicalType& target_type) {
  return binder ? AddCastToType(*binder, std::move(expr), target_type)
                : AddCastToType(context, std::move(expr), target_type);
}

bool BoundCastExpression::IsParallelUnsafe(ClientContext& context,
                                           optional_ptr<Binder> binder,
                                           const LogicalType& target_type) {
  if (!target_type.ContainsDomain()) {
    return false;
  }
  GetCastFunctionInput input{context};
  input.scope = binder ? &binder->Scope() : nullptr;
  return CastFunctionSet::Get()
    .GetCastFunction(LogicalType::VARCHAR, target_type, input)
    .IsParallelUnsafe();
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

bool BoundCastExpression::CastIsInvertible(const LogicalType& source_type,
                                           const LogicalType& target_type) {
  const auto kept = GetCastFidelity(source_type, target_type);
  return kept == CastFidelity::Distinctness ||
         kept == CastFidelity::UnorderedValue || kept == CastFidelity::Value;
}

static bool TryCastCanFail(const BoundFunctionExpression& cast_expr,
                           const LogicalType& source_type) {
  return BoundCastExpression::IsTryCast(cast_expr) &&
         BoundCastExpression::CastCanThrow(source_type,
                                           cast_expr.GetReturnType(), false);
}

bool BoundCastExpression::KeepsValuesDistinct(
  const BoundFunctionExpression& cast_expr, const Expression& child) {
  return CastIsInvertible(child.GetReturnType(), cast_expr.GetReturnType()) &&
         !TryCastCanFail(cast_expr, child.GetReturnType());
}

bool BoundCastExpression::WidensFloat(const BoundFunctionExpression& cast_expr,
                                      const Expression& child) {
  return cast_expr.GetReturnType().id() == LogicalTypeId::DOUBLE &&
         child.GetReturnType().id() == LogicalTypeId::FLOAT;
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
         !TryCastCanFail(cast_expr, source_type);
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
  if (source_type.id() == LogicalTypeId::GEOMETRY &&
      target_type.id() == LogicalTypeId::GEOGRAPHY) {
    return true;
  }
  if (GeoType::IsGeo(target_type) && GeoType::GetShape(target_type) &&
      (!GeoType::IsGeo(source_type) ||
       GeoType::GetShape(source_type) != GeoType::GetShape(target_type))) {
    return true;
  }
  if (GeoType::IsGeo(source_type) && GeoType::IsGeo(target_type)) {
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
  if (target_type.IsTimestamp() || target_type.id() == LogicalTypeId::TIME_TZ) {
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
