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

#include <absl/strings/escaping.h>

#include <cmath>

#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/type.hpp"

namespace duckdb {

std::unique_ptr<ConstantExpression> ConstantExpression::FromLiteral(
  Literal literal) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return std::move(literal); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Null() {
  return std::make_unique<ConstantExpression>(std::in_place,
                                              [] { return Literal::Null(); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Boolean(bool value) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::Boolean(value); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Integer(int64_t value) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::Integer(value); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Number(
  std::string_view text) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::Number(text); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::String(
  std::string text) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::String(std::move(text)); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Hex(std::string text) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::Hex(std::move(text)); });
}

std::unique_ptr<ConstantExpression> ConstantExpression::Bit(std::string text) {
  return std::make_unique<ConstantExpression>(
    std::in_place, [&] { return Literal::Bit(std::move(text)); });
}

//! Whether binding the literal yields exactly this value (same type, same
//! contents)
static bool RoundTrips(const Literal& literal, const Value& value) {
  auto bound = literal.ToValue();
  return bound.type() == value.type() && bound.HasSameData(value);
}

static std::unique_ptr<ParsedExpression> CastTo(
  const LogicalType& type, std::unique_ptr<ParsedExpression> child) {
  return std::make_unique<CastExpression>(type, std::move(child));
}

static std::unique_ptr<ParsedExpression> LiteralOrCast(Literal literal,
                                                       const Value& value) {
  if (RoundTrips(literal, value)) {
    return ConstantExpression::FromLiteral(std::move(literal));
  }
  return CastTo(value.type(),
                ConstantExpression::FromLiteral(std::move(literal)));
}

static std::unique_ptr<ParsedExpression> StringCast(const Value& value) {
  return CastTo(value.type(), ConstantExpression::String(value.ToString()));
}

static std::unique_ptr<ParsedExpression> ListValueExpression(
  std::vector<std::unique_ptr<ParsedExpression>> children) {
  return FunctionExpression::Builtin("list_value", std::move(children));
}

static std::vector<std::unique_ptr<ParsedExpression>> ChildExpressions(
  const std::vector<Value>& values) {
  std::vector<std::unique_ptr<ParsedExpression>> result;
  result.reserve(values.size());
  for (auto& child : values) {
    result.push_back(ConstantExpression::FromValue(child));
  }
  return result;
}

static std::unique_ptr<ParsedExpression> NamedArgument(
  const Identifier& name, const Value& value, const char* function_name) {
  // the parser sets both the argument name and the alias, and the binders read
  // the alias
  auto child = ConstantExpression::FromValue(value);
  child->SetAlias(name);
  std::vector<FunctionArgument> arguments;
  arguments.emplace_back(name, std::move(child));
  return FunctionExpression::Builtin(Identifier(function_name),
                                     std::move(arguments));
}

static std::unique_ptr<ParsedExpression> StructExpression(const Value& value) {
  auto& type = value.type();
  auto& children = StructValue::GetChildren(value);
  if (StructType::IsUnnamed(type)) {
    return FunctionExpression::Builtin("row", ChildExpressions(children));
  }
  std::vector<FunctionArgument> arguments;
  for (idx_t i = 0; i < children.size(); i++) {
    auto& name = StructType::GetChildName(type, i);
    auto child = ConstantExpression::FromValue(children[i]);
    child->SetAlias(name);
    arguments.emplace_back(name, std::move(child));
  }
  return FunctionExpression::Builtin("struct_pack", std::move(arguments));
}

static std::unique_ptr<ParsedExpression> MapExpression(const Value& value) {
  std::vector<std::unique_ptr<ParsedExpression>> keys;
  std::vector<std::unique_ptr<ParsedExpression>> values;
  for (auto& entry : MapValue::GetChildren(value)) {
    auto& pair = StructValue::GetChildren(entry);
    keys.push_back(ConstantExpression::FromValue(pair[0]));
    values.push_back(ConstantExpression::FromValue(pair[1]));
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(ListValueExpression(std::move(keys)));
  arguments.push_back(ListValueExpression(std::move(values)));
  // the map constructor cannot reproduce empty or NULL-only key/value types
  return CastTo(value.type(),
                FunctionExpression::Builtin("map", std::move(arguments)));
}

static std::unique_ptr<ParsedExpression> ValueFunction(
  const std::string& name,
  std::vector<std::unique_ptr<ParsedExpression>> arguments) {
  return FunctionExpression::Builtin(Identifier(name), std::move(arguments));
}

static std::unique_ptr<ParsedExpression> IntervalExpression(
  const interval_t& value) {
  std::vector<std::unique_ptr<ParsedExpression>> parts;
  for (auto& part : std::vector<std::pair<std::string, Value>>{
         {"to_months", Value::INTEGER(value.months)},
         {"to_days", Value::INTEGER(value.days)},
         {"to_microseconds", Value::BIGINT(value.micros)}}) {
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    arguments.push_back(ConstantExpression::FromValue(part.second));
    parts.push_back(ValueFunction(part.first, std::move(arguments)));
  }
  std::vector<std::unique_ptr<ParsedExpression>> sum;
  sum.push_back(std::move(parts[0]));
  sum.push_back(std::move(parts[1]));
  auto months_and_days = ValueFunction("add", std::move(sum));
  std::vector<std::unique_ptr<ParsedExpression>> result;
  result.push_back(std::move(months_and_days));
  result.push_back(std::move(parts[2]));
  return ValueFunction("add", std::move(result));
}

static std::unique_ptr<ParsedExpression> GeoExpression(const Value& value) {
  auto& type = value.type();
  if (GeoType::GetShape(type)) {
    const auto plain = GeoType::WithShape(type, std::nullopt);
    return CastTo(
      type, GeoExpression(value.IsNull()
                            ? Value{plain}
                            : Value::GEO(StringValue::Get(value), plain)));
  }
  std::unique_ptr<ParsedExpression> result;
  if (value.IsNull()) {
    auto geometry =
      GeoType::NamesCRS(type) ? Value("GEOMETRYCOLLECTION EMPTY") : Value();
    result =
      CastTo(LogicalType{type.id()}, ConstantExpression::FromValue(geometry));
  } else {
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    arguments.push_back(
      ConstantExpression::FromValue(Value::BLOB_RAW(StringValue::Get(value))));
    result =
      ValueFunction(type.id() == LogicalTypeId::GEOGRAPHY ? "st_geogfromwkb"
                                                          : "st_geomfromwkb",
                    std::move(arguments));
  }
  if (!GeoType::NamesCRS(type)) {
    return result;
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(result));
  arguments.push_back(
    ConstantExpression::String(GeoType::GetCRS(type)->GetDefinition()));
  result = ValueFunction("st_setcrs", std::move(arguments));
  if (value.IsNull()) {
    auto typed_null = std::make_unique<CaseExpression>();
    typed_null->CaseChecksMutable().push_back(
      {ConstantExpression::Boolean(false), std::move(result)});
    typed_null->ElseMutable() = ConstantExpression::Null();
    result = std::move(typed_null);
  }
  return result;
}

static bool HasUnsupportedVariantKeys(const VariantNode& node) {
  // Struct literals require nonempty, unique keys; inspect before the lossy
  // STRUCT conversion.
  if (node.GetTypeId() == VariantLogicalType::OBJECT) {
    identifier_set_t names;
    for (const auto child : node.GetObjectChildren()) {
      if (child.key.GetSize() == 0 ||
          !names.insert(Identifier(child.key.AsView())).second ||
          HasUnsupportedVariantKeys(child.value)) {
        return true;
      }
    }
  } else if (node.GetTypeId() == VariantLogicalType::ARRAY) {
    for (auto child : node.GetArrayChildren()) {
      if (HasUnsupportedVariantKeys(child)) {
        return true;
      }
    }
  }
  return false;
}

bool ConstantExpression::RequiresTypeWitness(const LogicalType& type) {
  return TypeVisitor::Contains(type, [&](const LogicalType& child) {
    return child.IsAggregateState() || child.id() == LogicalTypeId::TYPE ||
           (GeoType::IsGeo(child) &&
            (GeoType::NamesCRS(child) || GeoType::GetShape(child))) ||
           (type.id() != LogicalTypeId::VARCHAR &&
            child.id() == LogicalTypeId::VARCHAR &&
            !StringType::GetCollation(child).empty());
  });
}

static std::unique_ptr<ParsedExpression> NestedValueExpression(
  const LogicalType& type, optional_ptr<const Value> value) {
  if (type.IsAggregateState() || GeoType::IsGeo(type) ||
      type.id() == LogicalTypeId::TYPE ||
      (type.id() != LogicalTypeId::TUPLE &&
       TypeExpression::CanRepresent(type) &&
       !ConstantExpression::RequiresTypeWitness(type))) {
    return ConstantExpression::FromValue(value ? value->WithType(type)
                                               : Value(type));
  }
  const bool empty_list = value && !value->IsNull() &&
                          type.id() == LogicalTypeId::LIST &&
                          ListValue::GetChildren(*value).empty();
  if (value && (value->IsNull() || empty_list)) {
    auto result = std::make_unique<CaseExpression>();
    result->CaseChecksMutable().push_back(
      {ConstantExpression::Boolean(false),
       NestedValueExpression(type, nullptr)});
    result->ElseMutable() =
      empty_list ? ListValueExpression({}) : ConstantExpression::Null();
    return std::move(result);
  }
  if (type.id() == LogicalTypeId::MAP) {
    std::vector<Value> keys, values;
    if (value) {
      for (auto& entry : MapValue::GetChildren(*value)) {
        auto& children = StructValue::GetChildren(entry);
        keys.push_back(children[0]);
        values.push_back(children[1]);
      }
    }
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    arguments.push_back(ConstantExpression::FromValue(
      Value::LIST(MapType::KeyType(type), std::move(keys))));
    arguments.push_back(ConstantExpression::FromValue(
      Value::LIST(MapType::ValueType(type), std::move(values))));
    auto result = ValueFunction("map", std::move(arguments));
    return type.IsNamed() ? CastTo(type, std::move(result)) : std::move(result);
  }
  std::vector<FunctionArgument> arguments;
  child_list_t<LogicalType> child_types;
  optional_ptr<const std::vector<Value>> children;
  std::string function;
  switch (type.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::STRUCT:
      function = type.id() == LogicalTypeId::TUPLE ? "row" : "struct_pack";
      child_types = StructType::GetChildTypes(type);
      if (value) {
        children = StructValue::GetChildren(*value);
      }
      break;
    case LogicalTypeId::LIST:
      function = "list_value";
      if (value) {
        children = ListValue::GetChildren(*value);
      }
      child_types.resize(children ? children->size() : 1,
                         {Identifier(), ListType::GetChildType(type)});
      break;
    case LogicalTypeId::ARRAY:
      function = "array_value";
      if (value) {
        children = ArrayValue::GetChildren(*value);
      }
      child_types.resize(ArrayType::GetSize(type),
                         {Identifier(), ArrayType::GetChildType(type)});
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("The nested value type has no SQL constructor"));
  }
  for (idx_t i = 0; i < child_types.size(); i++) {
    auto child = NestedValueExpression(child_types[i].second,
                                       children ? &(*children)[i] : nullptr);
    auto name = function == "struct_pack" ? child_types[i].first : Identifier();
    child->SetAlias(name);
    arguments.emplace_back(name, std::move(child));
  }
  std::unique_ptr<ParsedExpression> result =
    FunctionExpression::Builtin(Identifier(function), std::move(arguments));
  return type.IsNamed() ? CastTo(type, std::move(result)) : std::move(result);
}

std::unique_ptr<ParsedExpression> ConstantExpression::FromValue(
  const Value& value) {
  StackDepth::Check();
  auto& type = value.type();
  if (type.IsAggregateState()) {
    auto storage_type = type.WithoutName().WithExtensionInfo(nullptr);
    Vector source(value, count_t(1));
    Vector storage(storage_type, 1);
    storage.Reinterpret(source);
    auto result =
      ExportAggregateFunction::StateToSQL(type, FromValue(storage.GetValue(0)));
    if (!result) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Aggregate state SQL parameters are not representable"));
    }
    return result;
  }
  if (type.id() == LogicalTypeId::VARCHAR &&
      !StringType::GetCollation(type).empty()) {
    auto result = FromValue(value.WithType(LogicalType::VARCHAR));
    if (type.IsNamed()) {
      result = CastTo(type, std::move(result));
    }
    return std::make_unique<CollateExpression>(
      std::string(StringType::GetCollation(type)), std::move(result));
  }
  if (type.id() == LogicalTypeId::TYPE) {
    if (value.IsNull()) {
      return CastTo(type, Null());
    }
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    arguments.push_back(FromValue(Value(TypeValue::GetType(value))));
    return ValueFunction("get_type", std::move(arguments));
  }
  if (GeoType::IsGeo(type)) {
    auto result = GeoExpression(value);
    return type.IsNamed() ? CastTo(type, std::move(result)) : std::move(result);
  }
  if (TypeVisitor::Contains(type, [](const LogicalType& child) {
        return child.id() == LogicalTypeId::ENUM &&
               EnumType::GetSize(child) == 0;
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("The nested value type has no SQL constructor"));
  }
  if (RequiresTypeWitness(type) || type.id() == LogicalTypeId::TUPLE) {
    return NestedValueExpression(type, value);
  }
  if (!value.IsNull() && type.id() == LogicalTypeId::INTERVAL) {
    auto result = IntervalExpression(IntervalValue::Get(value));
    return type.IsNamed() ? CastTo(type, std::move(result)) : std::move(result);
  }
  if (value.IsNull()) {
    if (type.id() == LogicalTypeId::SQLNULL) {
      return Null();
    }
    return CastTo(type, Null());
  }
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return LiteralOrCast(Literal::Boolean(value.GetValue<bool>()), value);
    case LogicalTypeId::VARCHAR:
      return LiteralOrCast(Literal::String(StringValue::Get(value)), value);
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE: {
      auto dbl = value.GetValue<double>();
      if (dbl == 0 && std::signbit(dbl)) {
        return StringCast(value);
      }
      if (Value::IsNan(dbl)) {
        return StringCast(value);
      }
      if (!std::isfinite(dbl)) {
        // an out-of-range number literal is the SQL spelling of infinity
        return LiteralOrCast(Literal::Number(dbl < 0 ? "-1e1000" : "1e1000"),
                             value);
      }
      return LiteralOrCast(Literal::Number(value.ToString()), value);
    }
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
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::DECIMAL:
      return LiteralOrCast(Literal::Number(value.ToString()), value);
    case LogicalTypeId::BLOB: {
      return LiteralOrCast(
        Literal::Hex(absl::BytesToHexString<true>(StringValue::Get(value))),
        value);
    }
    case LogicalTypeId::BIT:
      return LiteralOrCast(Literal::Bit(value.ToString()), value);
    case LogicalTypeId::STRUCT:
      return StructExpression(value);
    case LogicalTypeId::VARIANT: {
      Vector vector(value, count_t(1));
      VariantIterator iterator(vector);
      if (HasUnsupportedVariantKeys(iterator.Root(0))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "VARIANT object keys cannot be represented by a struct literal"));
      }
      auto payload = VariantValue::GetValue(value);
      return CastTo(type, CastTo(payload.type(), FromValue(payload)));
    }
    case LogicalTypeId::LIST: {
      auto& children = ListValue::GetChildren(value);
      if (children.empty()) {
        return CastTo(type, ListValueExpression({}));
      }
      return ListValueExpression(ChildExpressions(children));
    }
    case LogicalTypeId::ARRAY: {
      auto& children = ArrayValue::GetChildren(value);
      if (children.empty()) {
        return CastTo(type, ListValueExpression({}));
      }
      return CastTo(type, FunctionExpression::Builtin(
                            "array_value", ChildExpressions(children)));
    }
    case LogicalTypeId::MAP:
      return MapExpression(value);
    case LogicalTypeId::POINTER:
      return FromLiteral(Literal::Pointer(value.GetPointer()));
    case LogicalTypeId::UNION: {
      auto tag = UnionValue::GetTag(value);
      auto& name = UnionType::GetMemberName(type, tag);
      return CastTo(
        type, NamedArgument(name, UnionValue::GetValue(value), "union_value"));
    }
    default:
      return StringCast(value);
  }
}

}  // namespace duckdb
