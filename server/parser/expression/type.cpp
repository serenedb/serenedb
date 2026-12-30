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

#include "server/parser/expression/type.hpp"

#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/builtin/types.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {

bool TypeExpression::IsSQLType(LogicalTypeId id) {
  static const auto admitted_ids = [] {
    // TYPE has SQL syntax but is not included in AllTypes.
    irs::containers::FlatHashSet<LogicalTypeId> ids{LogicalTypeId::SQLNULL,
                                                    LogicalTypeId::TYPE};
    for (auto& type : LogicalType::AllTypes()) {
      ids.insert(type.id());
    }
    return ids;
  }();
  return admitted_ids.count(id) != 0;
}

bool TypeExpression::CanRepresent(const LogicalType& type) {
  return type.IsComplete() &&
         !TypeVisitor::Contains(type, [](const LogicalType& child) {
           const bool empty_tuple = child.id() == LogicalTypeId::TUPLE &&
                                    StructType::GetChildCount(child) == 0;
           const bool empty_enum =
             child.id() == LogicalTypeId::ENUM && EnumType::GetSize(child) == 0;
           return !IsSQLType(child.id()) || empty_tuple || empty_enum;
         });
}

TypeExpression::TypeExpression(
  QualifiedName qualified_name_p,
  std::vector<std::unique_ptr<ParsedExpression>> children_p)
  : ParsedExpression(ExpressionType::TYPE, ExpressionClass::TYPE),
    qualified_name(std::move(qualified_name_p)),
    children(std::move(children_p)) {
  SDB_ASSERT(!qualified_name.name.empty());
}

struct StackItem {
  optional_ptr<const TypeExpression> node;
  std::string text;
};

static void PushChild(std::vector<StackItem>& stack,
                      const ParsedExpression& child) {
  if (child.GetExpressionClass() == ExpressionClass::TYPE) {
    stack.push_back(StackItem{&downCast<TypeExpression>(child), ""});
  } else {
    stack.push_back(StackItem{nullptr, child.ToString()});
  }
}

static const ConstantExpression* CollationOf(
  std::span<const std::unique_ptr<ParsedExpression>> children) {
  if (children.empty() ||
      children.back()->GetExpressionClass() != ExpressionClass::CONSTANT ||
      children.back()->GetAlias() != "collation") {
    return nullptr;
  }
  return &downCast<ConstantExpression>(*children.back());
}

std::string TypeExpression::ToString() const {
  std::string output;
  std::vector<StackItem> stack;
  stack.push_back(StackItem{this, ""});

  while (!stack.empty()) {
    auto item = std::move(stack.back());
    stack.pop_back();

    if (!item.node) {
      output += item.text;
    } else {
      auto& node = *item.node;
      auto& type_name = node.qualified_name.name;
      const auto oid = node.reference.oid;
      const bool plain = !node.qualified_name.IsQualified() &&
                         (oid == 0 || sdb::catalog::IsBuiltin(oid));
      const auto* collation = CollationOf(node.children);
      const std::span params{node.children.data(),
                             node.children.size() - (collation ? 1 : 0)};
      if (collation) {
        stack.push_back(StackItem{
          nullptr,
          absl::StrCat(" COLLATE ",
                       SQLIdentifier::ToString(
                         collation->GetLiteral().ToValue().ToString()))});
      }

      // LIST and ARRAY have special syntax
      if (plain && type_name == "list" && params.size() == 1) {
        stack.push_back(StackItem{nullptr, "[]"});
        PushChild(stack, *params[0]);
      } else if (plain && type_name == "array" && params.size() == 2) {
        stack.push_back(StackItem{nullptr, "]"});
        PushChild(stack, *params[1]);
        stack.push_back(StackItem{nullptr, "["});
        PushChild(stack, *params[0]);
      } else if (plain && (type_name == "struct" || type_name == "union")) {
        // STRUCT and UNION share the NAME(alias type, ...) syntax
        std::string head = type_name == "struct" ? "STRUCT" : "UNION";
        if (params.empty()) {
          stack.push_back(StackItem{nullptr, head});
          continue;
        }
        stack.push_back(StackItem{nullptr, ")"});
        for (idx_t i = params.size(); i > 0; i--) {
          auto& curr_param = *params[i - 1];
          PushChild(stack, curr_param);
          stack.push_back(StackItem{
            nullptr,
            absl::StrCat(SQLIdentifier::ToString(curr_param.GetAlias()), " ")});
          if (i > 1) {
            stack.push_back(StackItem{nullptr, ", "});
          }
        }
        stack.push_back(StackItem{nullptr, absl::StrCat(head, "(")});
      } else if (plain && type_name == "map" && params.size() == 2) {
        stack.push_back(StackItem{nullptr, ")"});
        PushChild(stack, *params[1]);
        stack.push_back(StackItem{nullptr, ", "});
        PushChild(stack, *params[0]);
        stack.push_back(StackItem{nullptr, "MAP("});
      } else if (plain && type_name == "interval" && !params.empty()) {
        // We ignore interval types parameters.
        stack.push_back(StackItem{nullptr, "INTERVAL"});
      } else {
        const auto type_id =
          node.qualified_name.IsQualified()
            ? LogicalTypeId::UNBOUND
            : TransformStringToLogicalTypeId(type_name.GetIdentifierName());
        const bool is_word = type_id != LogicalTypeId::UNBOUND &&
                             type_id != LogicalTypeId::SQLNULL;
        const bool is_builtin =
          plain && oid != 0 && type_name != "char" && type_name != "any";
        auto result = is_builtin || (plain && is_word)
                        ? type_name.GetIdentifierName()
                      : is_word ? SQLQuotedIdentifier::ToString(type_name)
                                : node.qualified_name.ToString();
        if (params.empty()) {
          stack.push_back(StackItem{nullptr, std::move(result)});
          continue;
        }
        stack.push_back(StackItem{nullptr, ")"});
        for (idx_t i = params.size(); i > 0; i--) {
          PushChild(stack, *params[i - 1]);
          if (i > 1) {
            stack.push_back(StackItem{nullptr, ", "});
          }
        }
        result += '(';
        stack.push_back(StackItem{nullptr, std::move(result)});
      }
    }
  }
  return output;
}

//===--------------------------------------------------------------------===//
// LogicalType -> TypeExpression
//===--------------------------------------------------------------------===//

namespace {

std::unique_ptr<ParsedExpression> TypeChild(const LogicalType& type,
                                            const Identifier& name) {
  auto child = TypeExpression::FromLogicalType(type);
  if (!name.empty()) {
    child->SetAlias(name);
  }
  return std::move(child);
}

// type parameters are the literal atoms the parser would produce for the type's
// SQL spelling
std::unique_ptr<ParsedExpression> LiteralChild(
  std::unique_ptr<ConstantExpression> child, const char* label = nullptr) {
  if (label) {
    child->SetAlias(Identifier(label));
  }
  return std::move(child);
}

const char* BuiltinTypeName(LogicalTypeId id) {
  switch (id) {
    case LogicalTypeId::BOOLEAN:
      return "boolean";
    case LogicalTypeId::TINYINT:
      return "tinyint";
    case LogicalTypeId::SMALLINT:
      return "smallint";
    case LogicalTypeId::INTEGER:
      return "integer";
    case LogicalTypeId::BIGINT:
      return "bigint";
    case LogicalTypeId::HUGEINT:
      return "hugeint";
    case LogicalTypeId::UTINYINT:
      return "utinyint";
    case LogicalTypeId::USMALLINT:
      return "usmallint";
    case LogicalTypeId::UINTEGER:
      return "uinteger";
    case LogicalTypeId::UBIGINT:
      return "ubigint";
    case LogicalTypeId::UHUGEINT:
      return "uhugeint";
    case LogicalTypeId::FLOAT:
      return "float";
    case LogicalTypeId::DOUBLE:
      return "double";
    case LogicalTypeId::BIGNUM:
      return "bignum";
    case LogicalTypeId::DATE:
      return "date";
    case LogicalTypeId::TIME:
      return "time";
    case LogicalTypeId::TIME_NS:
      return "time_ns";
    case LogicalTypeId::TIME_TZ:
      return "timetz";
    case LogicalTypeId::TIMESTAMP:
      return "timestamp_us";
    case LogicalTypeId::TIMESTAMP_SEC:
      return "timestamp_s";
    case LogicalTypeId::TIMESTAMP_MS:
      return "timestamp_ms";
    case LogicalTypeId::TIMESTAMP_NS:
      return "timestamp_ns";
    case LogicalTypeId::TIMESTAMP_TZ:
      return "timestamptz";
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return "timestamptz_ns";
    case LogicalTypeId::INTERVAL:
      return "interval";
    case LogicalTypeId::VARCHAR:
      return "varchar";
    case LogicalTypeId::BLOB:
      return "blob";
    case LogicalTypeId::BIT:
      return "bit";
    case LogicalTypeId::UUID:
      return "uuid";
    case LogicalTypeId::SQLNULL:
      return "null";
    case LogicalTypeId::TYPE:
      return "type";
    case LogicalTypeId::VARIANT:
      return "variant";
    case LogicalTypeId::GEOMETRY:
      return "geometry";
    case LogicalTypeId::GEOGRAPHY:
      return "geography";
    case LogicalTypeId::DECIMAL:
      return "decimal";
    case LogicalTypeId::ENUM:
      return "enum";
    case LogicalTypeId::LIST:
      return "list";
    case LogicalTypeId::ARRAY:
      return "array";
    case LogicalTypeId::STRUCT:
      return "struct";
    case LogicalTypeId::TUPLE:
      return "tuple";
    case LogicalTypeId::MAP:
      return "map";
    case LogicalTypeId::UNION:
      return "union";
    default:
      return nullptr;
  }
}

}  // namespace

std::unique_ptr<TypeExpression> TypeExpression::FromLogicalType(
  const LogicalType& type) {
  StackDepth::Check();
  if (type.IsUnbound()) {
    auto& expr = UnboundType::GetTypeExpression(type);
    if (expr->GetExpressionClass() != ExpressionClass::TYPE) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unbound type does not wrap a type expression"));
    }
    return downCast<TypeExpression>(expr->Copy());
  }

  std::vector<std::unique_ptr<ParsedExpression>> children;

  if (type.IsNamed()) {
    if (type.HasExtensionInfo()) {
      for (auto& modifier : type.GetExtensionInfo()->modifiers) {
        children.push_back(ConstantExpression::FromValue(modifier.value));
      }
    }
    const auto& builtin =
      sdb::catalog::Builtins::Get().Version().Find(type.Oid());
    auto result = std::make_unique<TypeExpression>(
      builtin ? builtin->header.name : type.Name(), std::move(children));
    result->reference.oid = type.Oid();
    result->bound_type = type;
    return result;
  }

  auto name = BuiltinTypeName(type.id());
  if (!name) {
    // only the internal placeholder ids (ANY, UNKNOWN, INVALID, ...) have no
    // name, and none of them is a type a user can name in the first place
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Type '", type.ToString(),
                            "' cannot be expressed as a type expression"));
  }

  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      children.push_back(
        LiteralChild(ConstantExpression::Integer(DecimalType::GetWidth(type))));
      children.push_back(
        LiteralChild(ConstantExpression::Integer(DecimalType::GetScale(type))));
      break;
    case LogicalTypeId::VARCHAR: {
      auto collation = StringType::GetCollation(type);
      if (!collation.empty()) {
        children.push_back(LiteralChild(
          ConstantExpression::String(std::string(collation)), "collation"));
      }
      break;
    }
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      if (const auto shape = GeoType::GetShape(type)) {
        children.push_back(
          LiteralChild(ConstantExpression::String(GeoType::ShapeName(*shape))));
        if (const auto srid = GeoType::GetSrid(type)) {
          children.push_back(LiteralChild(
            ConstantExpression::Integer(static_cast<int32_t>(srid))));
        }
      } else if (GeoType::NamesCRS(type)) {
        children.push_back(LiteralChild(
          ConstantExpression::String(GeoType::GetCRS(type)->GetDefinition())));
      }
      break;
    case LogicalTypeId::ENUM:
      for (idx_t i = 0; i < EnumType::GetSize(type); i++) {
        children.push_back(LiteralChild(ConstantExpression::String(
          EnumType::GetString(type, i).GetString())));
      }
      break;
    case LogicalTypeId::LIST:
      children.push_back(TypeChild(ListType::GetChildType(type), Identifier()));
      break;
    case LogicalTypeId::ARRAY:
      children.push_back(
        TypeChild(ArrayType::GetChildType(type), Identifier()));
      if (!ArrayType::IsAnySize(type)) {
        children.push_back(LiteralChild(ConstantExpression::Integer(
          NumericCast<int64_t>(ArrayType::GetSize(type)))));
      }
      break;
    case LogicalTypeId::STRUCT:
      for (auto& child : StructType::GetChildTypes(type)) {
        children.push_back(TypeChild(child.second, child.first));
      }
      break;
    case LogicalTypeId::TUPLE:
      for (auto& child : StructType::GetChildTypes(type)) {
        children.push_back(TypeChild(child.second, Identifier()));
      }
      break;
    case LogicalTypeId::MAP:
      children.push_back(TypeChild(MapType::KeyType(type), Identifier()));
      children.push_back(TypeChild(MapType::ValueType(type), Identifier()));
      break;
    case LogicalTypeId::UNION:
      for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
        children.push_back(TypeChild(UnionType::GetMemberType(type, i),
                                     UnionType::GetMemberName(type, i)));
      }
      break;
    default:
      break;
  }

  auto result = std::make_unique<TypeExpression>(name, std::move(children));
  result->reference.builtin = sdb::catalog::Kind::Type;
  return result;
}

}  // namespace duckdb
