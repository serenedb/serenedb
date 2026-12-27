////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/catalog/system/types.hpp"

#include <absl/algorithm/container.h>

#include <iterator>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/session.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/function/type_constructor.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::pg {
namespace {

struct EqualityOperator {
  int32_t left;
  int32_t right;
  int32_t oid;
};

constexpr EqualityOperator kEqualityOperators[] = {
#include "server/catalog/system/generated/equality_operators.gen.inc"
};

int32_t ComparedAs(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::ENUM) {
    return irs::pg::kAnyenum;
  }
  if (irs::pg::IsArrayDimension(type)) {
    return irs::pg::kAnyarray;
  }
  return static_cast<int32_t>(irs::pg::CatalogTypeOid(type.Base()));
}

int64_t EqualityOperatorOf(int32_t left, int32_t right) {
  const std::pair sides{left, right};
  const auto it =
    absl::c_find_if(kEqualityOperators, [&](const EqualityOperator& each) {
      return std::pair{each.left, each.right} == sides;
    });
  return it == std::end(kEqualityOperators) ? 0 : it->oid;
}

}  // namespace

using TypeId = duckdb::LogicalTypeId;

KeyOperators KeyOperatorsOf(const duckdb::LogicalType& referenced,
                            const duckdb::LogicalType& key) {
  const auto left = ComparedAs(referenced);
  const auto right = ComparedAs(key);
  const auto own = EqualityOperatorOf(left, left);
  const auto between = EqualityOperatorOf(left, right);
  return between == 0
           ? KeyOperators{own, own, own}
           : KeyOperators{between, own, EqualityOperatorOf(right, right)};
}

ColumnType DescribeColumnType(const duckdb::LogicalType& type) {
  const auto info = irs::pg::CatalogLogical2Pg(type);
  int16_t ndims = 0;
  const auto* element = &type;
  while (element->id() != TypeId::MAP && irs::pg::IsArrayDimension(*element)) {
    ++ndims;
    element = &duckdb::ListOrArrayChildType(*element);
  }
  ColumnType result{.oid = info.oid,
                    .typmod = info.typmod,
                    .len = -1,
                    .byval = false,
                    .align = 'i',
                    .storage = 'x',
                    .collation = 0,
                    .ndims = ndims};
  const auto* builtin =
    FindBuiltinType(irs::pg::CatalogTypeOid(type.WithBases()));
  if (builtin) {
    result.len = builtin->len;
    result.byval = builtin->byval;
    result.align = builtin->align;
    result.storage = builtin->storage;
    const auto collation = element->id() == TypeId::VARCHAR
                             ? duckdb::StringType::GetCollation(*element)
                             : std::string_view{};
    result.collation =
      collation.empty() ? builtin->collation : CollationOid(collation);
    return result;
  }
  const bool is_enum = element->id() == TypeId::ENUM;
  result.align = is_enum ? 'i' : 'd';
  if (ndims == 0 && is_enum) {
    result.len = 4;
    result.byval = true;
    result.storage = 'p';
  }
  return result;
}

duckdb::LogicalType Oid2Type(uint64_t oid, duckdb::ClientContext& context) {
  if (oid < irs::pg::kMaxSystem) {
    const auto* builtin = FindBuiltinType(oid);
    if (!builtin) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("cache lookup failed for type ", oid));
    }
    if (auto type = BuiltinLogicalType(*builtin);
        type.id() != TypeId::INVALID) {
      return type;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("type ", builtin->name, " is not supported"));
  }
  duckdb::LogicalType type;
  ConnectionContext::Get(context).RunFunctionInTransaction([&] {
    const auto own = FindOwnType(MakeSession(&context), oid);
    if (!own.object) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("cache lookup failed for type ", oid));
    }
    type = duckdb::TypeOf(*own.object, static_cast<catalog::Oid>(oid));
  });
  return type;
}

}  // namespace sdb::pg
