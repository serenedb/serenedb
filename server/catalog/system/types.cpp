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

#include "server/catalog/entry/type.hpp"
#include "server/catalog/types/mapping.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include <string>

#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/session.hpp"

namespace sdb::pg {
namespace {

using TypeId = duckdb::LogicalTypeId;

duckdb::LogicalType UserType(const Session& session, uint64_t oid) {
  if (auto entry = InternalEntryByOid(session, oid);
      entry && entry->type == duckdb::CatalogType::TYPE_ENTRY) {
    return entry->Cast<duckdb::TypeCatalogEntry>().user_type;
  }
  if (const auto element = ArrayElementOid(session, oid);
      element != irs::pg::kInvalidOid) {
    return duckdb::LogicalType::LIST(UserType(session, element));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("cache lookup failed for type ", oid));
}

}  // namespace

ColumnType DescribeColumnType(const duckdb::LogicalType& type) {
  const auto info = irs::pg::CatalogLogical2Pg(type);
  int16_t ndims = 0;
  const auto* element = &type;
  while (element->id() != TypeId::MAP && irs::pg::IsArrayDimension(*element)) {
    ++ndims;
    element = element->id() == TypeId::LIST
                ? &duckdb::ListType::GetChildType(*element)
                : &duckdb::ArrayType::GetChildType(*element);
  }
  ColumnType result{.oid = info.oid,
                    .typmod = info.typmod,
                    .len = -1,
                    .byval = false,
                    .align = 'i',
                    .storage = 'x',
                    .collation = 0,
                    .ndims = ndims};
  if (const auto* builtin = FindBuiltinType(info.oid)) {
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
  context.RunFunctionInTransaction(
    [&] { type = UserType(MakeSession(&context), oid); }, false);
  return type;
}

}  // namespace sdb::pg
