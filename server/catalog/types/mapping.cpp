////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "server/catalog/types/mapping.hpp"

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/utils/compiler.hpp"
#include "server/catalog/types/typmod.hpp"
#include "server/function/builtin/types.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/range.hpp"

namespace irs::pg {
namespace {

using TypeId = duckdb::LogicalTypeId;

// clang-format off
constexpr PgTypeMapping kMappings[] = {
  {kBool, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::BOOLEAN; }},
  {kBytea, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::BLOB; }},
  {kChar, true, &CHAR},
  {kName, true, &NAME},
  {kInt8, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::BIGINT; }},
  {kInt2, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::SMALLINT; }},
  {kInt2Vector, true, &INT2VECTOR},
  {kInt4, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::INTEGER; }},
  {kRegproc, true, &REGPROC},
  {kText, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }},
  {kOid, true, &OID},
  {kTid, true, &TID},
  {kXid, true, &XID},
  {kCid, true, &CID},
  {kOidvector, true, &OIDVECTOR},
  {kJson, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::JSON(); }},
  {kXml, true, &XML},
  {kPgNodeTree, true, &PG_NODE_TREE},
  {kPoint, true, &POINT},
  {kLseg, true, &LSEG},
  {kPath, true, &PATH},
  {kBox, true, &BOX},
  {kPolygon, true, &POLYGON},
  {kLine, true, &LINE},
  {kCidr, false, &CIDR},
  {kFloat4, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::FLOAT; }},
  {kFloat8, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::DOUBLE; }},
  {kUnknown, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::UNKNOWN; }},
  {kCircle, true, &CIRCLE},
  {kMoney, true, &MONEY},
  {kInet, false, &INET},
  {kAclitem, true, &ACLITEM},
  {kBpchar, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }},
  {kVarchar, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }},
  {kDate, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::DATE; }},
  {kTime, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::TIME; }},
  {kTimestamp, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::TIMESTAMP; }},
  {kTimestamptz, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::TIMESTAMP_TZ; }},
  {kInterval, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::INTERVAL; }},
  {kTimetz, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::TIME_TZ; }},
  {kBit, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::BIT; }},
  {kVarbit, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::BIT; }},
  {kNumeric, false, &duckdb::DefaultNumericType},
  {kRefcursor, true, &REFCURSOR},
  {kRegprocedure, true, &REGPROCEDURE},
  {kRegoper, true, &REGOPER},
  {kRegoperator, true, &REGOPERATOR},
  {kRegclass, true, &REGCLASS},
  {kRegtype, true, &REGTYPE},
  {kAnyarray, false, &ANYARRAY},
  {kUuid, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::UUID; }},
  {kPgLsn, true, &PG_LSN},
  {kMacaddr, true, &MACADDR},
  {kMacaddr8, true, &MACADDR8},
  {kPgNdistinct, true, &PG_NDISTINCT},
  {kPgDependencies, true, &PG_DEPENDENCIES},
  {kRegconfig, true, &REGCONFIG},
  {kRegdictionary, true, &REGDICTIONARY},
  {kJsonb, true, [] -> duckdb::LogicalType { return duckdb::LogicalType::JSON(); }},
  {kInt4Range, true, &INT4RANGE},
  {kNumrange, true, &NUMRANGE},
  {kTsrange, true, &TSRANGE},
  {kTstzrange, true, &TSTZRANGE},
  {kDaterange, true, &DATERANGE},
  {kInt8Range, true, &INT8RANGE},
  {kRegnamespace, true, &REGNAMESPACE},
  {kRegrole, true, &REGROLE},
  {kRegcollation, true, &REGCOLLATION},
  {kInt4Multirange, true, &INT4MULTIRANGE},
  {kNummultirange, true, &NUMMULTIRANGE},
  {kTsmultirange, true, &TSMULTIRANGE},
  {kTstzmultirange, true, &TSTZMULTIRANGE},
  {kDatemultirange, true, &DATEMULTIRANGE},
  {kInt8Multirange, true, &INT8MULTIRANGE},
  {kPgMcvList, true, &PG_MCV_LIST},
  {kXid8, true, &XID8},
  {kCardinalNumber, true, &CARDINALNUMBER},
  {kCharacterData, true, &CHARACTERDATA},
  {kSqlIdentifier, true, &SQLIDENTIFIER},
  {kTimeStamp, true, &TIMESTAMP},
  {kYesOrNo, true, &YESORNO},
  {kVariant, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::VARIANT(); }},
  {kUnion, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }},
  {kGeometry, false, [] -> duckdb::LogicalType { return duckdb::LogicalType::GEOMETRY(); }},
};
// clang-format on

constexpr auto kMappingIndex = OidIndex<uint8_t>(kMappings);

constexpr const PgTypeMapping* FindMapping(int32_t oid) {
  return FindByOid(kMappings, kMappingIndex, oid);
}

static_assert(absl::c_all_of(kMappings,
                             [](const PgTypeMapping& mapping) -> bool {
                               return FindByOid(kBuiltinTypes, mapping.oid);
                             }));

struct BuiltinRef {
  consteval BuiltinRef(int32_t oid)
    : BuiltinRef{*FindByOid(kBuiltinTypes, oid)} {}

  constexpr explicit BuiltinRef(const BuiltinType& type)
    : oid{static_cast<uint32_t>(type.oid)},
      array{static_cast<uint32_t>(type.array)},
      len{type.len} {}

  uint32_t oid;
  uint32_t array;
  int16_t len;
};

constexpr bool IsSentAsText(int32_t oid) noexcept {
  return oid == kAclitem || oid == kTsquery;
}

IRS_FORCE_INLINE PgTypeInfo MapType(const duckdb::LogicalType& type,
                                    bool in_array, bool wire);

PgTypeInfo MapNamed(const duckdb::LogicalType& type, bool in_array, bool wire) {
  const auto oid = type.Oid();
  if (const auto* row = FindBaseType(oid)) {
    if (wire && IsSentAsText(row->oid)) {
      return in_array ? PgTypeInfo{kTextArray, -1, -1}
                      : PgTypeInfo{kText, -1, -1};
    }
    if (in_array) {
      return row->array ? PgTypeInfo{static_cast<uint32_t>(row->array), -1, -1}
                        : MapType(type.WithoutName(), true, wire);
    }
    if (wire && row->type == 'd') {
      row = FindBaseType(row->basetype);
    }
    return {static_cast<uint32_t>(row->oid), row->len, -1};
  }
  if (wire && type.HasBase()) {
    return MapType(type.Base(), in_array, true);
  }
  if (in_array) {
    return {type.ArrayOid(), -1, -1};
  }
  if (type.HasBase()) {
    auto base = MapType(type.Base(), false, false);
    base.oid = oid;
    return base;
  }
  return {oid, static_cast<int16_t>(type.id() == TypeId::ENUM ? 4 : -1), -1};
}

constexpr bool IsOurs(uint32_t oid) noexcept {
  return oid >= kSdbHugeint && oid < kSdbTypeAliases;
}

IRS_FORCE_INLINE PgTypeInfo MapType(const duckdb::LogicalType& type,
                                    bool in_array, bool wire) {
  if (const auto oid = type.Oid(); oid != 0 && !IsOurs(oid)) {
    return MapNamed(type, in_array, wire);
  }
  int32_t typmod = -1;
  const auto element = [&](const duckdb::LogicalType& child) {
    return wire ? Logical2Pg(child, true) : CatalogLogical2Pg(child, true);
  };
  const auto make = [&](BuiltinRef builtin) IRS_FORCE_INLINE -> PgTypeInfo {
    return in_array ? PgTypeInfo{builtin.array, -1, typmod}
                    : PgTypeInfo{builtin.oid, builtin.len, typmod};
  };
  switch (type.id()) {
    using enum TypeId;
    case BOOLEAN:
      return make(kBool);
    case TINYINT:
    case UTINYINT:
    case SMALLINT:
      return make(kInt2);
    case USMALLINT:
    case INTEGER:
      return make(kInt4);
    case UINTEGER:
    case BIGINT:
      return make(kInt8);
    case UBIGINT:
    case HUGEINT:
    case UHUGEINT:
    case BIGNUM:
      return make(kNumeric);
    case DECIMAL:
      typmod = NumericTypmod(duckdb::DecimalType::GetWidth(type),
                             duckdb::DecimalType::GetScale(type));
      return make(kNumeric);
    case DATE:
      return make(kDate);
    case TIME:
    case TIME_NS:
      return make(kTime);
    case TIMESTAMP_SEC:
    case TIMESTAMP_MS:
    case TIMESTAMP:
    case TIMESTAMP_NS:
      return make(kTimestamp);
    case TIMESTAMP_TZ:
    case TIMESTAMP_TZ_NS:
      return make(kTimestamptz);
    case TIME_TZ:
      return make(kTimetz);
    case FLOAT:
      return make(kFloat4);
    case DOUBLE:
      return make(kFloat8);
    case BLOB:
      return make(kBytea);
    case INTERVAL:
      return make(kInterval);
    case BIT:
      return make(kVarbit);
    case UUID:
      return make(kUuid);
    case CHAR:
    case VARCHAR:
    case ENUM:
    case TYPE:
      return make(kText);
    case STRUCT:
    case TUPLE:
      if (IsTsquery(type)) {
        return wire ? make(kText) : make(kTsquery);
      }
      return make(kRecord);
    case MAP:
      return {kRecordArray, -1, -1};
    case LIST:
      return element(duckdb::ListType::GetChildType(type));
    case ARRAY:
      return element(duckdb::ArrayType::GetChildType(type));
    case GEOMETRY:
      return make(kGeometry);
    case VARIANT:
      return make(kVariant);
    case UNION:
      return make(kUnion);
    default:
      return {kUnknown, -1, -1};
  }
}

}  // namespace

PgTypeInfo Logical2Pg(const duckdb::LogicalType& type, bool in_array) {
  return MapType(type, in_array, true);
}

PgTypeInfo CatalogLogical2Pg(const duckdb::LogicalType& type, bool in_array) {
  return MapType(type, in_array, false);
}

uint32_t Type2Oid(const duckdb::LogicalType& type) {
  return Logical2Pg(type).oid;
}

uint32_t CatalogTypeOid(const duckdb::LogicalType& type) {
  return CatalogLogical2Pg(type).oid;
}

std::span<const PgTypeMapping> PgTypeMappings() {
  SDB_ASSERT(absl::c_all_of(kMappings, [](const PgTypeMapping& mapping) {
    const auto logical = mapping.logical();
    const auto* back =
      FindMapping(static_cast<int32_t>(CatalogTypeOid(logical)));
    return back && back->logical() == logical;
  }));
  return kMappings;
}

duckdb::LogicalType BuiltinLogicalType(const BuiltinType& type) {
  if (const auto* mapping = FindMapping(type.oid)) {
    return mapping->logical();
  }
  if (type.IsArray()) {
    if (const auto* element = FindBaseType(type.elem)) {
      auto child = BuiltinLogicalType(*element);
      if (child.id() != TypeId::INVALID) {
        return duckdb::LogicalType::LIST(std::move(child));
      }
    }
  }
  return TypeId::INVALID;
}

bool IsWrittenAsText(const duckdb::LogicalType& type) {
  const auto oid = static_cast<int32_t>(type.BaseOid());
  switch (oid) {
    case kTid:
    case kPgLsn:
    case kInet:
    case kCidr:
    case kMacaddr:
    case kMacaddr8:
    case kInt4Range:
    case kInt8Range:
    case kNumrange:
    case kDaterange:
    case kTsrange:
    case kTstzrange:
    case kInt4Multirange:
    case kInt8Multirange:
    case kNummultirange:
    case kDatemultirange:
    case kTsmultirange:
    case kTstzmultirange:
    case kPoint:
    case kLine:
    case kLseg:
    case kBox:
    case kPath:
    case kPolygon:
    case kCircle:
      return true;
    default:
      return RegKindOf(oid).has_value();
  }
}

}  // namespace irs::pg
