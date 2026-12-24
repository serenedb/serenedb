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

#include <absl/algorithm/container.h>

#include <iresearch/function/default_types.hpp>
#include <iresearch/pg/types/geometric.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/pg/types/range.hpp>
#include <iresearch/pg/types/typmod.hpp>
#include <span>

namespace irs::pg {
namespace {

using TypeId = duckdb::LogicalTypeId;

// clang-format off
constexpr PgTypeMapping kMappings[] = {
  {kBool, []() -> duckdb::LogicalType { return duckdb::LogicalType::BOOLEAN; }, false},
  {kBytea, []() -> duckdb::LogicalType { return duckdb::LogicalType::BLOB; }, false},
  {kChar, &CHAR, true},
  {kName, &NAME, true},
  {kInt8, []() -> duckdb::LogicalType { return duckdb::LogicalType::BIGINT; }, false},
  {kInt2, []() -> duckdb::LogicalType { return duckdb::LogicalType::SMALLINT; }, false},
  {kInt2Vector, &INT2VECTOR, true},
  {kInt4, []() -> duckdb::LogicalType { return duckdb::LogicalType::INTEGER; }, false},
  {kRegproc, &REGPROC, true},
  {kText, []() -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }, false},
  {kOid, &OID, true},
  {kTid, &TID, true},
  {kXid, &XID, true},
  {kCid, &CID, true},
  {kOidvector, &OIDVECTOR, true},
  {kJson, []() -> duckdb::LogicalType { return duckdb::LogicalType::JSON(); }, false},
  {kXml, &XML, true},
  {kPgNodeTree, &PG_NODE_TREE, true},
  {kPoint, &POINT, true},
  {kLseg, &LSEG, true},
  {kPath, &PATH, true},
  {kBox, &BOX, true},
  {kPolygon, &POLYGON, true},
  {kLine, &LINE, true},
  {kCidr, &CIDR, false},
  {kFloat4, []() -> duckdb::LogicalType { return duckdb::LogicalType::FLOAT; }, false},
  {kFloat8, []() -> duckdb::LogicalType { return duckdb::LogicalType::DOUBLE; }, false},
  {kUnknown, []() -> duckdb::LogicalType { return duckdb::LogicalType::UNKNOWN; }, false},
  {kCircle, &CIRCLE, true},
  {kMoney, &MONEY, true},
  {kInet, &INET, false},
  {kAclitem, &ACLITEM, true},
  {kBpchar, []() -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }, false},
  {kVarchar, []() -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }, false},
  {kDate, []() -> duckdb::LogicalType { return duckdb::LogicalType::DATE; }, false},
  {kTime, []() -> duckdb::LogicalType { return duckdb::LogicalType::TIME; }, false},
  {kTimestamp, []() -> duckdb::LogicalType { return duckdb::LogicalType::TIMESTAMP; }, false},
  {kTimestamptz, []() -> duckdb::LogicalType { return duckdb::LogicalType::TIMESTAMP_TZ; }, false},
  {kInterval, []() -> duckdb::LogicalType { return duckdb::LogicalType::INTERVAL; }, false},
  {kTimetz, []() -> duckdb::LogicalType { return duckdb::LogicalType::TIME_TZ; }, false},
  {kBit, []() -> duckdb::LogicalType { return duckdb::LogicalType::BIT; }, false},
  {kVarbit, []() -> duckdb::LogicalType { return duckdb::LogicalType::BIT; }, false},
  {kNumeric, &duckdb::DefaultNumericType, false},
  {kRefcursor, &REFCURSOR, true},
  {kRegprocedure, &REGPROCEDURE, true},
  {kRegoper, &REGOPER, true},
  {kRegoperator, &REGOPERATOR, true},
  {kRegclass, &REGCLASS, true},
  {kRegtype, &REGTYPE, true},
  {kAnyarray, &ANYARRAY, false},
  {kUuid, []() -> duckdb::LogicalType { return duckdb::LogicalType::UUID; }, false},
  {kPgLsn, &PG_LSN, true},
  {kMacaddr, &MACADDR, true},
  {kMacaddr8, &MACADDR8, true},
  {kPgNdistinct, &PG_NDISTINCT, true},
  {kPgDependencies, &PG_DEPENDENCIES, true},
  {kRegconfig, &REGCONFIG, true},
  {kRegdictionary, &REGDICTIONARY, true},
  {kJsonb, []() -> duckdb::LogicalType { return duckdb::LogicalType::JSON(); }, true},
  {kInt4Range, &INT4RANGE, true},
  {kNumrange, &NUMRANGE, true},
  {kTsrange, &TSRANGE, true},
  {kTstzrange, &TSTZRANGE, true},
  {kDaterange, &DATERANGE, true},
  {kInt8Range, &INT8RANGE, true},
  {kRegnamespace, &REGNAMESPACE, true},
  {kRegrole, &REGROLE, true},
  {kRegcollation, &REGCOLLATION, true},
  {kInt4Multirange, &INT4MULTIRANGE, true},
  {kNummultirange, &NUMMULTIRANGE, true},
  {kTsmultirange, &TSMULTIRANGE, true},
  {kTstzmultirange, &TSTZMULTIRANGE, true},
  {kDatemultirange, &DATEMULTIRANGE, true},
  {kInt8Multirange, &INT8MULTIRANGE, true},
  {kPgMcvList, &PG_MCV_LIST, true},
  {kXid8, &XID8, true},
  {kCardinalNumber, &CARDINALNUMBER, true},
  {kCharacterData, &CHARACTERDATA, true},
  {kSqlIdentifier, &SQLIDENTIFIER, true},
  {kTimeStamp, &TIMESTAMP, true},
  {kYesOrNo, &YESORNO, true},
  {kVariant, []() -> duckdb::LogicalType { return duckdb::LogicalType::VARIANT(); }, false},
  {kUnion, []() -> duckdb::LogicalType { return duckdb::LogicalType::VARCHAR; }, false},
  {kGeometry, []() -> duckdb::LogicalType { return duckdb::LogicalType::GEOMETRY(); }, false},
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

constexpr bool IsWrittenAsText(int32_t oid) noexcept {
  switch (oid) {
    case kTid:
    case kPgLsn:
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

duckdb::LogicalType ColumnarWrittenType(const duckdb::LogicalType& type) {
  if (IsWrittenAsText(static_cast<int32_t>(type.BaseOid()))) {
    return duckdb::LogicalType::VARCHAR;
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::LIST: {
      const auto& child = duckdb::ListType::GetChildType(type);
      auto written = ColumnarWrittenType(child);
      return written == child ? type
                              : duckdb::LogicalType::LIST(std::move(written));
    }
    case duckdb::LogicalTypeId::STRUCT: {
      auto children = duckdb::StructType::GetChildTypes(type);
      bool changed = false;
      for (auto& child : children) {
        auto written = ColumnarWrittenType(child.second);
        changed = changed || written != child.second;
        child.second = std::move(written);
      }
      return changed ? duckdb::LogicalType::STRUCT(std::move(children)) : type;
    }
    default:
      return type;
  }
}

}  // namespace irs::pg
