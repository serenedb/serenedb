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

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/catalog/types/builtin.hpp"

namespace irs::pg {

enum class RegKind : uint8_t {
  Proc,
  Procedure,
  Oper,
  Operator,
  Class,
  Type,
  Collation,
  Config,
  Dictionary,
  Role,
  Namespace,
};

constexpr std::optional<RegKind> RegKindOf(int32_t oid) noexcept {
  switch (oid) {
    case kRegproc:
      return RegKind::Proc;
    case kRegprocedure:
      return RegKind::Procedure;
    case kRegoper:
      return RegKind::Oper;
    case kRegoperator:
      return RegKind::Operator;
    case kRegclass:
      return RegKind::Class;
    case kRegtype:
      return RegKind::Type;
    case kRegcollation:
      return RegKind::Collation;
    case kRegconfig:
      return RegKind::Config;
    case kRegdictionary:
      return RegKind::Dictionary;
    case kRegrole:
      return RegKind::Role;
    case kRegnamespace:
      return RegKind::Namespace;
    default:
      return std::nullopt;
  }
}

template<int32_t kNumber, typename Structure>
const duckdb::LogicalType& NamedType(Structure&& structure) {
  static_assert(sdb::catalog::NumbersObjects(kNumber) ==
                (kNumber == kOid || RegKindOf(kNumber)));
  static const auto kType = duckdb::LogicalType::Builtin(
    structure(), kNumber, std::string{FindBaseType(kNumber)->name});
  return kType;
}

#define DECLARE_PG_TYPE(UPPER, Name, oid, Structure)                        \
  inline bool Is##Name(const duckdb::LogicalType& type) {                   \
    return type.BaseOid() == oid;                                           \
  }                                                                         \
  inline duckdb::LogicalType UPPER() {                                      \
    return NamedType<oid>([] { return duckdb::LogicalTypeId::Structure; }); \
  }

// clang-format off
DECLARE_PG_TYPE(OID,             Oid,            kOid,            BIGINT)
DECLARE_PG_TYPE(REGTYPE,         Regtype,        kRegtype,        BIGINT)
DECLARE_PG_TYPE(REGCLASS,        Regclass,       kRegclass,       BIGINT)
DECLARE_PG_TYPE(REGPROC,         Regproc,        kRegproc,        BIGINT)
DECLARE_PG_TYPE(REGNAMESPACE,    Regnamespace,   kRegnamespace,   BIGINT)
DECLARE_PG_TYPE(REGOPER,         Regoper,        kRegoper,        BIGINT)
DECLARE_PG_TYPE(REGOPERATOR,     Regoperator,    kRegoperator,    BIGINT)
DECLARE_PG_TYPE(REGPROCEDURE,    Regprocedure,   kRegprocedure,   BIGINT)
DECLARE_PG_TYPE(REGROLE,         Regrole,        kRegrole,        BIGINT)
DECLARE_PG_TYPE(REGCONFIG,       Regconfig,      kRegconfig,      BIGINT)
DECLARE_PG_TYPE(REGDICTIONARY,   Regdictionary,  kRegdictionary,  BIGINT)
DECLARE_PG_TYPE(REGCOLLATION,    Regcollation,   kRegcollation,   BIGINT)
DECLARE_PG_TYPE(TID,             Tid,            kTid,            BIGINT)
DECLARE_PG_TYPE(CID,             Cid,            kCid,            BIGINT)
DECLARE_PG_TYPE(XID,             Xid,            kXid,            BIGINT)
DECLARE_PG_TYPE(XID8,            Xid8,           kXid8,           UBIGINT)
DECLARE_PG_TYPE(NAME,            Name,           kName,           VARCHAR)
DECLARE_PG_TYPE(REFCURSOR,       Refcursor,      kRefcursor,      VARCHAR)
DECLARE_PG_TYPE(ACLITEM,         Aclitem,        kAclitem,        VARCHAR)
DECLARE_PG_TYPE(XML,             Xml,            kXml,            VARCHAR)
DECLARE_PG_TYPE(SPHEROID,        Spheroid,       kSpheroid,       VARCHAR)
DECLARE_PG_TYPE(CHAR,            Char,           kChar,           VARCHAR)
DECLARE_PG_TYPE(CARDINALNUMBER,  CardinalNumber, kCardinalNumber, INTEGER)
DECLARE_PG_TYPE(CHARACTERDATA,   CharacterData,  kCharacterData,  VARCHAR)
DECLARE_PG_TYPE(SQLIDENTIFIER,   SqlIdentifier,  kSqlIdentifier,  VARCHAR)
DECLARE_PG_TYPE(TIMESTAMP,       TimeStamp,      kTimeStamp,      TIMESTAMP_TZ)
DECLARE_PG_TYPE(YESORNO,         YesOrNo,        kYesOrNo,        VARCHAR)
DECLARE_PG_TYPE(PG_NODE_TREE,    PgNodeTree,     kPgNodeTree,     VARCHAR)
DECLARE_PG_TYPE(PG_LSN,          PgLsn,          kPgLsn,          UBIGINT)
DECLARE_PG_TYPE(MACADDR,         Macaddr,        kMacaddr,        UBIGINT)
DECLARE_PG_TYPE(MACADDR8,        Macaddr8,       kMacaddr8,       UBIGINT)
DECLARE_PG_TYPE(ANYARRAY,        Anyarray,       kAnyarray,       VARCHAR)
DECLARE_PG_TYPE(PG_NDISTINCT,    PgNdistinct,    kPgNdistinct,    VARCHAR)
DECLARE_PG_TYPE(PG_DEPENDENCIES, PgDependencies, kPgDependencies, VARCHAR)
DECLARE_PG_TYPE(PG_MCV_LIST,     PgMcvList,      kPgMcvList,      VARCHAR)
DECLARE_PG_TYPE(VOID,            Void,           kVoid,           SQLNULL)
// clang-format on

#undef DECLARE_PG_TYPE

constexpr bool IsOidLike(int32_t oid) noexcept {
  switch (oid) {
    case kOid:
    case kRegproc:
    case kRegprocedure:
    case kRegoper:
    case kRegoperator:
    case kRegclass:
    case kRegtype:
    case kRegrole:
    case kRegnamespace:
    case kRegconfig:
    case kRegdictionary:
    case kRegcollation:
    case kXid:
    case kCid:
      return true;
    default:
      return false;
  }
}

inline bool IsOidLike(const duckdb::LogicalType& type) {
  return IsOidLike(static_cast<int32_t>(type.BaseOid()));
}

inline std::optional<RegKind> RegKindOf(const duckdb::LogicalType& type) {
  return RegKindOf(static_cast<int32_t>(type.BaseOid()));
}

inline bool IsRegLike(const duckdb::LogicalType& type) {
  return RegKindOf(type).has_value();
}

inline duckdb::LogicalType CTID() {
  static const auto kType = duckdb::LogicalType::Builtin(
    duckdb::LogicalType::STRUCT(
      {{"block_number", duckdb::LogicalType::UINTEGER},
       {"tuple_offset", duckdb::LogicalType::USMALLINT}}),
    kSdbCtid, "ctid");
  return kType;
}

inline bool IsCtid(const duckdb::LogicalType& type) {
  return type.BaseOid() == kSdbCtid;
}

inline bool IsTsquery(const duckdb::LogicalType& type) {
  const auto oid = type.BaseOid();
  return oid == kTsquery || oid == kSdbTsqueryModifier;
}

inline bool IsMoney(const duckdb::LogicalType& type) {
  return type.BaseOid() == kMoney;
}

inline duckdb::LogicalType MONEY() {
  return NamedType<kMoney>([] {
    return duckdb::LogicalType::DECIMAL(duckdb::Decimal::MAX_WIDTH_INT64 + 1,
                                        2);
  });
}

inline bool IsInt2vector(const duckdb::LogicalType& type) {
  return type.BaseOid() == kInt2Vector;
}

inline bool IsOidvector(const duckdb::LogicalType& type) {
  return type.BaseOid() == kOidvector;
}

inline bool IsCatalogVector(const duckdb::LogicalType& type) {
  return IsInt2vector(type) || IsOidvector(type);
}

inline duckdb::LogicalType INT2VECTOR() {
  return NamedType<kInt2Vector>(
    [] { return duckdb::LogicalType::LIST(duckdb::LogicalType::SMALLINT); });
}

inline duckdb::LogicalType OIDVECTOR() {
  return NamedType<kOidvector>([] { return duckdb::LogicalType::LIST(OID()); });
}

inline constexpr size_t kNameDataLen = 64;

inline constexpr duckdb::idx_t kInetIpTypeChild = 0;
inline constexpr duckdb::idx_t kInetAddressChild = 1;
inline constexpr duckdb::idx_t kInetMaskChild = 2;
inline constexpr duckdb::idx_t kInetChildCount = 3;

inline constexpr uint64_t kInetV6SortBit = uint64_t{1} << 63;

inline bool IsInet(const duckdb::LogicalType& type) {
  return type.BaseOid() == kInet;
}

inline bool IsCidr(const duckdb::LogicalType& type) {
  return type.BaseOid() == kCidr;
}

inline bool IsInetOrCidr(const duckdb::LogicalType& type) {
  return IsInet(type) || IsCidr(type);
}

inline duckdb::LogicalType InetStructure() {
  return duckdb::LogicalType::STRUCT({
    {"ip_type", duckdb::LogicalType::UTINYINT},
    {"address", duckdb::LogicalType::HUGEINT},
    {"mask", duckdb::LogicalType::USMALLINT},
  });
}

inline duckdb::LogicalType INET() {
  static const auto kType =
    duckdb::LogicalType::Builtin(InetStructure(), kInet, "INET");
  return kType;
}

inline duckdb::LogicalType CIDR() {
  static const auto kType =
    duckdb::LogicalType::Builtin(InetStructure(), kCidr, "CIDR");
  return kType;
}

}  // namespace irs::pg
