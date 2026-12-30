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

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>
#include <iterator>
#include <string_view>

#include "iresearch/types/oid.hpp"
#include "server/catalog/types/oids.hpp"

namespace irs::pg {

enum PgTypeOID : int32_t {
#include "server/catalog/types/generated/builtin_type_oids.gen.inc"
  kVariant = kMinSystem + 100,
  kVariantArray = kMinSystem + 101,
  kTsquery = kMinSystem + 102,
  kTsqueryArray = kMinSystem + 103,
  kUnion = kMinSystem + 104,
  kUnionArray = kMinSystem + 105,
  kGeometry = kMinSystem + 106,
  kGeometryArray = kMinSystem + 107,
  kGeography = kMinSystem + 108,
  kGeographyArray = kMinSystem + 109,
  kBox2d = kMinSystem + 110,
  kBox2dArray = kMinSystem + 111,
  kBox3d = kMinSystem + 112,
  kBox3dArray = kMinSystem + 113,
  kSpheroid = kMinSystem + 114,
  kSpheroidArray = kMinSystem + 115,

  kSdbHugeint = kMinSystem + 1000,
  kSdbUhugeint = kMinSystem + 1001,
  kSdbTinyint = kMinSystem + 1002,
  kSdbUtinyint = kMinSystem + 1003,
  kSdbUsmallint = kMinSystem + 1004,
  kSdbUinteger = kMinSystem + 1005,
  kSdbUbigint = kMinSystem + 1006,
  kSdbBignum = kMinSystem + 1007,
  kSdbTimestampS = kMinSystem + 1008,
  kSdbTimestampMs = kMinSystem + 1009,
  kSdbTimestampNs = kMinSystem + 1010,
  kSdbTimestamptzNs = kMinSystem + 1011,
  kSdbTimeNs = kMinSystem + 1012,
  kSdbStruct = kMinSystem + 1013,
  kSdbTuple = kMinSystem + 1014,
  kSdbList = kMinSystem + 1015,
  kSdbArray = kMinSystem + 1016,
  kSdbMap = kMinSystem + 1017,
  kSdbEnum = kMinSystem + 1018,
  kSdbNull = kMinSystem + 1019,
  kSdbType = kMinSystem + 1020,
  kSdbLambda = kMinSystem + 1021,
  kSdbAggregateState = kMinSystem + 1022,
  kSdbParquetVariant = kMinSystem + 1023,
  kSdbCtid = kMinSystem + 1024,
  kSdbMarkdown = kMinSystem + 1025,
  kSdbGeometryKind = kMinSystem + 1036,
  kSdbShapeKind = kMinSystem + 1037,
  kSdbTokenizer = kMinSystem + 1038,
  kSdbTsqueryModifier = kMinSystem + 1039,
  kSdbTokenize = kMinSystem + 1040,
  kSdbBoost = kMinSystem + 1041,
  kSdbSlop = kMinSystem + 1042,
  kSdbMerge = kMinSystem + 1043,
  kSdbMinMatch = kMinSystem + 1044,
  kSdbScore = kMinSystem + 1045,

  kSdbTypeAliases = kMinSystem + 1200,
};

static_assert(kJson == sdb::catalog::kJsonType);
static_assert(kSdbAggregateState == sdb::catalog::kAggregateStateType);

inline constexpr int32_t kBuiltinTypeOidLimit = kSpheroidArray + 1;

inline constexpr auto kByOid = [](const auto& lhs, const auto& rhs) {
  return lhs.oid < rhs.oid;
};

template<typename Rows, typename Key>
constexpr const auto* FindByOid(const Rows& rows, Key oid) {
  const auto it = absl::c_lower_bound(
    rows, oid, [](const auto& row, Key key) { return row.oid < key; });
  return it != std::end(rows) && it->oid == oid ? &*it : nullptr;
}

template<typename Index, typename Rows>
consteval auto OidIndex(const Rows& rows) {
  std::array<Index, kBuiltinTypeOidLimit> index{};
  for (size_t i = 0; i < std::size(rows); ++i) {
    index[rows[i].oid] = static_cast<Index>(i + 1);
  }
  return index;
}

template<typename Rows, typename Index>
constexpr const auto* FindByOid(const Rows& rows, const Index& index,
                                int64_t oid) {
  return oid < 0 || oid >= kBuiltinTypeOidLimit || index[oid] == 0
           ? nullptr
           : &rows[index[oid] - 1];
}

struct BuiltinType {
  int32_t oid;
  std::string_view name;
  duckdb::idx_t nsp;
  int16_t len;
  bool byval;
  char type;
  char category;
  bool preferred;
  char delim;
  int32_t subscript;
  int32_t elem;
  int32_t array;
  int32_t input;
  int32_t output;
  int32_t receive;
  int32_t send;
  int32_t modin;
  int32_t modout;
  int32_t analyze;
  char align;
  char storage;
  int32_t collation;
  int32_t basetype;
  int32_t relid;
  int32_t typmod;
  bool notnull;
  std::string_view default_text;

  constexpr bool IsArray() const noexcept {
    return elem != 0 && subscript == kArraySubscriptHandler && storage != 'p';
  }
};

inline constexpr BuiltinType kPgTypes[] = {
#include "server/catalog/types/generated/builtin_types.gen.inc"
};

consteval BuiltinType SdbType(int32_t oid, std::string_view name, int32_t array,
                              char delim = ',') {
  return {.oid = oid,
          .name = name,
          .nsp = kPgCatalogSchema,
          .len = -1,
          .byval = false,
          .type = 'b',
          .category = 'U',
          .preferred = false,
          .delim = delim,
          .array = array,
          .align = 'i',
          .storage = 'x',
          .typmod = -1};
}

consteval BuiltinType SdbArray(int32_t oid, std::string_view name, int32_t elem,
                               char delim = ',') {
  auto row = *FindByOid(kPgTypes, kInt4Array);
  row.oid = oid;
  row.name = name;
  row.elem = elem;
  row.delim = delim;
  return row;
}

inline constexpr BuiltinType kSdbTypes[] = {
  SdbType(kVariant, "variant", kVariantArray),
  SdbArray(kVariantArray, "_variant", kVariant),
  SdbType(kTsquery, "tsquery", kTsqueryArray),
  SdbArray(kTsqueryArray, "_tsquery", kTsquery),
  SdbType(kUnion, "union", kUnionArray),
  SdbArray(kUnionArray, "_union", kUnion),
  SdbType(kGeometry, "geometry", kGeometryArray, ':'),
  SdbArray(kGeometryArray, "_geometry", kGeometry, ':'),
  SdbType(kGeography, "geography", kGeographyArray, ':'),
  SdbArray(kGeographyArray, "_geography", kGeography, ':'),
  SdbType(kBox2d, "box2d", kBox2dArray),
  SdbArray(kBox2dArray, "_box2d", kBox2d),
  SdbType(kBox3d, "box3d", kBox3dArray),
  SdbArray(kBox3dArray, "_box3d", kBox3d),
  SdbType(kSpheroid, "spheroid", kSpheroidArray),
  SdbArray(kSpheroidArray, "_spheroid", kSpheroid),
};

inline constexpr auto kBuiltinTypes = [] {
  std::array<BuiltinType, std::size(kPgTypes) + std::size(kSdbTypes)> types{};
  absl::c_copy(kSdbTypes, absl::c_copy(kPgTypes, types.begin()));
  return types;
}();

inline constexpr auto kBaseTypeIndex = OidIndex<uint16_t>(kBuiltinTypes);

constexpr const BuiltinType* FindBaseType(int64_t oid) {
  return FindByOid(kBuiltinTypes, kBaseTypeIndex, oid);
}

const BuiltinType* FindBaseType(duckdb::idx_t nsp, std::string_view name);

constexpr std::string_view SqlTypeName(int32_t oid) {
  switch (oid) {
    case kBit:
      return "bit";
    case kBool:
      return "boolean";
    case kBpchar:
      return "character";
    case kFloat4:
      return "real";
    case kFloat8:
      return "double precision";
    case kInt2:
      return "smallint";
    case kInt4:
      return "integer";
    case kInt8:
      return "bigint";
    case kNumeric:
      return "numeric";
    case kInterval:
      return "interval";
    case kTime:
      return "time without time zone";
    case kTimetz:
      return "time with time zone";
    case kTimestamp:
      return "timestamp without time zone";
    case kTimestamptz:
      return "timestamp with time zone";
    case kVarbit:
      return "bit varying";
    case kVarchar:
      return "character varying";
    case kJson:
      return "json";
  }
  return {};
}

}  // namespace irs::pg
