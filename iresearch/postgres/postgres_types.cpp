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

#include "iresearch/postgres/postgres_types.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/common/types/geometry_crs.hpp>
#include <iresearch/pg/catalog/builtin_types.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/pg/types/typmod.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

namespace sdb::remote {
namespace {

constexpr uint32_t kFirstOwnOid = 10'000;

struct SqlName {
  std::string_view sql;
  std::string_view name;
};

constexpr SqlName kSqlNames[] = {
  {"boolean", "bool"},
  {"smallint", "int2"},
  {"integer", "int4"},
  {"bigint", "int8"},
  {"real", "float4"},
  {"double precision", "float8"},
  {"character varying", "varchar"},
  {"character", "bpchar"},
  {"\"char\"", "char"},
  {"time without time zone", "time"},
  {"time with time zone", "timetz"},
  {"timestamp without time zone", "timestamp"},
  {"timestamp with time zone", "timestamptz"},
  {"bit varying", "varbit"},
};

const irs::pg::BuiltinType* FindBuiltin(const PostgresTypeRow& row) {
  const auto* type =
    row.oid != 0 ? irs::pg::FindBaseType(row.oid)
    : row.schema.empty() || row.schema == "pg_catalog"
      ? irs::pg::FindBaseType(irs::pg::kPgCatalogSchema, row.name)
      : nullptr;
  return type && static_cast<uint32_t>(type->oid) < kFirstOwnOid ? type
                                                                 : nullptr;
}

bool IsReadAsText(int32_t oid) noexcept {
  switch (oid) {
    case irs::pg::kRegproc:
    case irs::pg::kRegprocedure:
    case irs::pg::kRegoper:
    case irs::pg::kRegoperator:
    case irs::pg::kRegclass:
    case irs::pg::kRegtype:
    case irs::pg::kRegconfig:
    case irs::pg::kRegdictionary:
    case irs::pg::kRegnamespace:
    case irs::pg::kRegrole:
    case irs::pg::kRegcollation:
    case irs::pg::kAclitem:
    case irs::pg::kAnyarray:
    case irs::pg::kUnknown:
    case irs::pg::kPgNodeTree:
    case irs::pg::kPgNdistinct:
    case irs::pg::kPgDependencies:
    case irs::pg::kPgMcvList:
      return true;
    default:
      return false;
  }
}

duckdb::LogicalType AsText(PostgresType& type) {
  type.read = PostgresType::Read::AsText;
  return duckdb::LogicalType::VARCHAR;
}

duckdb::LogicalType Numeric(const irs::pg::BuiltinType& builtin,
                            int32_t modifier) {
  if (modifier < irs::pg::kVarHdrSz) {
    return irs::pg::BuiltinLogicalType(builtin);
  }
  const auto precision = irs::pg::NumericTypmodPrecision(modifier);
  const auto scale = irs::pg::NumericTypmodScale(modifier);
  const int64_t fraction = std::max(scale, 0);
  const auto width =
    std::min<int64_t>(std::max<int64_t>(precision - scale, 0) + fraction,
                      duckdb::Decimal::MAX_WIDTH_DECIMAL);
  return duckdb::LogicalType::DECIMAL(
    static_cast<uint8_t>(width),
    static_cast<uint8_t>(std::min(fraction, width)));
}

duckdb::LogicalType Builtin(const irs::pg::BuiltinType& builtin,
                            int32_t modifier, PostgresType& type) {
  type.oid = static_cast<uint32_t>(builtin.oid);
  if (builtin.oid == irs::pg::kNumeric) {
    return Numeric(builtin, modifier);
  }
  if (builtin.oid == irs::pg::kBpchar) {
    type.read = PostgresType::Read::Trimmed;
    return duckdb::LogicalType::VARCHAR;
  }
  if (!IsReadAsText(builtin.oid)) {
    auto known = irs::pg::BuiltinLogicalType(builtin);
    if (known.id() != duckdb::LogicalTypeId::INVALID) {
      return known;
    }
  }
  return AsText(type);
}

duckdb::LogicalType Geometry(int32_t modifier) {
  const auto srid = modifier > 0
                      ? static_cast<int32_t>(
                          (static_cast<uint32_t>(modifier) & 0x0FFFFF00U) >> 8)
                      : 0;
  return srid > 0 ? duckdb::LogicalType::GEOMETRY(absl::StrCat("EPSG:", srid))
                  : duckdb::LogicalType::GEOMETRY();
}

bool IsVector(const PostgresTypeRow& row) noexcept {
  return row.column && row.modifier > 0 && (row.kind == 0 || row.kind == 'b') &&
         (row.name == "vector" || row.name == "halfvec");
}

duckdb::LogicalType Array(const PostgresTypeRow& row,
                          const irs::pg::BuiltinType* builtin,
                          PostgresType& type, FindPostgresType find) {
  PostgresType element;
  auto element_type = FromPostgres(
    {
      .schema = row.schema,
      .name = row.name.empty() ? row.name : row.name.substr(1),
      .oid = builtin ? static_cast<uint32_t>(builtin->elem) : 0,
      .modifier = row.modifier,
      .kind = row.element_kind,
    },
    element, find);
  for (uint32_t i = 1; i < row.dimensions; ++i) {
    PostgresType outer;
    outer.children.push_back(std::move(element));
    element = std::move(outer);
    element_type = duckdb::LogicalType::LIST(element_type);
  }
  type.oid = builtin ? static_cast<uint32_t>(builtin->oid) : 0;
  type.children.push_back(std::move(element));
  return duckdb::LogicalType::LIST(element_type);
}

bool HasText(const PostgresType& type) {
  return type.read == PostgresType::Read::AsText ||
         absl::c_any_of(type.children, HasText);
}

uint32_t DimensionsOf(const duckdb::LogicalType& type) {
  uint32_t dimensions = 0;
  for (const auto* at = &type; at->id() == duckdb::LogicalTypeId::LIST;
       at = &duckdb::ListType::GetChildType(*at)) {
    ++dimensions;
  }
  return dimensions;
}

bool IsRecord(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::STRUCT &&
         irs::pg::Type2Oid(type) == irs::pg::kRecord;
}

bool IsSame(const duckdb::LogicalType& type) {
  const auto* builtin = irs::pg::FindBaseType(irs::pg::CatalogTypeOid(type));
  return builtin && static_cast<uint32_t>(builtin->oid) < kFirstOwnOid &&
         irs::pg::BuiltinLogicalType(*builtin) == type;
}

[[noreturn]] void ThrowUnnamed(std::string_view what) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("PostgreSQL has no ", what, " without a name"),
    ERR_HINT("Create the type on the server with CREATE TYPE first."));
}

}  // namespace

duckdb::LogicalType FromPostgres(const PostgresTypeRow& row, PostgresType& type,
                                 FindPostgresType find) {
  const auto* builtin = FindBuiltin(row);
  if (builtin ? builtin->IsArray() : row.name.starts_with('_')) {
    return Array(row, builtin, type, find);
  }
  if (builtin) {
    return Builtin(*builtin, row.modifier, type);
  }
  if (row.name == "geometry") {
    return Geometry(row.modifier);
  }
  if (IsVector(row)) {
    type.read = PostgresType::Read::Vector;
    return duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT,
                                      static_cast<duckdb::idx_t>(row.modifier));
  }
  if (row.schema.empty() ||
      (row.kind != 0 && row.kind != 'e' && row.kind != 'c')) {
    return AsText(type);
  }
  const auto* named = find(row.schema, row.name);
  if (!named) {
    return AsText(type);
  }
  type = static_cast<const PostgresOwn&>(*named->own).types.front();
  return named->columns.front().type;
}

duckdb::LogicalType ToPostgres(const duckdb::LogicalType& type) {
  if (type.HasBase()) {
    return ToPostgres(type.Base());
  }
  if (IsSame(type)) {
    return type;
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::FLOAT:
    case duckdb::LogicalTypeId::DOUBLE:
    case duckdb::LogicalTypeId::ENUM:
    case duckdb::LogicalTypeId::BLOB:
    case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::DECIMAL:
    case duckdb::LogicalTypeId::INTERVAL:
    case duckdb::LogicalTypeId::TIME:
    case duckdb::LogicalTypeId::TIME_TZ:
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
    case duckdb::LogicalTypeId::UUID:
    case duckdb::LogicalTypeId::VARCHAR:
    case duckdb::LogicalTypeId::GEOMETRY:
      return type;
    case duckdb::LogicalTypeId::LIST:
      return duckdb::LogicalType::LIST(
        ToPostgres(duckdb::ListType::GetChildType(type)));
    case duckdb::LogicalTypeId::STRUCT: {
      if (type.IsNamed()) {
        return type;
      }
      duckdb::child_list_t<duckdb::LogicalType> fields;
      fields.reserve(duckdb::StructType::GetChildCount(type));
      for (const auto& [name, field] :
           duckdb::StructType::GetChildTypes(type)) {
        fields.emplace_back(name, ToPostgres(field));
      }
      return duckdb::LogicalType::STRUCT(std::move(fields));
    }
    case duckdb::LogicalTypeId::TIMESTAMP_SEC:
    case duckdb::LogicalTypeId::TIMESTAMP_MS:
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
      return duckdb::LogicalType::TIMESTAMP;
    case duckdb::LogicalTypeId::TINYINT:
      return duckdb::LogicalType::SMALLINT;
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
      return duckdb::LogicalType::BIGINT;
    case duckdb::LogicalTypeId::UBIGINT:
      return duckdb::LogicalType::DECIMAL(20, 0);
    case duckdb::LogicalTypeId::HUGEINT:
      return duckdb::LogicalType::DOUBLE;
    default:
      return duckdb::LogicalType::VARCHAR;
  }
}

int32_t SridOf(const duckdb::LogicalType& type) {
  if (type.id() != duckdb::LogicalTypeId::GEOMETRY ||
      !duckdb::GeoType::HasCRS(type)) {
    return 0;
  }
  const std::string_view id = duckdb::GeoType::GetCRS(type).GetIdentifier();
  const auto colon = id.find(':');
  int32_t srid = 0;
  return colon != std::string_view::npos &&
             absl::SimpleAtoi(id.substr(colon + 1), &srid)
           ? std::max(srid, 0)
           : 0;
}

std::string PostgresTypeName(const duckdb::LogicalType& type) {
  if (type.HasBase()) {
    return PostgresTypeName(type.Base());
  }
  if (type.id() == duckdb::LogicalTypeId::GEOMETRY) {
    const auto srid = SridOf(type);
    return srid != 0 ? absl::StrCat("geometry(Geometry, ", srid, ")")
                     : "geometry";
  }
  if (type.BaseOid() == irs::pg::kChar) {
    return "\"char\"";
  }
  if (type.IsNamed()) {
    return type.Name();
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::FLOAT:
      return "real";
    case duckdb::LogicalTypeId::DOUBLE:
      return "double precision";
    case duckdb::LogicalTypeId::BLOB:
      return "bytea";
    case duckdb::LogicalTypeId::BIT:
      return "varbit";
    case duckdb::LogicalTypeId::LIST:
      return absl::StrCat(
        PostgresTypeName(duckdb::ListType::GetChildType(type)), "[]");
    case duckdb::LogicalTypeId::ENUM:
      ThrowUnnamed("enum type");
    case duckdb::LogicalTypeId::STRUCT:
      ThrowUnnamed("composite type");
    case duckdb::LogicalTypeId::MAP:
      ThrowUnnamed("map type");
    case duckdb::LogicalTypeId::UNION:
      ThrowUnnamed("union type");
    default:
      return type.ToString();
  }
}

std::string_view PostgresTypeName(std::string_view sql_name) noexcept {
  const auto it = absl::c_find_if(
    kSqlNames, [&](const SqlName& known) { return known.sql == sql_name; });
  return it == std::end(kSqlNames) ? sql_name : it->name;
}

std::optional<std::string_view> PostgresReadCast(
  const duckdb::LogicalType& type, const PostgresType& remote) {
  if (remote.read == PostgresType::Read::AsText) {
    return "::varchar";
  }
  if (remote.read == PostgresType::Read::Vector) {
    return "::real[]";
  }
  const auto* element = &remote;
  for (const auto* current = &type;
       current->id() == duckdb::LogicalTypeId::LIST &&
       element->read == PostgresType::Read::AsIs && !element->children.empty();
       current = &duckdb::ListType::GetChildType(*current)) {
    element = &element->children.front();
  }
  if (element->read == PostgresType::Read::AsText) {
    return "::varchar[]";
  }
  return HasText(remote) ? std::nullopt : std::optional{std::string_view{}};
}

bool ComparesAsText(uint32_t oid) noexcept {
  switch (oid) {
    case irs::pg::kText:
    case irs::pg::kVarchar:
    case irs::pg::kBpchar:
    case irs::pg::kName:
      return true;
    default:
      return false;
  }
}

bool KeyIsSentAsText(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::ENUM || type.IsNested();
}

bool WritesAsText(const duckdb::LogicalType& type, const PostgresType& remote) {
  if (remote.read == PostgresType::Read::AsText ||
      remote.read == PostgresType::Read::Vector ||
      remote.oid == irs::pg::kJsonb) {
    return true;
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::LIST: {
      if (remote.children.empty()) {
        return false;
      }
      const auto& element = duckdb::ListType::GetChildType(type);
      const auto& remote_element = remote.children.front();
      return (element.id() != duckdb::LogicalTypeId::LIST &&
              (remote_element.oid == 0 || IsRecord(element))) ||
             WritesAsText(element, remote_element);
    }
    case duckdb::LogicalTypeId::STRUCT: {
      if (const auto oid = irs::pg::Type2Oid(type); oid != irs::pg::kRecord) {
        return oid == irs::pg::kText;
      }
      const auto& fields = duckdb::StructType::GetChildTypes(type);
      if (remote.children.size() != fields.size()) {
        return true;
      }
      for (size_t i = 0; i != fields.size(); ++i) {
        const auto& field = fields[i].second;
        if (remote.children[i].oid == 0 || IsRecord(field) ||
            WritesAsText(field, remote.children[i])) {
          return true;
        }
      }
      return false;
    }
    default:
      return false;
  }
}

irs::pg::SerializationContext RemoteText(duckdb::ClientContext* context) {
  irs::pg::SerializationContext text{};
  if (context) {
    irs::pg::FillContext(*context, text);
  }
  text.extra_float_digits = 1;
  return text;
}

void CheckColumn(const catalog::RemoteObject& object, duckdb::column_t column,
                 const irs::pg::Field& field) {
  if (duckdb::IsVirtualColumn(column)) {
    return;
  }
  const auto& type = object.columns[column].type;
  const auto& known =
    static_cast<const PostgresOwn&>(*object.own).types[column];
  if (known.read == PostgresType::Read::AsText) {
    return;
  }
  PostgresType now;
  const bool same =
    known.oid == 0
      ? field.type >= kFirstOwnOid ||
          (known.read == PostgresType::Read::Vector &&
           field.type == irs::pg::Type2Oid(type))
      : FromPostgres(
          {
            .oid = field.type,
            .modifier = field.modifier,
            .dimensions = DimensionsOf(type),
          },
          now,
          [](std::string_view, std::string_view) { return nullptr; }) == type &&
          now.read == known.read;
  if (!same) {
    ThrowColumnChanged(object, static_cast<uint32_t>(column));
  }
}

irs::pg::RemoteType WireType(const PostgresType& type) {
  irs::pg::RemoteType wire{.oid = type.oid};
  wire.children.reserve(type.children.size());
  for (const auto& child : type.children) {
    wire.children.push_back(WireType(child));
  }
  return wire;
}

}  // namespace sdb::remote
