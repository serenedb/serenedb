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

#include <absl/algorithm/container.h>

#include <optional>

#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/pg_catalog/functions/format_type.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/oids.hpp"

using sdb::catalog::Kind;

namespace sdb::pg {
namespace {

std::optional<int32_t> IndexPosition(const Session& session, uint64_t oid,
                                     int16_t attnum) {
  const auto index = FindRelation(session, oid);
  if (!index) {
    return std::nullopt;
  }
  const auto position = [&](const auto& attnums) -> std::optional<int32_t> {
    const auto it = absl::c_find(attnums, attnum);
    return it == attnums.end()
             ? std::nullopt
             : std::optional{static_cast<int32_t>(it - attnums.begin()) + 1};
  };
  const auto& object = *index.object;
  if (index.key) {
    return position(
      AttnumsOf(object.As<catalog::TableDefinition>(), index.key->columns));
  }
  return object.header.kind == Kind::Index
           ? position(
               IndexAttnums(object, session.View().Get(object.header.parent)))
           : std::nullopt;
}

}  // namespace

void RegisterInformationSchemaFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto oid = irs::pg::OID();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto int2 = duckdb::LogicalType::SMALLINT;
  const auto int4 = duckdb::LogicalType::INTEGER;
  auto schema =
    loader.InSchema(static_cast<catalog::Oid>(irs::pg::kPgInformationSchema));
  RegisterScalars(
    schema, {
              {"_pg_char_max_length", Scalar<&CharMaxLength>({oid, int4}, int4),
               CONSISTENT},
              {"_pg_char_octet_length",
               Scalar<&CharOctetLength>({oid, int4}, int4), CONSISTENT},
              {"_pg_numeric_precision",
               Scalar<&NumericPrecision>({oid, int4}, int4), CONSISTENT},
              {"_pg_numeric_precision_radix",
               Scalar<&NumericPrecisionRadix>({oid, int4}, int4), CONSISTENT},
              {"_pg_numeric_scale", Scalar<&NumericScale>({oid, int4}, int4),
               CONSISTENT},
              {"_pg_datetime_precision",
               Scalar<&DatetimePrecision>({oid, int4}, int4), CONSISTENT},
              {"_pg_interval_type", Scalar<&IntervalType>({oid, int4}, text),
               CONSISTENT, true},
              {"_pg_index_position", Scalar<&IndexPosition>({oid, int2}, int4)},
            });
}

}  // namespace sdb::pg
