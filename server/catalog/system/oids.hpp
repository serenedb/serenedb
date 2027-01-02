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

#pragma once

#include <array>
#include <cstdint>
#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "server/catalog/types/oids.hpp"

namespace sdb::pg {

inline constexpr int32_t kSqlAsciiEncoding = 0;
inline constexpr int32_t kUtf8Encoding = 6;
inline constexpr int32_t kLatin1Encoding = 8;

#include "server/catalog/system/generated/catalog_oids.gen.inc"

inline constexpr duckdb::idx_t kPgAmInverted = irs::pg::kMinFork + 300;
inline constexpr duckdb::idx_t kPgAmIResearch = irs::pg::kMinFork + 301;

inline constexpr duckdb::idx_t kPgOpclassIvf = irs::pg::kMinSystem + 200;
inline constexpr duckdb::idx_t kPgOpclassIncluded = irs::pg::kMinSystem + 201;
inline constexpr duckdb::idx_t kPgOpclassHnsw = irs::pg::kMinSystem + 202;
inline constexpr duckdb::idx_t kPgOpclassGeo = irs::pg::kMinSystem + 203;

inline constexpr duckdb::idx_t kSdbFlagsTable = irs::pg::kMinSystem + 400;
inline constexpr duckdb::idx_t kSdbMetricsTable = irs::pg::kMinSystem + 401;
inline constexpr duckdb::idx_t kSdbProgressTable = irs::pg::kMinSystem + 402;
inline constexpr duckdb::idx_t kPgStatProgressCreateTableAsView =
  irs::pg::kMinSystem + 403;
inline constexpr duckdb::idx_t kSdbLicensesTable = irs::pg::kMinSystem + 404;
inline constexpr duckdb::idx_t kSdbContributorsTable =
  irs::pg::kMinSystem + 405;
inline constexpr duckdb::idx_t kPgStatProgressCreateTableAsRule =
  irs::pg::kMinSystem + 406;
inline constexpr duckdb::idx_t kSdbMergesTable = irs::pg::kMinSystem + 407;
inline constexpr duckdb::idx_t kSdbMergesHistoryTable =
  irs::pg::kMinSystem + 408;
inline constexpr duckdb::idx_t kGeometryColumnsView = irs::pg::kMinSystem + 409;
inline constexpr duckdb::idx_t kGeometryColumnsRule = irs::pg::kMinSystem + 410;
inline constexpr duckdb::idx_t kGeographyColumnsView =
  irs::pg::kMinSystem + 411;
inline constexpr duckdb::idx_t kGeographyColumnsRule =
  irs::pg::kMinSystem + 412;
inline constexpr duckdb::idx_t kSpatialRefSysView = irs::pg::kMinSystem + 413;
inline constexpr duckdb::idx_t kSpatialRefSysRule = irs::pg::kMinSystem + 414;

inline constexpr std::array kForeignDataWrappers{
  irs::pg::SystemObject{irs::pg::kMinSystem + 500, "clickhouse_fdw"},
  irs::pg::SystemObject{irs::pg::kMinSystem + 501, "iceberg_fdw"},
  irs::pg::SystemObject{irs::pg::kMinSystem + 502, "postgres_fdw"},
  irs::pg::SystemObject{irs::pg::kMinSystem + 504, "serenedb_fdw"},
};

struct SystemLanguage {
  duckdb::idx_t oid;
  std::string_view name;
  bool trusted;
  duckdb::idx_t validator;
};

inline constexpr std::array kSystemLanguages{
  SystemLanguage{kPgInternalLanguage, "internal", false,
                 kPgInternalLanguageValidator},
  SystemLanguage{kPgSqlLanguage, "sql", true, kPgSqlLanguageValidator},
};

struct SystemAccessMethod {
  duckdb::idx_t oid;
  std::string_view name;
  char type;
  duckdb::idx_t handler;
};

inline constexpr std::array kSystemAccessMethods{
  SystemAccessMethod{kPgAmHeap, "heap", 't', kPgAmHeapHandler},
  SystemAccessMethod{kPgAmInverted, "inverted", 'i', irs::pg::kInvalidOid},
  SystemAccessMethod{kPgAmIResearch, "iresearch", 't', irs::pg::kInvalidOid},
};

inline constexpr duckdb::idx_t kFirstBuiltinFunction = 65536;

}  // namespace sdb::pg
