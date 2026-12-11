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

#include "pg/types/register.h"

#include <iresearch/main/config.hpp>
#include <iresearch/pg/hooks.hpp>
#include <iresearch/pg/types/bytea.hpp>
#include <iresearch/pg/types/char.hpp>
#include <iresearch/pg/types/float.hpp>
#include <iresearch/pg/types/function.hpp>
#include <iresearch/pg/types/geometric.hpp>
#include <iresearch/pg/types/mac.hpp>
#include <iresearch/pg/types/money.hpp>
#include <iresearch/pg/types/pg_lsn.hpp>
#include <iresearch/pg/types/range.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/pg/types/time_zone.hpp>
#include <iresearch/pg/types/vector.hpp>
#include <iresearch/pg/types/xml.hpp>
#include <string>

#include "connector/functions/ts_query_codec.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/utils/session.h"
#include "pg/types/aclitem.h"
#include "pg/types/reg.h"

namespace sdb::pg {

void RegisterTypes(duckdb::DatabaseInstance& db) {
  SetHooks({
    .find_type =
      [](duckdb::idx_t nsp, std::string_view name) {
        return FindBuiltinType(nsp, name);
      },
    .open_session = [](duckdb::ClientContext* context) -> const Session* {
      return new Session{MakeSession(context)};
    },
    .close_session = [](const Session* session) { delete session; },
    .reg_out = &RegOut,
    .reg_in =
      [](duckdb::ClientContext& context, RegKind kind, std::string_view text) {
        return *RegIn(MakeSession(&context), kind, text, nullptr);
      },
    .type_name =
      [](duckdb::ClientContext& context, uint64_t oid) {
        return std::string{
          AsView(FormatTypeOut(MakeSession(&context), oid, std::nullopt))};
      },
    .is_tsquery = &connector::IsTSQueryStructType,
    .tsquery_out = &connector::WriteTSQueryRowText,
    .tsquery_in =
      [](duckdb::Vector& out, duckdb::idx_t row, std::string_view text) {
        connector::WriteTSQueryRow(
          out, row, connector::TSQueryPartsForType(out.GetType(), text));
      },
    .tsquery_value = &connector::MakeTSQueryValue,
  });
  auto& casts = duckdb::DBConfig::GetConfig(db).GetCastFunctions();
  Functions functions;
  RegisterRegTypes(casts);
  RegisterPgLsn(casts, functions);
  RegisterBytea(casts);
  RegisterAclitem(casts);
  RegisterChar(casts);
  RegisterFloat(casts);
  RegisterVectors(casts);
  RegisterTid(casts);
  RegisterMacaddr(casts, functions);
  RegisterMoney(casts, functions);
  RegisterXml(casts, functions);
  RegisterRange(casts, functions);
  RegisterGeometric(casts, functions);
  RegisterTimeZoneAbbreviations();
  RegisterFunctions(db, std::move(functions));
}

}  // namespace sdb::pg
