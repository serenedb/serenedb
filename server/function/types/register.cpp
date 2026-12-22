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
#include <iresearch/utils/down_cast.hpp>
#include <string>

#include "connector/functions/ts_query_codec.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/utils/session.h"
#include "pg/types/aclitem.h"
#include "pg/types/domain.h"
#include "pg/types/reg.h"

namespace sdb::pg {
namespace {

struct HookSession final : irs::pg::CatalogSession {
  explicit HookSession(Session session) : session{std::move(session)} {}

  Session session;
};

}  // namespace

void RegisterTypes(duckdb::DatabaseInstance& db) {
  irs::pg::SetHooks({
    .find_type =
      [](duckdb::idx_t nsp, std::string_view name) {
        return FindBuiltinType(nsp, name);
      },
    .open_session = [](duckdb::ClientContext* context) -> irs::pg::SessionPtr {
      return std::make_unique<HookSession>(MakeSession(context));
    },
    .reg_out =
      [](const irs::pg::CatalogSession& session, irs::pg::RegKind kind,
         uint64_t oid) {
        return RegOut(irs::utils::downCast<HookSession>(session).session, kind,
                      oid);
      },
    .reg_in =
      [](duckdb::ClientContext& context, irs::pg::RegKind kind,
         std::string_view text) {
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
  irs::pg::Functions functions;
  RegisterRegTypes(casts);
  irs::pg::RegisterPgLsn(casts, functions);
  irs::pg::RegisterBytea(casts);
  RegisterAclitem(casts);
  irs::pg::RegisterChar(casts);
  irs::pg::RegisterFloat(casts);
  irs::pg::RegisterVectors(casts);
  irs::pg::RegisterTid(casts);
  irs::pg::RegisterMacaddr(casts, functions);
  irs::pg::RegisterMoney(casts, functions);
  irs::pg::RegisterXml(casts, functions);
  irs::pg::RegisterRange(casts, functions);
  irs::pg::RegisterGeometric(casts, functions);
  irs::pg::RegisterTimeZoneAbbreviations();
  RegisterDomain(casts);
  irs::pg::RegisterFunctions(db, std::move(functions));
}

}  // namespace sdb::pg
