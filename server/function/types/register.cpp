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

#include "server/function/types/register.hpp"

#include "server/database/config.hpp"
#include "server/catalog/types/hooks.hpp"
#include "server/function/types/bytea.hpp"
#include "server/function/types/char.hpp"
#include "server/function/types/float.hpp"
#include "server/function/types/function.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/mac.hpp"
#include "server/function/types/money.hpp"
#include "server/function/types/pg_lsn.hpp"
#include "server/function/types/range.hpp"
#include "server/function/types/tid.hpp"
#include "server/function/types/time_zone.hpp"
#include "server/function/types/vector.hpp"
#include "server/function/types/xml.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include <string>

#include "server/function/search/ts_query_codec.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/session.hpp"
#include "server/function/types/aclitem.hpp"
#include "server/function/types/domain.hpp"
#include "server/function/types/reg.hpp"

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
