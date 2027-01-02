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

#include <utility>

#include "server/function/scalar/generic/common.hpp"
#include "server/function/types/aclitem.hpp"
#include "server/function/types/bytea.hpp"
#include "server/function/types/char.hpp"
#include "server/function/types/domain.hpp"
#include "server/function/types/float.hpp"
#include "server/function/types/function.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/geometry_casts.hpp"
#include "server/function/types/mac.hpp"
#include "server/function/types/money.hpp"
#include "server/function/types/pg_lsn.hpp"
#include "server/function/types/range.hpp"
#include "server/function/types/reg.hpp"
#include "server/function/types/tid.hpp"
#include "server/function/types/time_zone.hpp"
#include "server/function/types/vector.hpp"
#include "server/function/types/xml.hpp"

namespace sdb::pg {

void RegisterTypes(duckdb::BuiltinFunctions& loader) {
  auto& casts = duckdb::CastFunctionSet::Get();
  irs::pg::Functions functions;
  RegisterRegTypes(casts);
  irs::pg::RegisterPgLsn(casts, functions);
  irs::pg::RegisterBytea(casts);
  RegisterAclitem(casts);
  irs::pg::RegisterChar(casts, functions);
  irs::pg::RegisterFloat(casts);
  irs::pg::RegisterVectors(casts);
  irs::pg::RegisterTid(casts);
  irs::pg::RegisterMacaddr(casts, functions);
  irs::pg::RegisterMoney(casts, functions);
  irs::pg::RegisterXml(casts, functions);
  irs::pg::RegisterRange(casts, functions);
  irs::pg::RegisterGeometric(casts, functions);
  irs::pg::RegisterGeometryCasts(casts);
  irs::pg::RegisterTimeZoneAbbreviations();
  RegisterDomain(casts);
  duckdb::ExportAggregateFunction::RegisterCasts(casts);
  irs::pg::RegisterFunctions(loader, std::move(functions));
}

}  // namespace sdb::pg
