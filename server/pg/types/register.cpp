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

#include "pg/types/register.hpp"

#include <iresearch/pg/types/bytea.hpp>
#include <iresearch/pg/types/char.hpp>
#include <iresearch/pg/types/float.hpp>
#include <iresearch/pg/types/function.hpp>
#include <iresearch/pg/types/geometric.hpp>
#include <iresearch/pg/types/geometry_casts.hpp>
#include <iresearch/pg/types/mac.hpp>
#include <iresearch/pg/types/money.hpp>
#include <iresearch/pg/types/pg_lsn.hpp>
#include <iresearch/pg/types/range.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/pg/types/time_zone.hpp>
#include <iresearch/pg/types/vector.hpp>
#include <iresearch/pg/types/xml.hpp>
#include <utility>

#include "pg/types/aclitem.hpp"
#include "pg/types/domain.hpp"
#include "pg/types/reg.hpp"

namespace sdb::pg {

void RegisterTypes(duckdb::BuiltinFunctions& loader) {
  auto& casts = loader.Casts();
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
  irs::pg::RegisterGeometryCasts(casts);
  irs::pg::RegisterTimeZoneAbbreviations();
  RegisterDomain(casts);
  irs::pg::RegisterFunctions(loader, std::move(functions));
}

}  // namespace sdb::pg
