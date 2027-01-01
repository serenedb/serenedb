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

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/lookup.hpp"

namespace sdb::pg {
namespace {

SystemRows<ReplicationOrigin> LoadOrigins(duckdb::ClientContext& context) {
  return ReplicationOrigins(context);
}

constexpr auto kOrigin =
  Shape<kPgReplicationOriginSql, const ReplicationOrigin>(
    Col<"roident">(&ReplicationOrigin::id),
    Col<"roname">(&ReplicationOrigin::name));

}  // namespace

constinit const SystemTable gPgReplicationOrigin =
  SystemTableOf<ArrayTable<kOrigin, &LoadOrigins>>();

}  // namespace sdb::pg
