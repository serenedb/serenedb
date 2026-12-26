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

#include <cstdint>
#include <memory>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/oid.hpp"
#include "catalog/source.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/iceberg/catalog/iceberg_change.hpp"
#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/catalog/iceberg_session.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

struct RollbackData final : TableFunctionData {
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const sdb::catalog::RemoteObject> table;
  int64_t snapshot = 0;
};

struct Rollback {
  int64_t from = 0;
  int64_t to = 0;
};

constexpr std::tuple kColumns{
  Col{"previous_snapshot_id", &Rollback::from},
  Col{"current_snapshot_id", &Rollback::to},
};

std::unique_ptr<FunctionData> Bind(ClientContext&,
                                   TableFunctionBindInput& input) {
  const auto& snapshot = input.inputs[1];
  if (snapshot.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("iceberg_rollback_to_snapshot: snapshot_id cannot be NULL"));
  }
  auto table =
    sdb::remote::NamedIceberg(input, sdb::catalog::RemoteKind::Table);
  auto data = std::make_unique<RollbackData>();
  data->server = table.server->header.oid;
  data->table = std::move(table.object);
  data->snapshot =
    BigIntValue::Get(snapshot.DefaultCastAs(LogicalType::BIGINT));
  input.binder->GetStatementProperties().Writes(data->server);
  return data;
}

ListedRows<Rollback> RollBack(ClientContext& context,
                              TableFunctionInitInput& input) {
  const auto& data = downCast<RollbackData>(*input.bind_data);
  sdb::remote::IcebergCall iceberg{context, data.server};
  Rollback done{.to = data.snapshot};
  iceberg.session.ChangeTable(
    iceberg.call, *data.table, [&](sdb::remote::IcebergChange& change) {
      done.from = change.Metadata().current_snapshot_id.value_or(0);
      change.RollBackTo(data.snapshot);
    });
  return std::vector{done};
}

}  // namespace

void AddIcebergRollback(BuiltinFunctions& loader) {
  TableFunctionSet functions{"iceberg_rollback_to_snapshot"};
  for (const auto type : {LogicalTypeId::BIGINT, LogicalTypeId::UBIGINT}) {
    functions.AddFunction(ListingFunction<kColumns, RollBack, Bind>(
      functions.name, FunctionSignature{}
                        .AddPositionalOnly("table_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("snapshot_id", type)));
  }
  loader.AddFunction(std::move(functions));
}

}  // namespace duckdb
