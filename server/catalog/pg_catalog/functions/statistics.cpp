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

#include "iresearch/vector/executor/unary.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/session/progress/registry.hpp"
#include "server/storage/store.hpp"

using sdb::catalog::Kind;

namespace sdb::pg {
namespace {

int64_t LiveTuples(const Session& session, uint64_t oid) {
  const auto* table = FindShown(session, oid, Kind::Table);
  return table
           ? static_cast<int64_t>(table->RunningAs<search::Store>().LiveDocs())
           : 0;
}

void BackendsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  const auto backends = ProgressRegistry::Instance().BackendsPerDatabase();
  duckdb::UnaryExecutor::Execute<int64_t, int32_t>(
    args.data[0], result, args.size(), [&](int64_t oid) -> int32_t {
      const auto it = backends.find(oid);
      return it != backends.end() &&
                 FindShown(session, static_cast<uint64_t>(oid), Kind::Database)
               ? it->second
               : 0;
    });
}

template<auto Field>
int64_t DatabaseCounter(const Session& session, uint64_t oid) {
  return FindShown(session, oid, Kind::Database)
           ? ProgressRegistry::Instance().GetDatabaseStats(
               static_cast<int64_t>(oid)).*
               Field
           : 0;
}

double SessionMillis(const Session& session, uint64_t oid) {
  return static_cast<double>(
           DatabaseCounter<&DatabaseStats::session_time_us>(session, oid)) /
         1000.0;
}

std::unique_ptr<duckdb::Expression> BindNotRestored(
  duckdb::FunctionBindExpressionInput&) {
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::BOOLEAN(false));
}

duckdb::ScalarFunction NotRestored() {
  const duckdb::LogicalType any{duckdb::LogicalType::ANY};
  duckdb::ScalarFunction function{{any}, duckdb::LogicalType::BOOLEAN, nullptr};
  function.GetSignature().AddArgs("kwargs", any);
  function.SetBindExpressionCallback(BindNotRestored);
  return function;
}

}  // namespace

void RegisterStatisticsFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto oid = irs::pg::OID();
  const auto nothing = irs::pg::VOID();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  const auto int4 = duckdb::LogicalType::INTEGER;
  const auto int8 = duckdb::LogicalType::BIGINT;
  const auto float8 = duckdb::LogicalType::DOUBLE;

  RegisterScalars(
    loader,
    {
      {"pg_stat_get_live_tuples", Scalar<&LiveTuples>({oid}, int8)},
      {"pg_stat_get_db_numbackends",
       SessionScalar({oid}, int4, BackendsFunction)},
      {"pg_stat_get_db_xact_commit",
       Scalar<&DatabaseCounter<&DatabaseStats::xact_commit>>({oid}, int8)},
      {"pg_stat_get_db_xact_rollback",
       Scalar<&DatabaseCounter<&DatabaseStats::xact_rollback>>({oid}, int8)},
      {"pg_stat_get_db_sessions",
       Scalar<&DatabaseCounter<&DatabaseStats::sessions>>({oid}, int8)},
      {"pg_stat_get_db_session_time", Scalar<&SessionMillis>({oid}, float8)},
      {"pg_clear_relation_stats", NullScalar({text, text}, nothing), VOLATILE},
      {"pg_clear_attribute_stats",
       NullScalar({text, text, text, boolean}, nothing), VOLATILE},
      {"pg_restore_relation_stats", NotRestored(), VOLATILE},
      {"pg_restore_attribute_stats", NotRestored(), VOLATILE},
    });
}

}  // namespace sdb::pg
