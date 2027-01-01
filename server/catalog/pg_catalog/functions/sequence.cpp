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

#include "server/catalog/sequence.hpp"

#include <optional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::AclMode;
using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

bool HasAny(const Session& session, const Object& relation, AclMode modes) {
  return static_cast<bool>(
    Check(session.View(), session.Role(), relation, modes | AclMode::Any));
}

std::optional<int64_t> LastValue(const Session& session, uint64_t oid) {
  const auto relation = FindRelation(session, oid);
  if (!relation) {
    return std::nullopt;
  }
  const auto& object = *relation.object;
  if (relation.key || object.header.kind != Kind::Sequence) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", NameOf(relation), "\" is not a sequence"));
  }
  if (!HasAny(session, object, AclMode::Select | AclMode::Usage)) {
    return std::nullopt;
  }
  const auto value =
    session.View().NewestOf(object).RunningAs<catalog::Counter>().Value();
  return value.called ? std::optional{value.last} : std::nullopt;
}

int64_t LastValueOfSession(const Session& session) {
  auto& context = *session.context;
  const auto& sequences = ConnectionContext::Get(context).Session().Sequences();
  const auto value = sequences.Last(context);
  Check(session.View(), session.Role(),
        session.View().Get(sequences.LastUsed()),
        AclMode::Select | AclMode::Usage | AclMode::Any)
    .Require();
  return value;
}

template<auto Write, typename... Fields>
void RecordFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  auto writer = duckdb::FlatVector::Writer<duckdb::VectorStructType<Fields...>>(
    result, args.size());
  for (const auto oid : args.data[0].Values<int64_t>()) {
    if (oid.IsValid()) {
      Write(session, oid.GetValue(), writer);
    } else {
      writer.WriteNull();
    }
  }
}

constexpr auto kWriteData = [](const Session& session, int64_t oid,
                               auto& writer) {
  const auto* sequence =
    FindShown(session, static_cast<uint64_t>(oid), Kind::Sequence);
  writer.WriteValue([&](auto& last_value, auto& is_called) {
    if (!sequence || !HasAny(session, *sequence, AclMode::Select)) {
      last_value.WriteNull();
      is_called.WriteNull();
      return;
    }
    const auto value =
      session.View().NewestOf(*sequence).RunningAs<catalog::Counter>().Value();
    last_value.WriteValue(value.last);
    is_called.WriteValue(value.called);
  });
};

const catalog::SequenceDefinition& ParametersOf(const Session& session,
                                                int64_t oid) {
  const auto relation = FindRelation(session, static_cast<uint64_t>(oid));
  if (!relation) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("relation with OID ", oid, " does not exist"));
  }
  const auto& object = *relation.object;
  const auto* sequence =
    relation.key ? nullptr : object.If<catalog::SequenceDefinition>();
  if (!sequence) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("cache lookup failed for sequence ", oid));
  }
  Check(session.View(), session.Role(), object,
        AclMode::Select | AclMode::Update | AclMode::Usage | AclMode::Any)
    .Require();
  return *sequence;
}

constexpr auto kWriteParameters = [](const Session& session, int64_t oid,
                                     auto& writer) {
  const auto& sequence = ParametersOf(session, oid);
  writer.WriteValue([&](auto& start, auto& minimum, auto& maximum,
                        auto& increment, auto& cycle, auto& cache,
                        auto& data_type) {
    start.WriteValue(sequence.start);
    minimum.WriteValue(sequence.min);
    maximum.WriteValue(sequence.max);
    increment.WriteValue(sequence.increment);
    cycle.WriteValue(sequence.cycle);
    cache.WriteValue(static_cast<int64_t>(sequence.cache));
    data_type.WriteValue(
      static_cast<int64_t>(irs::pg::CatalogTypeOid(sequence.type)));
  });
};

}  // namespace

void RegisterSequenceFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto oid = irs::pg::OID();
  const auto regclass = irs::pg::REGCLASS();
  const auto int8 = duckdb::LogicalType::BIGINT;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  auto data = SessionScalar(
    {regclass},
    duckdb::LogicalType::STRUCT({{"last_value", int8}, {"is_called", boolean}}),
    RecordFunction<kWriteData, int64_t, bool>);
  data.GetSignature().SetRecordResult();
  auto parameters =
    SessionScalar({oid},
                  duckdb::LogicalType::STRUCT({
                    {"start_value", int8},
                    {"minimum_value", int8},
                    {"maximum_value", int8},
                    {"increment", int8},
                    {"cycle_option", boolean},
                    {"cache_size", int8},
                    {"data_type", oid},
                  }),
                  RecordFunction<kWriteParameters, int64_t, int64_t, int64_t,
                                 int64_t, bool, int64_t, int64_t>);
  parameters.GetSignature().SetRecordResult();
  RegisterScalars(loader, {
                            {.name = "pg_sequence_last_value",
                             .function = Scalar<&LastValue>({regclass}, int8),
                             .stability = VOLATILE,
                             .fallible = true},
                            {.name = "lastval",
                             .function = Scalar<&LastValueOfSession>({}, int8),
                             .stability = VOLATILE,
                             .fallible = true},
                            {"pg_get_sequence_data", std::move(data), VOLATILE},
                            {.name = "pg_sequence_parameters",
                             .function = std::move(parameters),
                             .fallible = true},
                          });
}

}  // namespace sdb::pg
