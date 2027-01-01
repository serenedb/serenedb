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

#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/scalar/sequence/functions.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::AclMode;

struct SequenceBindData final : FunctionData {
  explicit SequenceBindData(catalog::ObjectPtr sequence)
    : sequence{std::move(sequence)} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<SequenceBindData>(sequence);
  }
  bool Equals(const FunctionData& other) const final {
    return sequence->header.oid ==
           downCast<SequenceBindData>(other).sequence->header.oid;
  }

  catalog::ObjectPtr sequence;
};

struct SequenceState final : FunctionLocalState {
  SequenceState(ClientContext& context, const catalog::Object& sequence)
    : context{context},
      sequence{sequence},
      cache{sdb::ConnectionContext::Get(context).Session().Sequences()} {}

  ClientContext& context;
  const catalog::Object& sequence;
  catalog::SequenceCache& cache;
};

struct Next {
  static constexpr std::string_view kName = "nextval";
  static constexpr AclMode kRights =
    AclMode::Usage | AclMode::Update | AclMode::Any;
  static constexpr bool kWrites = true;
};

struct Current {
  static constexpr std::string_view kName = "currval";
  static constexpr AclMode kRights =
    AclMode::Usage | AclMode::Select | AclMode::Any;
  static constexpr bool kWrites = false;
};

struct Set {
  static constexpr std::string_view kName = "setval";
  static constexpr AclMode kRights = AclMode::Update;
  static constexpr bool kWrites = true;
};

template<typename Op>
catalog::ObjectPtr FindSequence(BindScalarFunctionInput& input,
                                const Value& name) {
  auto& binder = input.GetBinder();
  if (name.type() == irs::pg::REGCLASS()) {
    const auto oid = static_cast<catalog::Oid>(BigIntValue::Get(name));
    const auto& found = binder.View().Find(oid);
    if (!found || !binder.GetLookup().SeesPlaceOf(*found)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                      ERR_MSG("could not open relation with OID ", oid));
    }
    return found;
  }
  const auto relation =
    binder.GetNamedRelation(StringValue::Get(name), AclMode::NoRights);
  const auto* local = std::get_if<catalog::LocalRelation>(&relation);
  if (!local) {
    return nullptr;
  }
  const auto& header = local->object->header;
  if (local->directory) {
    THROW_SQL_ERROR(
      ERR_CODE(Op::kWrites ? ERRCODE_READ_ONLY_SQL_TRANSACTION
                           : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("cannot execute ", Op::kName, "() on \"", header.name,
              "\" of another instance"));
  }
  return local->version->Find(header.oid);
}

template<typename Op>
std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
  const auto name = input.GetConstant(0);
  if (name.IsNull()) {
    return nullptr;
  }
  auto sequence = FindSequence<Op>(input, name);
  if (!sequence || sequence->header.kind != catalog::Kind::Sequence) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", sequence ? sequence->header.name : name.ToString(),
              "\" is not a sequence"));
  }
  auto& binder = input.GetBinder();
  static_cast<void>(binder.CheckRight(
    catalog::RunRole(binder.context, binder.GetRunScope().get()), *sequence,
    Op::kRights));
  return std::make_unique<SequenceBindData>(std::move(sequence));
}

template<typename Op>
std::unique_ptr<FunctionLocalState> Init(ExpressionState& state,
                                         const BoundFunctionExpression& call,
                                         FunctionData* bind_data) {
  if (!bind_data) {
    return nullptr;
  }
  auto& context = state.GetContext();
  const auto& view = sdb::ConnectionContext::Get(context).View();
  const auto& bound = downCast<SequenceBindData>(*bind_data).sequence;
  const auto& now = view.Find(bound->header.oid);
  const auto& sequence = now ? *now : *bound;
  catalog::Check(view, catalog::RunRole(context, call.Scope().get()), sequence,
                 Op::kRights)
    .Require();
  if (Op::kWrites &&
      sdb::ConnectionContext::Get(context).Transaction().ReadOnly() &&
      !catalog::IsSession(sequence.header.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot execute ", Op::kName, "() in a read-only transaction"));
  }
  return std::make_unique<SequenceState>(context, view.NewestOf(sequence));
}

SequenceState* StateOf(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  if (!downCast<BoundFunctionExpression>(state.expr).BindInfo()) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return nullptr;
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  return &downCast<SequenceState>(
    *ExecuteFunctionState::GetFunctionState(state));
}

void ExecuteNext(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto* sequence = StateOf(args, state, result);
  if (!sequence) {
    return;
  }
  const auto count = args.size();
  auto writer = FlatVector::Writer<int64_t>(result, count);
  const auto& definition = sequence->sequence.As<catalog::SequenceDefinition>();
  if (count == 1 || definition.cycle) {
    for (idx_t i = 0; i < count; ++i) {
      writer.WriteValue(
        sequence->cache.Next(sequence->context, sequence->sequence));
    }
    return;
  }
  catalog::SequenceRuns runs;
  sequence->cache.Next(sequence->context, sequence->sequence, count, runs);
  for (uint32_t run = 0; run < runs.size; ++run) {
    auto value = static_cast<uint64_t>(runs.runs[run].first);
    for (uint64_t i = 0; i < runs.runs[run].count; ++i) {
      writer.WriteValue(static_cast<int64_t>(value));
      value += static_cast<uint64_t>(definition.increment);
    }
  }
}

void ExecuteCurrent(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto* sequence = StateOf(args, state, result);
  if (!sequence) {
    return;
  }
  const auto value = sequence->cache.Current(sequence->sequence);
  auto writer = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); ++i) {
    writer.WriteValue(value);
  }
}

void ExecuteSet(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto* sequence = StateOf(args, state, result);
  if (!sequence) {
    return;
  }
  const auto values = args.data[1].Values<int64_t>();
  std::optional<VectorIterator<bool>> called;
  if (args.ColumnCount() == 3) {
    called.emplace(args.data[2].Values<bool>());
  }
  auto writer = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); ++i) {
    if (!values[i].IsValid() || (called && !(*called)[i].IsValid())) {
      writer.WriteNull();
      continue;
    }
    const auto value = values[i].GetValue();
    sequence->cache.Set(sequence->context, sequence->sequence, value,
                        !called || (*called)[i].GetValue());
    writer.WriteValue(value);
  }
}

void Serialize(Serializer& serializer, const optional_ptr<FunctionData> data,
               const BoundScalarFunction&) {
  serializer.WritePropertyWithDefault<catalog::Oid>(
    100, "sequence",
    data ? downCast<SequenceBindData>(*data).sequence->header.oid : 0);
}

std::unique_ptr<FunctionData> Deserialize(Deserializer& deserializer,
                                          BoundScalarFunction&) {
  const auto oid =
    deserializer.ReadPropertyWithDefault<catalog::Oid>(100, "sequence");
  if (!oid) {
    return nullptr;
  }
  return std::make_unique<SequenceBindData>(
    sdb::ConnectionContext::Get(deserializer.Get<ClientContext&>())
      .View()
      .Find(oid));
}

template<typename Op>
ScalarFunctionSet MakeFunctions(const scalar_function_t& execute) {
  ScalarFunctionSet functions{Op::kName};
  const LogicalType names[] = {LogicalType::VARCHAR, irs::pg::REGCLASS()};
  for (const auto& name : names) {
    ScalarFunction function{
      Op::kName, {}, LogicalType::BIGINT, execute, Bind<Op>};
    function.GetSignature().AddParameter("sequence_name", name);
    function.SetSerializeCallback(Serialize);
    function.SetDeserializeCallback(Deserialize);
    function.SetInitStateCallback(Init<Op>);
    function.SetVolatile();
    function.SetFallible();
    function.SetRequiresOrderedExecution(Op::kWrites);
    if constexpr (std::is_same_v<Op, Set>) {
      function.GetSignature().AddParameter("value", LogicalType::BIGINT);
      functions.AddFunction(function);
      function.GetSignature().AddParameter("is_called", LogicalType::BOOLEAN);
    }
    functions.AddFunction(std::move(function));
  }
  return functions;
}

}  // namespace

ScalarFunctionSet NextvalFun::GetFunctions() {
  return MakeFunctions<Next>(ExecuteNext);
}

ScalarFunctionSet CurrvalFun::GetFunctions() {
  return MakeFunctions<Current>(ExecuteCurrent);
}

ScalarFunctionSet SetvalFun::GetFunctions() {
  return MakeFunctions<Set>(ExecuteSet);
}

}  // namespace duckdb
