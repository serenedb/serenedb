////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/deserializer.hpp"
#include "iresearch/utils/json/serializer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/planner.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

struct SerializeOptions final : FunctionData {
  bool skip_null = false;
  bool skip_empty = false;
  bool skip_default = false;
  bool format = false;
  bool optimize = false;

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<SerializeOptions>(*this);
  }
  bool Equals(const FunctionData& other) const final {
    const auto& options = downCast<SerializeOptions>(other);
    return skip_null == options.skip_null && skip_empty == options.skip_empty &&
           skip_default == options.skip_default && format == options.format &&
           optimize == options.optimize;
  }
};

std::unique_ptr<FunctionData> BindSerialize(BindScalarFunctionInput& input) {
  auto options = std::make_unique<SerializeOptions>();
  bool* const values[]{
    &options->skip_null, &options->skip_empty, &options->skip_default,
    &options->format,    &options->optimize,
  };
  for (idx_t i = 1; i < input.GetArguments().size(); i++) {
    *values[i - 1] = BooleanValue::Get(input.GetConstant(i));
  }
  return options;
}

ScalarFunction SerializeFunction(std::string_view name,
                                 scalar_function_t function) {
  ScalarFunction func(Identifier{name}, {}, LogicalType::JSON(),
                      std::move(function), BindSerialize, nullptr,
                      JSONFunctionLocalState::Init);
  func.GetSignature()
    .AddParameter("sql", LogicalType::VARCHAR)
    .AddParameter("skip_null", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_empty", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_default", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("format", LogicalType::BOOLEAN, Value::BOOLEAN(false));
  return func;
}

template<typename F>
void SerializeStatements(DataChunk& args, ExpressionState& state,
                         Vector& result, std::string_view name, F&& serialize) {
  auto& arena = JSONFunctionLocalState::ResetAndGet(state).arena;
  const auto& options = downCast<SerializeOptions>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());

  JSONBuilder builder(arena);
  JSONStringWriter writer(options.format ? JSONCommon::WRITE_PRETTY_FLAG
                                         : JSONCommon::WRITE_FLAG);
  const auto write = [&](auto& tree) {
    writer.Value(*JsonSerializer::Serialize(tree, builder, options.skip_null,
                                            options.skip_empty,
                                            options.skip_default));
  };
  const ParserOptions parsing{
    .division = Settings::Get<IntegerDivisionSetting>(state.GetContext())
                  ? Division::Whole
                  : Division::BySetting,
    .context = state.GetContext(),
  };
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t input) {
      return JSONCommon::WriteTo(result, input.GetSize(), writer, [&] {
        try {
          Parser parser{parsing};
          parser.ParseQuery(input.AsView());

          writer.StartObject();
          writer.Key("error");
          writer.Boolean(false);
          writer.Key(name);
          writer.StartArray();
          for (auto& statement : parser.statements) {
            serialize(statement, options, write);
          }
          writer.EndArray();
          writer.EndObject();
        } catch (const irs::SqlError& ex) {
          WriteJSONError(writer, ex.Error());
        }
      });
    });
}

void SerializeSqlFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  SerializeStatements(
    args, state, result, "statements",
    [](std::unique_ptr<SQLStatement>& statement, const SerializeOptions&,
       const auto& write) {
      if (statement->type != StatementType::SELECT_STATEMENT) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Only SELECT statements can be serialized to json!"));
      }
      write(downCast<SelectStatement>(*statement));
    });
}

void CheckSerializable(const LogicalOperator& op) {
  for (const auto& child : op.children) {
    CheckSerializable(*child);
  }
  if (!op.SupportSerialization()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Operator '", magic_enum::enum_name(op.type),
                            "' does not support serialization"));
  }
}

void SerializePlanFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& context = state.GetContext();
  SerializeStatements(
    args, state, result, "plans",
    [&](std::unique_ptr<SQLStatement>& statement,
        const SerializeOptions& options, const auto& write) {
      Planner planner(context);
      planner.CreatePlan(std::move(statement));
      auto plan = std::move(planner.plan);
      if (!plan) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Cannot serialize the plan of a statement with parameters"));
      }
      if (options.optimize && plan->RequireOptimizer()) {
        Optimizer optimizer(*planner.binder, context);
        plan = optimizer.Optimize(std::move(plan));
      }
      plan->ResolveOperatorTypes();

      ColumnBindingResolver resolver;
      LogicalPlanVerifier::Verify(*plan);
      resolver.VisitOperator(*plan);

      CheckSerializable(*plan);
      write(*plan);
    });
}

}  // namespace

ScalarFunctionSet JSONFunctions::GetSerializeSqlFunction() {
  return ScalarFunctionSet{
    SerializeFunction("json_serialize_sql", SerializeSqlFunction)};
}

ScalarFunctionSet JSONFunctions::GetSerializePlanFunction() {
  auto func = SerializeFunction("json_serialize_plan", SerializePlanFunction);
  func.GetSignature().AddParameter("optimize", LogicalType::BOOLEAN,
                                   Value::BOOLEAN(false));
  func.required_capability = RoleCapability::Superuser;
  return ScalarFunctionSet{std::move(func)};
}

//----------------------------------------------------------------------
// JSON DESERIALIZE
//----------------------------------------------------------------------
static std::vector<std::unique_ptr<SelectStatement>> DeserializeSelectStatement(
  string_t input, JSONTreeParser& parser) {
  auto& root = JSONCommon::ReadDocument(parser, input);
  auto err = root.Get("error");
  if (err && err->type == JSONValueType::BOOLEAN && err->boolean) {
    auto err_type = root.Get("error_type");
    auto err_msg = root.Get("error_message");
    if (err_type && err_msg && err_type->type == JSONValueType::STRING &&
        err_msg->type == JSONValueType::STRING) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Error parsing json: ", err_type->GetString(),
                              ": ", err_msg->GetString()));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Error parsing json, expected error property to "
                            "contain 'error_type' and 'error_message'"));
  }

  auto statements = root.Get("statements");
  if (!statements || statements->type != JSONValueType::ARRAY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Error parsing json: no statements array"));
  }
  if (statements->size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Error parsing json: no statements"));
  }

  std::vector<std::unique_ptr<SelectStatement>> result;
  result.reserve(statements->size);

  for (auto& stmt_json : statements->Elements()) {
    if (!stmt_json.Get("node")) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Error parsing json: no select node found in json"));
    }
    JsonDeserializer deserializer(&stmt_json, JsonDocumentSource::INPUT);
    auto& statement =
      result.emplace_back(SelectStatement::Deserialize(deserializer));
    sdb::catalog::VisitTree(
      *statement->node,
      {
        .expression =
          [](ParsedExpression& node) {
            if (node.GetExpressionClass() == ExpressionClass::FUNCTION) {
              auto& call = downCast<FunctionExpression>(node);
              if (call.IsDivisionBySetting()) {
                call.reference.builtin = sdb::catalog::Kind::ScalarFunction;
              }
            }
          },
        .relation = [](std::unique_ptr<TableRef>&) {},
        .query = [](QueryNode&) {},
      });
  }

  return result;
}

//----------------------------------------------------------------------
// JSON DESERIALIZE SQL FUNCTION
//----------------------------------------------------------------------
static void JsonDeserializeFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  auto& local_state = JSONFunctionLocalState::ResetAndGet(state);
  const auto& inputs = args.data[0];

  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    inputs, result, [&](string_t input) {
      auto stmts = DeserializeSelectStatement(input, local_state.parser);
      // Combine all statements into a single semicolon separated string
      return heap.AddString(absl::StrJoin(stmts, "; ", ToStringFormatter()));
    });
}

ScalarFunctionSet JSONFunctions::GetDeserializeSqlFunction() {
  ScalarFunctionSet set("json_deserialize_sql");
  auto function =
    ScalarFunction({}, LogicalType::VARCHAR, JsonDeserializeFunction, nullptr,
                   nullptr, JSONFunctionLocalState::Init);
  function.GetSignature().AddParameter("json", LogicalType::JSON());
  function.SetFallible();
  set.AddFunction(std::move(function));
  return set;
}

//----------------------------------------------------------------------
// JSON EXECUTE SERIALIZED SQL (PRAGMA)
//----------------------------------------------------------------------
static std::string ExecuteJsonSerializedSqlPragmaFunction(
  ClientContext&, const FunctionParameters& parameters) {
  JSONTreeParser parser(JSONCommon::READ_FLAG);

  if (parameters.values[0].IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("json_execute_serialized_sql cannot execute NULL plan"));
  }

  auto input = parameters.values[0].GetValueUnsafe<string_t>();
  auto stmts = DeserializeSelectStatement(input, parser);
  if (stmts.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "json_execute_serialized_sql pragma expects exactly one statement"));
  }
  return stmts[0]->ToString();
}

PragmaFunctionSet JSONFunctions::GetExecuteJsonSerializedSqlPragmaFunction() {
  return PragmaFunctionSet(PragmaFunction(
    "json_execute_serialized_sql", ExecuteJsonSerializedSqlPragmaFunction,
    FunctionSignature().AddPositionalOnly("serialized_sql",
                                          LogicalType::VARCHAR)));
}

//----------------------------------------------------------------------
// JSON EXECUTE SERIALIZED SQL (TABLE FUNCTION)
//----------------------------------------------------------------------
static std::unique_ptr<TableRef> ExecuteJsonSerializedSqlBindReplace(
  ClientContext&, TableFunctionBindInput& input) {
  JSONTreeParser parser(JSONCommon::READ_FLAG);

  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("json_execute_serialized_sql cannot execute NULL plan"));
  }
  const auto& serialized = StringValue::Get(input.inputs[0]);
  auto stmts = DeserializeSelectStatement(serialized, parser);
  if (stmts.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("json_execute_serialized_sql expects exactly one statement"));
  }
  return std::make_unique<SubqueryRef>(std::move(stmts[0]));
}

TableFunctionSet JSONFunctions::GetExecuteJsonSerializedSqlFunction() {
  TableFunction func("json_execute_serialized_sql",
                     FunctionSignature().AddPositionalOnly(
                       "serialized_sql", LogicalType::VARCHAR),
                     nullptr, nullptr);
  func.bind_replace = ExecuteJsonSerializedSqlBindReplace;
  return TableFunctionSet(func);
}

}  // namespace duckdb
