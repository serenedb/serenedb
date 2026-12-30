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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/deserializer.hpp"
#include "iresearch/utils/json/serializer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

struct JsonSerializeBindData : public FunctionData {
  bool skip_if_null = false;
  bool skip_if_empty = false;
  bool skip_if_default = false;
  bool format = false;

  JsonSerializeBindData(bool skip_if_null_p, bool skip_if_empty_p,
                        bool skip_if_default_p, bool format_p)
    : skip_if_null(skip_if_null_p),
      skip_if_empty(skip_if_empty_p),
      skip_if_default(skip_if_default_p),
      format(format_p) {}

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<JsonSerializeBindData>(skip_if_null, skip_if_empty,
                                                   skip_if_default, format);
  }
  bool Equals(const FunctionData& other_p) const override { return true; }
};

static std::unique_ptr<FunctionData> JsonSerializeBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("json_serialize_sql takes at least one argument"));
  }

  if (arguments[0]->GetReturnType() != LogicalType::VARCHAR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("json_serialize_sql first argument must be a VARCHAR"));
  }

  // Optional arguments

  bool skip_if_null = false;
  bool skip_if_empty = false;
  bool skip_if_default = false;
  bool format = false;

  for (idx_t i = 1; i < arguments.size(); i++) {
    auto& arg = arguments[i];
    auto& alias = arg->GetAlias();
    if (alias == "skip_null") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG(
            "json_serialize_sql: 'skip_null' argument must be a boolean"));
      }
      skip_if_null = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "skip_empty") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG(
            "json_serialize_sql: 'skip_empty' argument must be a boolean"));
      }
      skip_if_empty = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "format") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("json_serialize_sql: 'format' argument must be a boolean"));
      }
      format = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "skip_default") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG(
            "json_serialize_sql: 'skip_default' argument must be a boolean"));
      }
      skip_if_default = BooleanValue::Get(input.GetConstant(i));
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("json_serialize_sql: Unknown argument ",
                              SQLQuotedIdentifier::ToString(alias)));
    }
  }
  return std::make_unique<JsonSerializeBindData>(skip_if_null, skip_if_empty,
                                                 skip_if_default, format);
}

static void JsonSerializeFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  auto& local_state = JSONFunctionLocalState::ResetAndGet(state);
  const auto& inputs = args.data[0];

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<JsonSerializeBindData>(*func_expr.BindInfo());

  JSONBuilder builder(local_state.arena);
  JSONStringWriter writer(info.format ? JSONCommon::WRITE_PRETTY_FLAG
                                      : JSONCommon::WRITE_FLAG);
  const ParserOptions options{
    .division = Settings::Get<IntegerDivisionSetting>(state.GetContext())
                  ? Division::Whole
                  : Division::BySetting,
    .context = state.GetContext(),
  };
  UnaryExecutor::Execute<string_t, string_t>(
    inputs, result, [&](string_t input) {
      return JSONCommon::WriteTo(result, input.GetSize(), writer, [&] {
        try {
          Parser parser{options};
          parser.ParseQuery(input.AsView());

          writer.StartObject();
          writer.Key("error");
          writer.Boolean(false);
          writer.Key("statements");
          writer.StartArray();
          for (auto& statement : parser.statements) {
            if (statement->type != StatementType::SELECT_STATEMENT) {
              THROW_SQL_ERROR(
                ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                ERR_MSG("Only SELECT statements can be serialized to json!"));
            }
            auto& select = downCast<SelectStatement>(*statement);

            auto json = JsonSerializer::Serialize(
              select, builder, info.skip_if_null, info.skip_if_empty,
              info.skip_if_default);

            writer.Value(*json);
          }
          writer.EndArray();
          writer.EndObject();
        } catch (const irs::SqlError& ex) {
          WriteJSONError(writer, ex.Error());
        }
      });
    });
}

ScalarFunctionSet JSONFunctions::GetSerializeSqlFunction() {
  ScalarFunctionSet set("json_serialize_sql");

  ScalarFunction func({}, LogicalType::JSON(), JsonSerializeFunction,
                      JsonSerializeBind, nullptr, JSONFunctionLocalState::Init);
  func.GetProperties().SetRequiresExpressionNames(true);

  func.GetSignature()
    .AddParameter("sql", LogicalType::VARCHAR)
    .AddParameter("skip_null", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_empty", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_default", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("format", LogicalType::BOOLEAN, Value::BOOLEAN(false));

  set.AddFunction(std::move(func));

  return set;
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
