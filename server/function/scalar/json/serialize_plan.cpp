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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/json/deserializer.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/json/serializer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"

namespace duckdb {

//-----------------------------------------------------------------------------
// json_serialize_plan
//-----------------------------------------------------------------------------
struct JsonSerializePlanBindData : public FunctionData {
  bool skip_if_null = false;
  bool skip_if_empty = false;
  bool skip_if_default = false;
  bool format = false;
  bool optimize = false;

  JsonSerializePlanBindData(bool skip_if_null_p, bool skip_if_empty_p,
                            bool skip_if_default_p, bool format_p,
                            bool optimize_p)
    : skip_if_null(skip_if_null_p),
      skip_if_empty(skip_if_empty_p),
      skip_if_default(skip_if_default_p),
      format(format_p),
      optimize(optimize_p) {}

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<JsonSerializePlanBindData>(
      skip_if_null, skip_if_empty, skip_if_default, format, optimize);
  }
  bool Equals(const FunctionData& other_p) const override { return true; }
};

static std::unique_ptr<FunctionData> JsonSerializePlanBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    throw BinderException("json_serialize_plan takes at least one argument");
  }

  if (arguments[0]->GetReturnType() != LogicalType::VARCHAR) {
    throw InvalidTypeException(
      "json_serialize_plan first argument must be a VARCHAR");
  }

  // Optional arguments
  bool skip_if_null = false;
  bool skip_if_empty = false;
  bool skip_if_default = false;
  bool format = false;
  bool optimize = false;

  for (idx_t i = 1; i < arguments.size(); i++) {
    auto& arg = arguments[i];
    auto& alias = arg->GetAlias();
    if (alias == "skip_null") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        throw BinderException(
          "json_serialize_plan: 'skip_null' argument must be a boolean");
      }
      skip_if_null = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "skip_empty") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        throw BinderException(
          "json_serialize_plan: 'skip_empty' argument must be a boolean");
      }
      skip_if_empty = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "skip_default") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        throw BinderException(
          "json_serialize_plan: 'skip_default' argument must be a boolean");
      }
      skip_if_default = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "format") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        throw BinderException(
          "json_serialize_plan: 'format' argument must be a boolean");
      }
      format = BooleanValue::Get(input.GetConstant(i));
    } else if (alias == "optimize") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        throw BinderException(
          "json_serialize_plan: 'optimize' argument must be a boolean");
      }
      optimize = BooleanValue::Get(input.GetConstant(i));
    } else {
      throw BinderException(
        absl::StrCat("json_serialize_plan: Unknown argument ",
                     SQLQuotedIdentifier::ToString(alias)));
    }
  }
  return std::make_unique<JsonSerializePlanBindData>(
    skip_if_null, skip_if_empty, skip_if_default, format, optimize);
}

static bool OperatorSupportsSerialization(LogicalOperator& op,
                                          std::string& operator_name) {
  for (auto& child : op.children) {
    if (!OperatorSupportsSerialization(*child, operator_name)) {
      return false;
    }
  }
  auto supported = op.SupportSerialization();
  if (!supported) {
    operator_name = magic_enum::enum_name(op.type);
  }
  return supported;
}

static void JsonSerializePlanFunction(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  auto& local_state = JSONFunctionLocalState::ResetAndGet(state);
  const auto& inputs = args.data[0];

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<JsonSerializePlanBindData>(*func_expr.BindInfo());

  if (!state.HasContext()) {
    throw InvalidInputException(
      "json_serialize_plan: No client context available");
  }
  auto& context = state.GetContext();

  JSONBuilder builder(local_state.arena);
  JSONStringWriter writer(info.format ? JSONCommon::WRITE_PRETTY_FLAG
                                      : JSONCommon::WRITE_FLAG);
  UnaryExecutor::Execute<string_t, string_t>(
    inputs, result, [&](string_t input) {
      return JSONCommon::WriteTo(result, input.GetSize(), writer, [&] {
        try {
          Parser parser(state.GetContext());
          parser.ParseQuery(input.AsView());

          writer.StartObject();
          writer.Key("error");
          writer.Boolean(false);
          writer.Key("plans");
          writer.StartArray();
          for (auto& statement : parser.statements) {
            auto stmt = std::move(statement);

            Planner planner(context);
            planner.CreatePlan(std::move(stmt));
            auto plan = std::move(planner.plan);
            if (!plan) {
              throw InvalidInputException(
                "Cannot serialize the plan of a statement with parameters");
            }

            if (info.optimize && plan->RequireOptimizer()) {
              Optimizer optimizer(*planner.binder, context);
              plan = optimizer.Optimize(std::move(plan));
            }

            plan->ResolveOperatorTypes();

            ColumnBindingResolver resolver;
            LogicalPlanVerifier::Verify(*plan);
            resolver.VisitOperator(*plan);

            std::string operator_name;
            if (!OperatorSupportsSerialization(*plan, operator_name)) {
              throw InvalidInputException(
                "Operator '%s' does not support serialization", operator_name);
            }

            auto plan_json = JsonSerializer::Serialize(
              *plan, builder, info.skip_if_null, info.skip_if_empty,
              info.skip_if_default);
            writer.Value(*plan_json);
          }
          writer.EndArray();
          writer.EndObject();
        } catch (const OutOfMemoryException&) {
          throw;
        } catch (const std::exception& ex) {
          WriteJSONError(writer, ex);
        }
      });
    });
}

ScalarFunctionSet JSONFunctions::GetSerializePlanFunction() {
  ScalarFunctionSet set("json_serialize_plan");

  ScalarFunction func({}, LogicalType::JSON(), JsonSerializePlanFunction,
                      JsonSerializePlanBind, nullptr,
                      JSONFunctionLocalState::Init);
  func.GetProperties().SetRequiresExpressionNames(true);

  func.GetSignature()
    .AddParameter("sql", LogicalType::VARCHAR)
    .AddParameter("skip_null", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_empty", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("skip_default", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("format", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("optimize", LogicalType::BOOLEAN, Value::BOOLEAN(false));
  func.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  func.required_capability = RoleCapability::Superuser;

  set.AddFunction(std::move(func));

  return set;
}

}  // namespace duckdb
