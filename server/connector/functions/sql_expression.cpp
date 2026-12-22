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

#include "connector/functions/sql_expression.h"

#include <absl/synchronization/mutex.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/parser/column_definition.hpp>
#include <iresearch/parser/column_list.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/bound_parameter_map.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_binder/check_binder.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "connector/index_expression.hpp"

namespace sdb::connector {
namespace {

using irs::analysis::BoundSqlExpression;
using irs::analysis::SqlCall;

void ValidateParsed(std::string_view owner, duckdb::ParsedExpression& expr) {
  switch (expr.GetExpressionClass()) {
    case duckdb::ExpressionClass::SUBQUERY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(owner, ": subqueries are not allowed"));
    case duckdb::ExpressionClass::PARAMETER:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(owner, ": parameters are not allowed"));
    case duckdb::ExpressionClass::FUNCTION: {
      auto& func = expr.Cast<duckdb::FunctionExpression>();
      const auto& name = func.GetQualifiedName();
      if (!func.IsBuiltin() &&
          (!name.Catalog().empty() ||
           (!name.Schema().empty() &&
            name.Schema() != irs::StaticStrings::kPgCatalogSchema))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG(owner, ": function \"", name.Name().GetIdentifierName(),
                  "\": only built-in functions are allowed"));
      }
      if (name.Name().GetIdentifierName().starts_with("ts_")) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG(
            owner, ": text-search function \"", name.Name().GetIdentifierName(),
            "\" is not allowed in a ", owner,
            " tokenizer expression (it would recurse into the tokenizer)"));
      }
      func.SetQualifiedName(duckdb::QualifiedName{name.Name()});
      func.BuiltinMutable() = true;
    } break;
    default:
      break;
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr,
    [owner](duckdb::ParsedExpression& child) { ValidateParsed(owner, child); });
}

std::unique_ptr<duckdb::ParsedExpression> ParseInputExpression(
  std::string_view owner, std::string_view text) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> exprs;
  try {
    exprs = duckdb::Parser::GetBuiltinParser().ParseExpressionList(text);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
  if (exprs.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(owner, ": expected exactly one expression"));
  }
  ValidateParsed(owner, *exprs[0]);
  return std::move(exprs[0]);
}

void VerifyFunctionsExist(duckdb::ClientContext& ctx, std::string_view owner,
                          const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
    const auto& name =
      expr.Cast<duckdb::FunctionExpression>().GetQualifiedName().Name();
    const auto exists = [&](duckdb::CatalogType type) {
      return duckdb::Catalog::GetBuiltinEntry(
               ctx, type, name, duckdb::OnEntryNotFound::RETURN_NULL) !=
             nullptr;
    };
    if (!exists(duckdb::CatalogType::SCALAR_FUNCTION_ENTRY) &&
        !exists(duckdb::CatalogType::MACRO_ENTRY) &&
        !exists(duckdb::CatalogType::AGGREGATE_FUNCTION_ENTRY)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG(owner, ": function \"", name.GetIdentifierName(),
                              "\": only built-in functions are allowed"));
    }
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::ParsedExpression& child) {
      VerifyFunctionsExist(ctx, owner, child);
    });
}

std::unique_ptr<duckdb::Expression> BindInputExpression(
  duckdb::ClientContext& ctx,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema,
  std::string_view owner, const duckdb::ParsedExpression& parsed,
  const duckdb::LogicalType& input) {
  VerifyFunctionsExist(ctx, owner, parsed);
  auto expr = parsed.Copy();
  auto binder = schema ? duckdb::Binder::CreateTableBinder(ctx, *schema)
                       : duckdb::Binder::CreateBinder(ctx);
  duckdb::ColumnList columns;
  columns.AddColumn(
    duckdb::ColumnDefinition{duckdb::Identifier{kInputColumn}, input});
  duckdb::physical_index_set_t bound_columns;
  duckdb::CheckBinder check_binder{*binder, ctx, duckdb::Identifier{owner},
                                   columns, bound_columns};
  check_binder.target_type =
    duckdb::LogicalType{duckdb::LogicalTypeId::INVALID};
  std::unique_ptr<duckdb::Expression> bound;
  try {
    bound = check_binder.Bind(expr);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
  if (!bound->IsConsistent() ||
      binder->GetStatementProperties().always_require_rebind) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
      ERR_MSG(owner, ": functions in the expression must be immutable"));
  }
  return bound;
}

template<typename Fn>
void RunInTransaction(duckdb::ClientContext& ctx, Fn&& fn) {
  if (ctx.transaction.HasActiveTransaction()) {
    fn();
  } else {
    ctx.RunFunctionInTransaction(fn);
  }
}

bool IsDirectCall(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
  if (!call.Function().HasFunctionCallback()) {
    return false;
  }
  const bool propagates_null =
    call.Function().GetNullHandling() ==
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING;
  bool has_input = false;
  for (const auto& child : call.GetChildren()) {
    switch (child->GetExpressionClass()) {
      case duckdb::ExpressionClass::BOUND_REF:
        has_input = true;
        break;
      case duckdb::ExpressionClass::BOUND_CONSTANT: {
        const auto& value =
          child->Cast<duckdb::BoundConstantExpression>().GetValue();
        if (propagates_null && value.IsNull()) {
          return false;
        }
      } break;
      default:
        if (!IsDirectCall(*child)) {
          return false;
        }
        has_input = true;
        break;
    }
  }
  return has_input;
}

struct ExpressionCall final : SqlCall {
  struct Node;

  struct Child {
    uint32_t arg;
    duckdb::VectorCache cache;
    std::unique_ptr<Node> node;
  };

  struct Node {
    Node(const duckdb::Expression& expr, duckdb::ExpressionState& node_state,
         const duckdb::Vector& input, duckdb::Allocator& allocator) {
      if (!IsDirectCall(expr)) {
        const auto& type = input.GetType();
        args.InitializeEmpty(std::span{&type, 1});
        args.data[0].Reference(input);
        return;
      }
      const auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
      function = call.Function().GetFunctionCallback();
      state = &node_state;
      const auto& exprs = call.GetChildren();
      std::vector<duckdb::LogicalType> types;
      types.reserve(exprs.size());
      for (const auto& child : exprs) {
        types.push_back(child->GetReturnType());
      }
      args.InitializeEmpty(types);
      for (uint32_t i = 0; i < exprs.size(); ++i) {
        const auto& child = *exprs[i];
        switch (child.GetExpressionClass()) {
          case duckdb::ExpressionClass::BOUND_REF:
            args.data[i].Reference(input);
            break;
          case duckdb::ExpressionClass::BOUND_CONSTANT:
            args.data[i].Reference(
              child.Cast<duckdb::BoundConstantExpression>().GetValue(),
              duckdb::count_t(1));
            break;
          default:
            children.push_back(
              {i, duckdb::VectorCache{allocator, child.GetReturnType()},
               std::make_unique<Node>(child, *node_state.child_states[i], input,
                                      allocator)});
            break;
        }
      }
    }

    void Run(uint32_t count, duckdb::Vector& out) {
      for (auto& child : children) {
        auto& slot = args.data[child.arg];
        slot.ResetFromCache(child.cache);
        child.node->Run(count, slot);
      }
      args.SetChildCardinality(count);
      function(args, *state, out);
      duckdb::FlatVector::SetSize(out, count);
    }

    duckdb::scalar_function_t function;
    duckdb::ExpressionState* state = nullptr;
    duckdb::DataChunk args;
    std::vector<Child> children;
  };

  ExpressionCall(duckdb::ClientContext& ctx, const duckdb::Expression& expr,
                 const duckdb::LogicalType& input)
    : SqlCall{duckdb::Allocator::Get(ctx), expr.GetReturnType()},
      executor{ctx, expr},
      root{
        expr, *executor.GetStates()[0]->root_state,
        duckdb::Vector{
          input, reinterpret_cast<duckdb::data_ptr_t>(values.data()), kBatch},
        executor.GetAllocator()} {}

  void Run(uint32_t count) final {
    result.ResetFromCache(result_cache);
    if (root.function) {
      root.Run(count, result);
      return;
    }
    root.args.SetChildCardinality(count);
    executor.ExecuteExpression(root.args, result);
  }

  duckdb::ExpressionExecutor executor;
  Node root;
};

const duckdb::Expression& Load(duckdb::ClientContext& ctx,
                               BoundSqlExpression& bound,
                               std::string_view owner) {
  const absl::MutexLock lock{&bound.mutex};
  if (!bound.expression) {
    duckdb::MemoryStream stream{
      reinterpret_cast<duckdb::data_ptr_t>(bound.bytes.data()),
      bound.bytes.size()};
    duckdb::bound_parameter_map_t params;
    std::unique_ptr<duckdb::Expression> expr;
    RunInTransaction(ctx, [&] {
      try {
        expr = duckdb::BinaryDeserializer::Deserialize<duckdb::Expression>(
          stream, ctx, params);
      } catch (const std::exception& e) {
        irs::pg::ThrowWithContext(owner, e);
      }
    });
    bound.expression = std::move(expr);
  }
  return *bound.expression;
}

std::unique_ptr<SqlCall> BindCall(duckdb::ClientContext& ctx,
                                  BoundSqlExpression& bound,
                                  std::string_view owner,
                                  const duckdb::LogicalType& input) {
  const auto& expr = Load(ctx, bound, owner);
  try {
    return std::make_unique<ExpressionCall>(ctx, expr, input);
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(owner, e);
  }
}

[[maybe_unused]] const auto kTokenizersRunSql = SqlCall::bind = BindCall;

}  // namespace

irs::analysis::BoundSql BindSqlExpression(
  duckdb::ClientContext& ctx,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema,
  std::string_view owner, std::string_view text,
  const duckdb::LogicalType& input,
  absl::FunctionRef<duckdb::LogicalType(const duckdb::LogicalType&)>
    result_type) {
  const auto parsed = ParseInputExpression(owner, text);
  std::unique_ptr<duckdb::Expression> bound;
  RunInTransaction(ctx, [&] {
    bound = BindInputExpression(ctx, schema, owner, *parsed, input);
    if (const auto type = result_type(bound->GetReturnType());
        type != bound->GetReturnType()) {
      bound =
        duckdb::BoundCastExpression::AddCastToType(ctx, std::move(bound), type);
    }
  });
  if (!ComputedFromRowAlone(*bound)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG(owner, ": the expression depends on the session"),
                    ERR_HINT("Its result must follow from the value alone, "
                             "not from settings such as TimeZone or "
                             "bytea_output."));
  }
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer::Serialize(*bound, stream);
  auto type = bound->GetReturnType();
  return {
    .expression = std::make_shared<BoundSqlExpression>(
      std::string{reinterpret_cast<const char*>(stream.GetData()),
                  stream.GetPosition()},
      std::move(bound)),
    .type = std::move(type),
  };
}

}  // namespace sdb::connector
