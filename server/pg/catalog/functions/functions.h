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

#pragma once

#include <algorithm>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/variadic_executor.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function_set.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "pg/catalog/utils/session.h"

namespace sdb::pg {

struct SystemMacro {
  std::string_view schema;
  std::string_view name;
  std::string_view macro_definition;
};

extern const std::span<const SystemMacro> kPgCatalogMacros;
extern const std::span<const SystemMacro> kInformationSchemaMacros;

struct SystemScalar {
  std::string_view name;
  std::vector<duckdb::LogicalType> arguments;
  duckdb::LogicalType result;
  duckdb::scalar_function_t function;
  duckdb::FunctionStability stability =
    duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  bool fallible = false;
};

void RegisterScalars(duckdb::BuiltinFunctions& loader,
                     duckdb::init_local_state_t init,
                     std::span<const SystemScalar> functions);
void RegisterScalar(duckdb::BuiltinFunctions& loader, std::string_view name,
                    duckdb::FunctionStability stability,
                    duckdb::init_local_state_t init,
                    std::span<const duckdb::ScalarFunction> functions);

std::unique_ptr<duckdb::Expression> BindNull(
  duckdb::FunctionBindExpressionInput& input);

inline std::unique_ptr<duckdb::FunctionLocalState> InitSession(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<SessionState>(state.GetContext(), expr.Scope().get());
}

inline const Session& SessionOf(duckdb::ExpressionState& state) {
  return duckdb::ExecuteFunctionState::GetFunctionState(state)
    ->Cast<SessionState>()
    .session;
}

template<typename T>
auto Given(const T& value) {
  if constexpr (std::is_same_v<T, duckdb::string_t>) {
    return value.AsView();
  } else {
    return value;
  }
}

template<typename T>
auto Answer(duckdb::Vector& result, const T& value) {
  if constexpr (std::is_convertible_v<const T&, std::string_view>) {
    return duckdb::StringVector::AddString(result, std::string_view{value});
  } else {
    return value;
  }
}

template<typename T>
auto Answer(duckdb::Vector& result, const std::optional<T>& value) {
  using Out = decltype(Answer(result, *value));
  return value ? std::optional<Out>{Answer(result, *value)} : std::nullopt;
}

template<typename T>
struct AnswerOf {
  using Type = T;
};

template<typename T>
struct AnswerOf<std::optional<T>> {
  using Type = T;
};

template<auto Of, typename... Args>
void SessionFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  if constexpr (sizeof...(Args) == 0) {
    result.Reference(duckdb::Value{Of(session)}, duckdb::count_t(args.size()));
  } else {
    const auto of = [&](Args... given) {
      return Answer(result, Of(session, Given(given)...));
    };
    using Out =
      typename AnswerOf<std::invoke_result_t<decltype(of), Args...>>::Type;
    if constexpr (sizeof...(Args) == 1) {
      duckdb::UnaryExecutor::Execute<Args..., Out>(args.data[0], result,
                                                   args.size(), of);
    } else {
      duckdb::VariadicExecutor::Execute<Out, Args...>(args, result, of);
    }
  }
}

template<typename Row>
struct RowsState final : duckdb::LocalTableFunctionState {
  std::vector<Row> rows;
  size_t next = 0;
  bool loaded = false;
};

template<typename Row>
std::unique_ptr<duckdb::LocalTableFunctionState> InitRows(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<RowsState<Row>>();
}

template<typename Row, auto Load, auto Write>
duckdb::OperatorResultType RowsInOut(duckdb::ExecutionContext& context,
                                     duckdb::TableFunctionInput& data,
                                     duckdb::DataChunk& input,
                                     duckdb::DataChunk& output) {
  auto& state = data.local_state->Cast<RowsState<Row>>();
  if (!state.loaded) {
    state.rows.clear();
    state.next = 0;
    state.loaded = true;
    Load(context.client, input, state.rows);
  }
  if (state.next == state.rows.size()) {
    state.loaded = false;
    output.SetCardinalityUnsafe(0);
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  const auto count =
    std::min<size_t>(state.rows.size() - state.next, STANDARD_VECTOR_SIZE);
  Write(std::span<const Row>{state.rows}.subspan(state.next, count), output);
  state.next += count;
  output.SetCardinalityUnsafe(count);
  return duckdb::OperatorResultType::HAVE_MORE_OUTPUT;
}

void RegisterAclFunctions(duckdb::BuiltinFunctions& loader);
void RegisterColumnSizeFunction(duckdb::BuiltinFunctions& loader);
void RegisterDbsizeFunctions(duckdb::BuiltinFunctions& loader);
void RegisterDescriptionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterFormatTypeFunctions(duckdb::BuiltinFunctions& loader);
void RegisterInformationSchemaFunctions(duckdb::BuiltinFunctions& loader);
void RegisterInputCheckFunctions(duckdb::BuiltinFunctions& loader);
void RegisterMiscFunctions(duckdb::BuiltinFunctions& loader);
void RegisterObjectAddressFunctions(duckdb::BuiltinFunctions& loader);
void RegisterRegprocFunctions(duckdb::BuiltinFunctions& loader);
void RegisterRuleutilsFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSequenceFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSessionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSubscriptionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterWidthBucketFunctions(duckdb::BuiltinFunctions& loader);

void RegisterFunctions(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::pg
