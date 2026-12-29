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
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/session.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/function.hpp"

namespace sdb::pg {

extern const std::span<const duckdb::BuiltinMacro> kPgCatalogMacros;
extern const std::span<const duckdb::BuiltinMacro> kInformationSchemaMacros;

struct SystemScalar {
  std::string_view name;
  duckdb::ScalarFunction function;
  duckdb::FunctionStability stability =
    duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  bool fallible = false;
};

void RegisterScalars(duckdb::BuiltinFunctions& loader,
                     std::span<const SystemScalar> functions);

duckdb::ScalarFunction NullScalar(std::vector<duckdb::LogicalType> arguments,
                                  duckdb::LogicalType result);

inline std::unique_ptr<duckdb::FunctionLocalState> InitSession(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData*) {
  return std::make_unique<SessionState>(state.GetContext(), expr.Scope().get());
}

inline duckdb::ScalarFunction SessionScalar(
  std::vector<duckdb::LogicalType> arguments, duckdb::LogicalType result,
  duckdb::scalar_function_t function) {
  return {std::move(arguments),
          std::move(result),
          std::move(function),
          nullptr,
          nullptr,
          InitSession};
}

inline const Session& SessionOf(duckdb::ExpressionState& state) {
  return irs::utils::downCast<SessionState>(
           *duckdb::ExecuteFunctionState::GetFunctionState(state))
    .session;
}

template<typename T>
struct StoredOf {
  using Type = T;
};

template<>
struct StoredOf<std::string_view> {
  using Type = duckdb::string_t;
};

template<>
struct StoredOf<uint64_t> {
  using Type = int64_t;
};

template<typename T>
using StoredAs = typename StoredOf<T>::Type;

template<typename T>
T FromStored(const StoredAs<T>& stored) {
  if constexpr (std::is_same_v<T, std::string_view>) {
    return stored.AsView();
  } else {
    return static_cast<T>(stored);
  }
}

template<typename T>
auto Answer(duckdb::Vector& result, const T& value) {
  if constexpr (std::is_convertible_v<const T&, std::string_view>) {
    return duckdb::StringVector::AddString(result, std::string_view{value});
  } else if constexpr (std::is_same_v<T, OutText>) {
    return duckdb::StringVector::AddString(result, AsView(value));
  } else if constexpr (std::is_same_v<T, uint64_t> ||
                       std::is_same_v<T, catalog::Oid>) {
    return static_cast<int64_t>(value);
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

template<typename... Args, typename Of>
void Call(duckdb::DataChunk& args, duckdb::Vector& result, const Of& of) {
  if constexpr (sizeof...(Args) == 0) {
    result.Reference(duckdb::Value{of()}.WithType(result.GetType()),
                     duckdb::count_t(args.size()));
  } else {
    const auto row = [&](const StoredAs<Args>&... stored) {
      return Answer(result, of(FromStored<Args>(stored)...));
    };
    using Out = typename AnswerOf<
      std::invoke_result_t<decltype(row), const StoredAs<Args>&...>>::Type;
    if constexpr (sizeof...(Args) == 1) {
      duckdb::UnaryExecutor::Execute<StoredAs<Args>..., Out>(
        args.data[0], result, args.size(), row);
    } else {
      duckdb::VariadicExecutor::Execute<Out, StoredAs<Args>...>(args, result,
                                                                row);
    }
  }
}

template<typename T>
struct ScalarCall;

template<typename R, bool Safe, typename... Args>
struct ScalarCall<R (*)(Args...) noexcept(Safe)> {
  static constexpr duckdb::init_local_state_t kInit = nullptr;

  template<auto Of>
  static void Run(duckdb::DataChunk& args, duckdb::ExpressionState&,
                  duckdb::Vector& result) {
    Call<Args...>(args, result, Of);
  }
};

template<typename R, bool Safe, typename... Args>
struct ScalarCall<R (*)(duckdb::ClientContext&, Args...) noexcept(Safe)> {
  static constexpr duckdb::init_local_state_t kInit = nullptr;

  template<auto Of>
  static void Run(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result) {
    Call<Args...>(args, result, [&](const Args&... given) {
      return Of(state.GetContext(), given...);
    });
  }
};

template<typename R, bool Safe, typename... Args>
struct ScalarCall<R (*)(const Session&, Args...) noexcept(Safe)> {
  static constexpr duckdb::init_local_state_t kInit = InitSession;

  template<auto Of>
  static void Run(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                  duckdb::Vector& result) {
    const auto& session = SessionOf(state);
    Call<Args...>(args, result,
                  [&](const Args&... given) { return Of(session, given...); });
  }
};

template<auto Of>
duckdb::ScalarFunction Scalar(std::vector<duckdb::LogicalType> arguments,
                              duckdb::LogicalType result) {
  using Function = ScalarCall<decltype(Of)>;
  return {std::move(arguments),
          std::move(result),
          Function::template Run<Of>,
          nullptr,
          nullptr,
          Function::kInit};
}

struct ObjectAddress {
  uint64_t classid = 0;
  uint64_t objid = 0;
  int32_t objsubid = 0;
};

template<typename Write>
void ForEachObject(duckdb::DataChunk& args, Write&& write) {
  const auto classids = args.data[0].Values<int64_t>();
  const auto objids = args.data[1].Values<int64_t>();
  const auto objsubids = args.data[2].Values<int32_t>();
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto classid = classids[row];
    const auto objid = objids[row];
    const auto objsubid = objsubids[row];
    std::optional<ObjectAddress> object;
    if (classid.IsValid() && objid.IsValid() && objsubid.IsValid()) {
      object = {.classid = static_cast<uint64_t>(classid.GetValue()),
                .objid = static_cast<uint64_t>(objid.GetValue()),
                .objsubid = objsubid.GetValue()};
    }
    write(object);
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
  auto& state = irs::utils::downCast<RowsState<Row>>(*data.local_state);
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
void RegisterAdvisoryLockFunctions(duckdb::BuiltinFunctions& loader);
void RegisterColumnSizeFunction(duckdb::BuiltinFunctions& loader);
void RegisterDbsizeFunctions(duckdb::BuiltinFunctions& loader);
void RegisterDependencyFunction(duckdb::BuiltinFunctions& loader);
void RegisterDescriptionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterFormatTypeFunctions(duckdb::BuiltinFunctions& loader);
void RegisterHashFunctions(duckdb::BuiltinFunctions& loader);
void RegisterInformationSchemaFunctions(duckdb::BuiltinFunctions& loader);
void RegisterInputCheckFunctions(duckdb::BuiltinFunctions& loader);
void RegisterMiscFunctions(duckdb::BuiltinFunctions& loader);
void RegisterObjectAddressFunctions(duckdb::BuiltinFunctions& loader);
void RegisterRegprocFunctions(duckdb::BuiltinFunctions& loader);
void RegisterRuleutilsFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSequenceFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSessionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterStatisticsFunctions(duckdb::BuiltinFunctions& loader);
void RegisterSubscriptionFunctions(duckdb::BuiltinFunctions& loader);
void RegisterWidthBucketFunctions(duckdb::BuiltinFunctions& loader);

void RegisterFunctions(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::pg
