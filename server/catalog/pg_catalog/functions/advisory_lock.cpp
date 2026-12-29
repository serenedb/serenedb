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

#include <absl/strings/str_cat.h>

#include <initializer_list>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/advisory_locks.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/planner/binder.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::pg {
namespace {

using catalog::AdvisoryHolder;
using catalog::AdvisoryKey;
using catalog::AdvisoryLocks;
using catalog::AdvisoryMode;
using catalog::AdvisoryUntil;

enum class Action : uint8_t {
  Lock,
  TryLock,
  Unlock,
};

AdvisoryKey KeyOf(catalog::Oid database, int64_t number) {
  return {.database = database, .number = static_cast<uint64_t>(number)};
}

AdvisoryKey KeyOf(catalog::Oid database, int32_t first, int32_t second) {
  return {.database = database,
          .number = uint64_t{static_cast<uint32_t>(first)} << 32 |
                    static_cast<uint32_t>(second),
          .of_two = true};
}

template<typename Visit>
void ForEachKey(duckdb::DataChunk& args, catalog::Oid database, Visit&& visit) {
  const auto each = [&](const auto&... columns) {
    for (duckdb::idx_t row = 0; row < args.size(); ++row) {
      visit((columns[row].IsValid() && ...)
              ? std::optional{KeyOf(database, columns[row].GetValue()...)}
              : std::nullopt);
    }
  };
  if (args.ColumnCount() == 1) {
    each(args.data[0].Values<int64_t>());
  } else {
    each(args.data[0].Values<int32_t>(), args.data[1].Values<int32_t>());
  }
}

template<Action Does, AdvisoryMode Mode, AdvisoryUntil Until>
void AdvisoryFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                      duckdb::Vector& result) {
  auto& context = state.GetContext();
  auto& session = ConnectionContext::Get(context).Session();
  auto& holder = session.Advisory();
  auto& locks = AdvisoryLocks::Get();
  if constexpr (Does == Action::Lock) {
    const auto timeout =
      duckdb::Settings::Get<"lock_timeout", uint64_t>(context);
    const auto limit =
      timeout == 0 ? absl::InfiniteDuration() : absl::Milliseconds(timeout);
    ForEachKey(args, session.Place(), [&](const auto& key) {
      if (key) {
        locks.Acquire(context, holder, {*key, Mode, Until}, limit);
      }
    });
    result.Reference(duckdb::Value{result.GetType()},
                     duckdb::count_t(args.size()));
  } else {
    auto out = duckdb::FlatVector::Writer<bool>(result, args.size());
    ForEachKey(args, session.Place(), [&](const auto& key) {
      if (!key) {
        out.WriteNull();
      } else if constexpr (Does == Action::TryLock) {
        out.WriteValue(locks.TryAcquire(holder, {*key, Mode, Until}));
      } else {
        const bool released = locks.Release(holder, *key, Mode);
        if (!released) {
          context.WarnUser(
            absl::StrCat("you don't own a lock of type ", NameOf(Mode)));
        }
        out.WriteValue(released);
      }
    });
  }
}

std::unique_ptr<duckdb::FunctionData> BindLock(
  duckdb::BindScalarFunctionInput& input) {
  if (input.HasBinder()) {
    input.GetBinder().GetStatementProperties().takes_lock = true;
  }
  return nullptr;
}

duckdb::Value UnlockAll(duckdb::ClientContext& context) {
  AdvisoryLocks::Get().ReleaseAll(
    ConnectionContext::Get(context).Session().Advisory(),
    AdvisoryUntil::Unlocked);
  return duckdb::Value{duckdb::LogicalType::SQLNULL};
}

void BlockingPidsFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  auto writer = duckdb::FlatVector::Writer<duckdb::VectorListType<int32_t>>(
    result, args.size());
  for (const auto process : args.data[0].Values<int32_t>()) {
    if (!process.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto blocking = AdvisoryLocks::Get().Blocking(process.GetValue());
    auto next = blocking.begin();
    for (auto& element : writer.WriteList(blocking.size())) {
      element.WriteValue(*next++);
    }
  }
}

}  // namespace

void RegisterAdvisoryLockFunctions(duckdb::BuiltinFunctions& loader) {
  using enum Action;
  using enum AdvisoryMode;
  using enum AdvisoryUntil;
  const auto nothing = irs::pg::VOID();
  const duckdb::LogicalType boolean{duckdb::LogicalType::BOOLEAN};
  const duckdb::LogicalType int4{duckdb::LogicalType::INTEGER};
  const duckdb::LogicalType int8{duckdb::LogicalType::BIGINT};

  std::vector<SystemScalar> functions;
  const auto add =
    [&](std::string_view name, std::vector<duckdb::LogicalType> arguments,
        const duckdb::LogicalType& result, duckdb::scalar_function_t function) {
      duckdb::ScalarFunction scalar{std::move(arguments), result,
                                    std::move(function)};
      scalar.SetBindCallback(BindLock);
      scalar.SetRequiresOrderedExecution(true);
      scalar.SetParallelUnsafe(true);
      functions.push_back({.name = name,
                           .function = std::move(scalar),
                           .stability = duckdb::FunctionStability::VOLATILE,
                           .fallible = true});
    };
  for (const auto& key : {std::vector{int8}, std::vector{int4, int4}}) {
    add("pg_advisory_lock", key, nothing,
        AdvisoryFunction<Lock, Exclusive, Unlocked>);
    add("pg_advisory_lock_shared", key, nothing,
        AdvisoryFunction<Lock, Share, Unlocked>);
    add("pg_advisory_xact_lock", key, nothing,
        AdvisoryFunction<Lock, Exclusive, TransactionEnd>);
    add("pg_advisory_xact_lock_shared", key, nothing,
        AdvisoryFunction<Lock, Share, TransactionEnd>);
    add("pg_try_advisory_lock", key, boolean,
        AdvisoryFunction<TryLock, Exclusive, Unlocked>);
    add("pg_try_advisory_lock_shared", key, boolean,
        AdvisoryFunction<TryLock, Share, Unlocked>);
    add("pg_try_advisory_xact_lock", key, boolean,
        AdvisoryFunction<TryLock, Exclusive, TransactionEnd>);
    add("pg_try_advisory_xact_lock_shared", key, boolean,
        AdvisoryFunction<TryLock, Share, TransactionEnd>);
    add("pg_advisory_unlock", key, boolean,
        AdvisoryFunction<Unlock, Exclusive, Unlocked>);
    add("pg_advisory_unlock_shared", key, boolean,
        AdvisoryFunction<Unlock, Share, Unlocked>);
  }
  functions.push_back({"pg_advisory_unlock_all",
                       Scalar<&UnlockAll>({}, nothing),
                       duckdb::FunctionStability::VOLATILE});
  functions.push_back(
    {"pg_blocking_pids",
     duckdb::ScalarFunction{
       {int4}, duckdb::LogicalType::LIST(int4), BlockingPidsFunction},
     duckdb::FunctionStability::VOLATILE});
  RegisterScalars(loader, functions);
}

}  // namespace sdb::pg
