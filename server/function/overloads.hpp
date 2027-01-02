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

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <limits>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/function/function.hpp"
#include "server/function/set_base.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct ArgumentType {
  std::string_view name;
  const LogicalType* type;
  const Value* integer = nullptr;
  const Value* untyped = nullptr;
};

using ArgumentTypes = absl::InlinedVector<ArgumentType, 8>;
using OverloadIndexes = absl::InlinedVector<uint32_t, 4>;

struct CallTypes {
  std::vector<LogicalType> positional;
  std::vector<std::pair<Identifier, LogicalType>> named;
};

inline constexpr auto kNoMatch = std::numeric_limits<idx_t>::max();

ArgumentType ArgumentTypeOf(std::string_view name, const LogicalType& type,
                            const Value& constant);
ArgumentType ArgumentTypeOf(std::string_view name, const Expression& argument);
ArgumentTypes ArgumentTypesOf(std::span<const LogicalType> types);
LogicalType ToLogicalType(const ArgumentType& argument);
CallTypes ToCallTypes(std::span<const ArgumentType> arguments);

bool HaveOwnOverloads(std::span<const ArgumentType> arguments);
bool HasUnknownPosition(std::span<const ArgumentType> arguments);
bool HasUntypedBesideTyped(std::span<const ArgumentType> arguments);

bool ReadsAs(ClientContext& context, const Value& constant,
             const LogicalType& type);
bool ReadsConstants(ClientContext& context, const FunctionSignature& signature,
                    std::span<const ArgumentType> arguments);
bool MisreadsShape(ClientContext& context, const FunctionSignature& signature,
                   std::span<const ArgumentType> arguments);

LogicalType SharedType(std::span<const ArgumentType> arguments);
ArgumentTypes AssumeType(std::span<const ArgumentType> arguments,
                         const LogicalType& type);

idx_t CostOfKnown(const FunctionSignature& signature,
                  std::span<const ArgumentType> arguments);
idx_t OverloadCost(const FunctionSignature& signature,
                   std::span<const ArgumentType> arguments);
//! How a parameter without a type gets the one of its place
enum class Inference : uint8_t {
  None,
  Function,
  Operator,
};

idx_t ChooseForParameters(std::span<const FunctionSignature* const> cheapest,
                          std::span<const ArgumentType> arguments,
                          Inference inference);
using SignatureAt = absl::FunctionRef<const FunctionSignature&(uint32_t)>;

optional_idx ChooseForConstants(ClientContext& context, uint32_t count,
                                SignatureAt signature_at,
                                std::span<const ArgumentType> arguments,
                                std::span<const uint32_t> cheapest);

irs::pg::SqlErrorData OverloadError(
  const Identifier& name, std::span<const SimpleFunction* const> functions,
  std::span<const ArgumentType> arguments, std::span<const uint32_t> cheapest);
[[noreturn]] void ThrowUnknownParameter(
  const Identifier& name, std::span<const SimpleFunction* const> functions,
  const Identifier& argument, QueryLocation location);

inline bool TakesName(const FunctionSignature& signature,
                      std::string_view name) {
  return signature.GetKwargs() ||
         signature.GetParameterIndexByName(name).IsValid();
}

enum class NameConflict : uint8_t {
  None,
  GivenTwice,
  GivenByPosition,
};

struct NamedPlace {
  optional_idx parameter;
  const TypedKwarg* option = nullptr;
  NameConflict conflict = NameConflict::None;
};

class NamedPlaces {
 public:
  NamedPlaces(const FunctionSignature& signature, idx_t positional,
              idx_t named);

  NamedPlace Take(std::string_view name);

 private:
  const FunctionSignature& _signature;
  idx_t _positional;
  irs::containers::FlatHashSet<std::string_view> _names;
};

template<typename T>
std::vector<const SimpleFunction*> FunctionsOf(const FunctionSet<T>& set) {
  std::vector<const SimpleFunction*> functions;
  functions.reserve(set.functions.size());
  for (const auto& function : set.functions) {
    functions.push_back(function.get());
  }
  return functions;
}

template<typename T>
OverloadIndexes ChooseOverloads(const FunctionSet<T>& set,
                                std::span<const ArgumentType> arguments,
                                Inference inference = Inference::None) {
  const bool have_own_overloads = HaveOwnOverloads(arguments);
  OverloadIndexes cheapest;
  auto lowest = kNoMatch;
  for (uint32_t i = 0; i < set.functions.size(); ++i) {
    const auto& signature = set.functions[i]->GetSignature();
    if (signature.IsTypeScoped() && !have_own_overloads) {
      break;
    }
    const auto cost = OverloadCost(signature, arguments);
    if (cost == kNoMatch || cost > lowest) {
      continue;
    }
    if (cost < lowest) {
      lowest = cost;
      cheapest.clear();
    }
    cheapest.push_back(i);
  }
  if (cheapest.size() < 2 || !HasUnknownPosition(arguments)) {
    return cheapest;
  }
  absl::InlinedVector<const FunctionSignature*, 4> signatures;
  for (const auto i : cheapest) {
    signatures.push_back(&set.functions[i]->GetSignature());
  }
  return {cheapest[ChooseForParameters(signatures, arguments, inference)]};
}

template<typename T>
optional_idx ChooseOverload(ClientContext& context, const Identifier& name,
                            const FunctionSet<T>& set,
                            std::span<const ArgumentType> arguments,
                            std::unique_ptr<irs::pg::SqlErrorData>& error,
                            Inference inference = Inference::None) {
  const auto cheapest = ChooseOverloads(set, arguments, inference);
  const auto signature_at = [&](uint32_t version) -> const FunctionSignature& {
    return set.functions[version]->GetSignature();
  };
  if (set.functions.size() > 1 &&
      (cheapest.size() > 1 || HasUntypedBesideTyped(arguments) ||
       (!cheapest.empty() &&
        MisreadsShape(context, signature_at(cheapest.front()), arguments)))) {
    const auto chosen =
      ChooseForConstants(context, static_cast<uint32_t>(set.functions.size()),
                         signature_at, arguments, cheapest);
    if (chosen.IsValid()) {
      return chosen;
    }
  }
  if (cheapest.size() == 1) {
    return cheapest.front();
  }
  if (cheapest.empty() && set.no_match_error) {
    const auto types = ToCallTypes(arguments);
    set.no_match_error(context, set, types.positional, types.named);
  }
  error = std::make_unique<irs::pg::SqlErrorData>(
    OverloadError(name, FunctionsOf(set), arguments, cheapest));
  return {};
}

}  // namespace duckdb
