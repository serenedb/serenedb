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

#include <absl/algorithm/container.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/function/function.hpp"

namespace duckdb {

template<typename T>
class FunctionSet {
 public:
  FunctionSet() = default;
  explicit FunctionSet(Identifier name) : name{std::move(name)} {}
  explicit FunctionSet(T function) : name{function.name} {
    AddFunction(std::move(function));
  }

  void SetName(Identifier value) { name = std::move(value); }

  FunctionSet& AddFunction(T function) & {
    AddFunction(std::make_shared<T>(std::move(function)));
    return *this;
  }
  void AddFunction(std::shared_ptr<const T> function) {
    if (IsTypeScoped(function) || functions.empty() ||
        !IsTypeScoped(functions.back())) {
      functions.push_back(std::move(function));
      return;
    }
    functions.insert(absl::c_find_if(functions, IsTypeScoped),
                     std::move(function));
  }

  idx_t Size() const noexcept { return functions.size(); }

  const std::shared_ptr<const T>& GetFunctionByOffset(idx_t offset) const {
    SDB_ASSERT(offset < functions.size());
    return functions[offset];
  }

  template<typename F>
  void ApplyToFunctions(F&& change) {
    for (auto& function : functions) {
      auto changed = std::make_shared<T>(*function);
      change(*changed);
      function = std::move(changed);
    }
    TypeScopedLast();
  }

  bool Merge(FunctionSet other) {
    for (auto& added : other.functions) {
      if (absl::c_any_of(functions, [&](const auto& function) {
            return added->GetSignature().IsSameOverload(
              function->GetSignature());
          })) {
        return false;
      }
      functions.push_back(std::move(added));
    }
    if (other.no_match_error) {
      no_match_error = other.no_match_error;
    }
    TypeScopedLast();
    return true;
  }

  void Pin() {
    _owners = functions;
    for (auto& function : functions) {
      function = {std::shared_ptr<const T>{}, function.get()};
    }
  }

  Identifier name;
  std::vector<std::shared_ptr<const T>> functions;
  void (*no_match_error)(optional_ptr<ClientContext> context,
                         const FunctionSet& functions,
                         std::span<const LogicalType> arguments,
                         std::span<const std::pair<Identifier, LogicalType>>
                           named_arguments) = nullptr;

 private:
  static bool IsTypeScoped(const std::shared_ptr<const T>& function) {
    return function->GetSignature().IsTypeScoped();
  }
  void TypeScopedLast() {
    absl::c_stable_partition(
      functions, [](const auto& function) { return !IsTypeScoped(function); });
  }

  std::vector<std::shared_ptr<const T>> _owners;
};

}  // namespace duckdb
