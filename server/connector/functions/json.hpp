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

#include <absl/strings/numbers.h>

#include <cstdint>
#include <iresearch/common/json_document.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/planner/expression.hpp>
#include <span>
#include <string_view>
#include <vector>

namespace sdb::connector {

void RegisterPgJsonFunctions(duckdb::BuiltinFunctions& loader);

bool ConstantPathSteps(const duckdb::Expression& expr,
                       std::span<const duckdb::JSONPathStep>& steps);

class PgJsonPath {
 public:
  void Clear() { _steps.clear(); }

  void Index(int64_t index) {
    _steps.push_back(
      index < 0
        ? duckdb::JSONPathStep::Index(0 - static_cast<uint64_t>(index), true)
        : duckdb::JSONPathStep::Index(static_cast<uint64_t>(index)));
  }

  void Key(std::string_view key) {
    _steps.push_back(duckdb::JSONPathStep::Key(key));
  }

  void Segment(std::string_view segment) {
    int64_t index;
    if (!absl::SimpleAtoi(segment, &index)) {
      Key(segment);
      return;
    }
    _steps.push_back(
      index < 0
        ? duckdb::JSONPathStep::Member(segment,
                                       0 - static_cast<uint64_t>(index), true)
        : duckdb::JSONPathStep::Member(segment, static_cast<uint64_t>(index)));
  }

  std::span<const duckdb::JSONPathStep> Steps() const { return _steps; }

  const duckdb::JSONPathTree& Tree() {
    _tree.Clear();
    _tree.Add(_steps, 0);
    return _tree;
  }

 private:
  std::vector<duckdb::JSONPathStep> _steps;
  duckdb::JSONPathTree _tree;
};

}  // namespace sdb::connector
