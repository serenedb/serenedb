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

#include "catalog/dependents.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/types.hpp>
#include <iresearch/planner/routine.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iterator>

#include "catalog/definition.h"
#include "catalog/references.h"

namespace sdb::catalog {
namespace {

using How = Broken::How;

bool SameFields(const auto& before, const auto& after) {
  return absl::c_equal(before, after, [](const auto& a, const auto& b) {
    return a.name == b.name && a.type.EqualsIncludingCollation(b.type);
  });
}

void AppendRelation(std::vector<Broken>& broken, const auto& before,
                    const auto& after) {
  irs::containers::FlatHashMap<Oid, const duckdb::LogicalType*> types;
  types.reserve(after.columns.size());
  for (const auto& column : after.columns) {
    types.try_emplace(column.oid, &column.type);
  }
  for (const auto& column : before.columns) {
    if (const auto it = types.find(column.oid); it == types.end()) {
      broken.emplace_back(column.oid, How::Gone);
    } else if (!it->second->EqualsIncludingCollation(column.type)) {
      broken.emplace_back(column.oid, How::Type);
    }
  }
  if (!SameFields(before.columns, after.columns)) {
    broken.emplace_back(before.row_type, How::RowType);
    broken.emplace_back(before.array_type, How::RowType);
  }
}

void AppendFunction(std::vector<Broken>& broken, Oid function,
                    const FunctionDefinition& before,
                    const FunctionDefinition& after) {
  if (before.body != after.body || before.search_path != after.search_path ||
      before.strict != after.strict) {
    broken.emplace_back(function, How::IndexedResult);
  }
  if (duckdb::IsMacro(before)) {
    broken.emplace_back(function, How::Macro);
    return;
  }
  if (before.returns_set != after.returns_set ||
      !SameFields(before.result, after.result)) {
    broken.emplace_back(function, How::Result);
  }
  const auto count =
    std::min(before.parameters.size(), after.parameters.size());
  for (size_t i = 0; i != count; ++i) {
    const auto& was = before.parameters[i];
    const auto& now = after.parameters[i];
    if (!was.name.empty() && was.name != now.name) {
      broken.emplace_back(function, How::ParameterName, i);
    }
    if (was.default_value && !now.default_value) {
      broken.emplace_back(function, How::ParameterDefault, i);
    }
  }
}

}  // namespace

std::vector<Broken> BrokenBy(const Object& before, const Object& after) {
  std::vector<Broken> broken;
  std::vector<Oid> gone;
  absl::c_set_difference(PartsOf(before), PartsOf(after),
                         std::back_inserter(gone));
  for (const auto part : gone) {
    broken.emplace_back(part, How::Gone);
  }
  switch (before.header.kind) {
    case Kind::Table:
      AppendRelation(broken, before.As<TableDefinition>(),
                     after.As<TableDefinition>());
      break;
    case Kind::View:
      AppendRelation(broken, before.As<ViewDefinition>(),
                     after.As<ViewDefinition>());
      break;
    case Kind::Function:
      AppendFunction(broken, before.header.oid, before.As<FunctionDefinition>(),
                     after.As<FunctionDefinition>());
      break;
    case Kind::Type:
      if (before.As<TypeDefinition>().type != after.As<TypeDefinition>().type) {
        broken.emplace_back(before.header.oid, How::Type);
      }
      break;
    default:
      break;
  }
  return broken;
}

bool Breaks(const Broken& broken, const Object& user, Oid part) {
  switch (broken.how) {
    case How::Type:
      return user.header.kind != Kind::Sequence;
    case How::IndexedResult:
      return user.header.kind == Kind::Index;
    case How::RowType: {
      const auto holds = [&](const duckdb::LogicalType& type) {
        return absl::c_binary_search(UsesOf(type), broken.referenced);
      };
      if (const auto* table = user.If<TableDefinition>()) {
        const auto* column = ColumnOf(*table, part);
        return column && holds(column->type);
      }
      if (const auto* function = user.If<FunctionDefinition>()) {
        return absl::c_any_of(function->parameters,
                              [&](const Parameter& parameter) {
                                return parameter.type && holds(*parameter.type);
                              }) ||
               absl::c_any_of(function->result,
                              [&](const ResultColumn& column) {
                                return holds(column.type);
                              });
      }
      return user.header.kind == Kind::Type;
    }
    default:
      return true;
  }
}

}  // namespace sdb::catalog
