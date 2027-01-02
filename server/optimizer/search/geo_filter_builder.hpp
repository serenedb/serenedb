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

#include <absl/status/status.h>

#include <optional>

#include "server/optimizer/search/filter_builder.hpp"
#include "server/planner/expression/expression.hpp"

namespace sdb::connector {

struct FilterContext;
struct NearestSpec;

bool IsGeoPredicate(const duckdb::Expression& expr);

bool ContainsGeoPredicate(const duckdb::Expression& expr);

std::optional<bool> FindsNearShapes(const duckdb::Expression& expr);

std::optional<absl::Status> TryGeoPredicate(BoolTarget filter,
                                            const FilterContext& ctx,
                                            const duckdb::Expression& expr);

std::shared_ptr<const NearestSpec> NearestBy(const FilterContext& ctx,
                                             const duckdb::Expression& distance,
                                             uint64_t rows, bool keeps_ties);

}  // namespace sdb::connector
