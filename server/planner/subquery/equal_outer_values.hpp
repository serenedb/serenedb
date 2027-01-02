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

#include <absl/functional/function_ref.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

bool HasSeveralRepresentations(const LogicalType& type);
bool EqualColumnsCanDiffer(const LogicalType& type);
void AppendRepresentationKeys(ClientContext& context,
                              LogicalProjection& projection,
                              const LogicalType& type, ColumnBinding source);

using IsOuterColumn = absl::FunctionRef<bool(const ColumnBinding&)>;

bool TellsEqualValuesApart(IsOuterColumn is_outer,
                           optional_ptr<const LogicalOperator> plan,
                           optional_ptr<const Expression> condition);

}  // namespace duckdb
