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

#include <memory>
#include <vector>

#include "server/parser/tree_delete.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"

namespace duckdb {

std::unique_ptr<Expression> BindDecodeSortKey(std::unique_ptr<Expression> sort_key, child_list_t<LogicalType> columns,
                                              std::vector<OrderModifiers> modifiers);

} // namespace duckdb
