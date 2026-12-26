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

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

using named_parameter_type_map_t = identifier_map_t<LogicalType>;
using named_parameter_map_t = identifier_map_t<Value>;
using named_argument_map_t = InsertionOrderPreservingMap<Value, Identifier>;

}  // namespace duckdb
