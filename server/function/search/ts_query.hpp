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

#include "iresearch/types/cast/default.hpp"

namespace duckdb {

class BuiltinFunctions;

}  // namespace duckdb
namespace sdb::connector {

// Registers everything TSQUERY: the value type and modifier types
// (tokenize/boost), casts, constructors, parser functions, operators,
// predicate stubs and the constant-folding optimizer pass.
void RegisterTSQueryFunctions(duckdb::BuiltinFunctions& loader);

// The cast annotates a predicate for an index, and throws if none claims it
bool AnnotatesPredicate(const duckdb::BoundCastInfo& cast);

}  // namespace sdb::connector
