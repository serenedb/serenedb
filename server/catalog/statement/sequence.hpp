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

#include <cstdint>
#include <optional>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/parser/info/create_sequence.hpp"
#include "server/parser/qualified_name.hpp"

namespace sdb::catalog {

SequenceDefinition NewSequence(const duckdb::SequenceOptions& options);
void RequireIdentityType(const duckdb::LogicalType& type);
void SetIdentityType(SequenceDefinition& sequence,
                     const duckdb::LogicalType& type);

void OwnSequence(Change& change, Object& sequence,
                 const duckdb::QualifiedColumnName& owned_by);
void RestartSequence(Change& change, const Object& sequence,
                     std::optional<int64_t> with);

}  // namespace sdb::catalog
