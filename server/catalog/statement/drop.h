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

#include <span>
#include <string>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/statement/change.h"

namespace sdb::catalog {

struct Dropped {
  ObjectPtr object;
  Oid part = 0;
  bool default_only = false;
};

void Drop(Change& change, std::span<const Dropped> targets, bool cascade);
void DropReplaced(Change& change, const Object& replaced,
                  std::span<const Dropped> targets);

ObjectPtr Without(const Object& object, std::span<const Dropped> parts);

bool Reads(const duckdb::ParsedExpression& expression, Oid column);
bool Uses(const CatalogView& view, const duckdb::LogicalType& type, Oid object);

std::string OtherObjects(size_t count);

}  // namespace sdb::catalog
