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
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/on_create_conflict.hpp"
#include "server/catalog/statement/change.hpp"

namespace sdb::catalog {

struct NewObject {
  Object object;
  std::vector<Object> together;
  std::shared_ptr<const Definition> before;
  std::string notice;
  duckdb::OnCreateConflict on_conflict =
    duckdb::OnCreateConflict::ERROR_ON_CONFLICT;
};

Header NewHeader(const Change& change, Kind kind, Oid oid, Oid parent,
                 std::string name, Oid owner = 0);
void MakeTemporarySchema(Change& change, Oid& schema);

const Object* NameHolder(const Change& change, const Object& created);
const Object* ReplacedBy(const Change& change, const Object& created);
std::string AlreadyExists(const Object& holder, std::string_view name);

const Object* Create(Change& change, NewObject created);

}  // namespace sdb::catalog
