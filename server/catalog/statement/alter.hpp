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

#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"

namespace sdb::catalog {

void Rename(Change& change, const Object& object, std::string new_name);
void SetSchema(Change& change, const Object& object, const Object& schema);
void SetOwner(Change& change, const Object& object, const Object& owner);
void GiveTo(Change& change, const Object& object, Oid owner);
void SetComment(Change& change, const Object& object, Oid part,
                std::string comment);

void DropEmptyParts(Header& header);

Oid ConstraintNamed(const Domain& domain, std::string_view name) noexcept;
std::vector<const Object*> OwnedSequences(const Change& change,
                                          const Object& table);
const Object* RefreshJobOf(const Change& change, const Object& index);
void RequirePassword(const RoleAccess& role, bool password_required);
void CheckNewOwner(const Change& change, const Object& object,
                   const Object& owner);

}  // namespace sdb::catalog
