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

#include <iresearch/common/types/value.hpp>
#include <memory>
#include <string>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/privileges.h"
#include "catalog/version.h"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb::catalog {

struct UsedObject {
  Oid oid = 0;
  std::weak_ptr<const Definition> definition;
};

struct UsedName {
  NameKey name;
  Oid oid = 0;
};

struct UsedOwner {
  Oid object = 0;
  Oid owner = 0;
};

struct UsedRight {
  Oid role = 0;
  Oid object = 0;
  Oid column = 0;
  AclMode use = AclMode::NoRights;
};

struct UsedList {
  Oid referenced = 0;
  Kind kind = Kind::None;
  std::vector<Oid> found;
};

struct UsedSetting {
  std::string name;
  duckdb::Value value;
};

struct WrittenInPlace {
  Oid table = 0;
  std::vector<Oid> columns;
};

struct UsedRemote {
  Oid server = 0;
  uint64_t number = 0;
};

enum class PlanState : uint8_t {
  Current,
  CheckRights,
  Replan,
};

class PlanUses final {
 public:
  PlanState Check(duckdb::ClientContext& context);

  std::vector<UsedObject> objects;
  std::vector<UsedName> names;
  std::vector<UsedOwner> owners;
  std::vector<UsedList> lists;
  std::vector<UsedRight> rights;
  std::vector<UsedSetting> settings;
  std::vector<UsedRemote> remotes;
  std::vector<WrittenInPlace> written_in_place;
  bool facts_from_data = false;

 private:
  Tick _published = 0;
  uint64_t _session = 0;
  uint64_t _settings = 0;
};

}  // namespace sdb::catalog
