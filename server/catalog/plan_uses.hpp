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

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/user_settings.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/version.hpp"
#include "server/catalog/view.hpp"

namespace sdb::catalog {

struct UsedData {
  Oid relation = 0;
  duckdb::TableIndex scan;
  std::optional<Tick> written;
  std::optional<Tick> arranged;
};

class PlanUses final {
 public:
  explicit PlanUses(duckdb::ClientContext& context);

  void NoteObject(const Object& object);
  void NoteOwner(const CatalogView& view, const Object& object);
  void NoteName(const CatalogVersion& version, const NameView& name, Oid found);
  void NoteFunctions(const CatalogVersion& version, Oid schema,
                     std::string_view name);
  void NoteList(const CatalogView& view, Oid referenced, Kind kind);
  void NoteRight(const RoleAccess& role, const Object& object, AclMode use);
  void NoteMissing(const RoleAccess& role, const Object& object, AclMode use);
  void NoteRight(const RoleAccess& role, const Object& relation,
                 std::span<const Oid> columns, AclMode use);
  void NoteRemote(Oid server, uint64_t number);
  void NoteWrittenInPlace(const Object& table,
                          std::span<const duckdb::PhysicalIndex> columns);
  void NoteData(duckdb::ClientContext& context, const Object& relation,
                duckdb::TableIndex scan);
  void NoteSetting(uint32_t index) noexcept;
  void NoteSetting(std::string_view name, const duckdb::Value& value);

  std::span<const UsedData> Data() const noexcept { return _data; }
  void DependsOnData() noexcept { _depends_on_data = true; }
  void ReadsPointsOnly() noexcept { _points_only = true; }
  void DependsOnSegments() noexcept { _depends_on_segments = true; }
  void ReadsElsewhere() noexcept { _reads_elsewhere = true; }
  void Outdate() noexcept { _outdated.store(true, std::memory_order_relaxed); }

  void Finish(duckdb::ClientContext& context);
  bool Holds(duckdb::ClientContext& context);

 private:
  static constexpr size_t kBits = 64;

  struct Numbers {
    explicit Numbers(duckdb::ClientContext& context);
    bool operator==(const Numbers&) const = default;

    uint64_t stored;
    uint64_t newest;
    uint64_t session;
    uint64_t settings;
    uint64_t global_settings;
    CurrentPlace current;
    Oid session_role;
    Oid current_role;
  };

  struct UsedObject {
    Oid oid = 0;
    const Definition* definition = nullptr;
  };

  struct UsedOwner {
    auto operator<=>(const UsedOwner&) const = default;

    Oid object = 0;
    Oid owner = 0;
  };

  struct UsedName {
    NameKey name;
    Oid found = 0;
    bool session = false;
  };

  struct UsedFunctions {
    Oid schema = 0;
    std::string name;
    std::vector<Oid> found;
  };

  struct UsedList {
    Oid referenced = 0;
    Kind kind = Kind::None;
    std::vector<Oid> found;
  };

  struct UsedRight {
    auto operator<=>(const UsedRight&) const = default;

    Oid role = 0;
    Oid role_database = 0;
    Oid object = 0;
    bool is_missing = false;
    bool of_columns = false;
    AclMode use = AclMode::NoRights;
    std::vector<Oid> columns;
  };

  struct UsedSetting {
    uint32_t index = 0;
    duckdb::Value value;
  };

  struct NamedSetting {
    std::string name;
    duckdb::Value value;
  };

  struct UsedRemote {
    auto operator<=>(const UsedRemote&) const = default;

    Oid server = 0;
    uint64_t number = 0;
  };

  struct WrittenInPlace {
    Oid table = 0;
    std::vector<duckdb::PhysicalIndex> columns;
  };

  bool SameSession(const Numbers& now) const noexcept;
  bool SameObjects(const CatalogView& view) const;
  bool SameNames(const CatalogView& view) const;
  bool SameSettings(duckdb::ClientContext& context) const;
  bool SameRights(const CatalogView& view) const;
  bool SameRemotes(duckdb::ClientContext& context) const;
  bool SameData(duckdb::ClientContext& context) const;

  const Object* Known(Oid oid) const noexcept {
    return (IsSession(oid) ? *_session : *_stored).Find(oid).get();
  }

  Numbers _numbers;
  const CatalogVersion* _stored;
  const CatalogVersion* _session;
  std::array<uint64_t, duckdb::kMaxSettings / kBits> _read_settings{};
  std::vector<UsedObject> _objects;
  std::vector<std::shared_ptr<const Definition>> _definitions;
  std::vector<UsedOwner> _owners;
  std::vector<UsedName> _names;
  std::vector<UsedFunctions> _functions;
  std::vector<UsedList> _lists;
  std::vector<UsedRight> _rights;
  std::vector<UsedSetting> _settings;
  std::vector<NamedSetting> _named_settings;
  std::vector<UsedRemote> _remotes;
  std::vector<WrittenInPlace> _written_in_place;
  std::vector<UsedData> _data;
  bool _depends_on_data = false;
  bool _points_only = false;
  bool _depends_on_segments = false;
  bool _reads_elsewhere = false;
  std::atomic<bool> _outdated{false};
};

}  // namespace sdb::catalog
