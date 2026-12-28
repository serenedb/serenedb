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

#include "server/session/settings/login.hpp"

#include <absl/strings/match.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/view.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace sdb {
namespace {

std::optional<catalog::SearchPath> SetPath(
  const catalog::CatalogVersion& stored, catalog::Oid role,
  catalog::Oid database) {
  std::optional<std::string_view> text;
  for (const auto& setting : LoginSettings(stored, role, database)) {
    if (absl::EqualsIgnoreCase(setting.name, "search_path")) {
      text = setting.value;
    }
  }
  if (!text) {
    return std::nullopt;
  }
  return catalog::ParseSearchPath(*text);
}

}  // namespace

std::vector<LoginSetting> LoginSettings(const catalog::CatalogVersion& stored,
                                        catalog::Oid role,
                                        catalog::Oid database) {
  std::vector<LoginSetting> settings;
  const auto add = [&](catalog::Oid scope, catalog::Oid owner) {
    const auto name = catalog::SettingName(owner);
    const auto& object =
      stored.Find(stored.Find({scope, catalog::NameSet::Settings, name}));
    if (!object) {
      return;
    }
    for (const auto& [setting, value] :
         object->As<catalog::SettingDefinition>().values) {
      settings.emplace_back(setting, value);
    }
  };
  add(0, 0);
  add(database, 0);
  add(0, role);
  add(database, role);
  return settings;
}

catalog::SearchPathPtr LoginPath(const catalog::CatalogVersion& stored,
                                 catalog::Oid role, catalog::Oid database) {
  static const auto kDefault =
    std::make_shared<const catalog::SearchPath>(catalog::SearchPath{
      .entries =
        {
          {
            .schema = std::string{catalog::kUserSchema},
            .type = catalog::PathEntry::Type::User,
          },
          {.schema = std::string{catalog::kPublicSchema}},
        },
    });
  auto path = SetPath(stored, role, database);
  return path ? std::make_shared<const catalog::SearchPath>(*std::move(path))
              : kDefault;
}

catalog::SearchPathPtr PathAt(duckdb::ClientContext& context,
                              catalog::Oid place) {
  const auto& login = ConnectionContext::Get(context).Session().LoggedIn();
  if (place == login.database) {
    return login.path;
  }
  const auto& view = ConnectionContext::Get(context).View();
  const auto& object = view.Get(place);
  if (object.header.kind == catalog::Kind::Server) {
    catalog::SearchPath path;
    if (auto inside = catalog::DefaultNamespaceOf(context, object)) {
      path.entries.push_back({.schema = std::move(inside->front())});
    }
    return std::make_shared<const catalog::SearchPath>(std::move(path));
  }
  return login.database == 0 ? login.path
                             : LoginPath(view.Stored(), login.role, place);
}

}  // namespace sdb
