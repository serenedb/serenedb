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

#include "connector/functions/es_alias.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <simdjson.h>

#include <algorithm>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/enums/database_modification_type.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar/string_common.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/operator/logical_create.hpp>
#include <iresearch/planner/planner.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <map>
#include <memory>
#include <utility>

#include "connector/common.h"
#include "connector/functions/es_common.h"
#include "connector/functions/es_settings.h"
#include "network/http/es/dsl.h"
#include "server/utils/simdjson_sink.h"
#include "utils/json_builder.h"

namespace sdb::connector {
namespace {

constexpr std::string_view kAll = "_all";

bool IsPattern(std::string_view name) { return absl::StrContains(name, '*'); }

bool MatchesPattern(std::string_view name, std::string_view pattern) {
  return pattern == kAll || duckdb::Glob(name.data(), name.size(),
                                         pattern.data(), pattern.size(), false);
}

duckdb::Catalog& EsCatalog(duckdb::ClientContext& context) {
  return duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
}

duckdb::optional_ptr<duckdb::CatalogEntry> FindEsRelation(
  duckdb::CatalogEntryRetriever& retriever, std::string_view name) {
  auto& context = retriever.GetContext();
  const duckdb::EntryLookupInfo lookup{
    duckdb::CatalogType::TABLE_ENTRY,
    duckdb::QualifiedName{duckdb::DatabaseManager::GetDefaultDatabase(context),
                          duckdb::Identifier{kEsSchema},
                          duckdb::Identifier{name}}};
  if (auto entry = retriever.GetEntry(duckdb::AclMode::NoRights, lookup,
                                      duckdb::OnEntryNotFound::RETURN_NULL)) {
    return entry;
  }
  // Privileges on an alias are the ones on its indices, so its view is found
  // without any on the view itself.
  auto entry = duckdb::CatalogEntryRetriever{duckdb::NoCheck, context}.GetEntry(
    duckdb::AclMode::NoRights, lookup, duckdb::OnEntryNotFound::RETURN_NULL);
  if (entry && catalog::ReadEsAlias(*entry) &&
      duckdb::Check<duckdb::AclMode::Usage>(context, retriever.LookupRole(),
                                            entry->ParentSchema(context))) {
    return entry;
  }
  return nullptr;
}

duckdb::TableCatalogEntry& AliasedTable(
  duckdb::CatalogEntryRetriever& retriever, std::string_view alias,
  const catalog::EsAliasMember& member) {
  auto table = FindEsTable(duckdb::AclMode::NoRights, retriever,
                           member.table.GetIdentifierName());
  if (!table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied for an index of alias ", alias));
  }
  return *table;
}

struct NamedAlias {
  std::string name;
  catalog::EsAliasMembers members;

  bool Has(const duckdb::TableCatalogEntry& table) const {
    return absl::c_any_of(members, [&](const catalog::EsAliasMember& member) {
      return IsMember(member) && member.table == table.name;
    });
  }

  static bool IsMember(const catalog::EsAliasMember& member) {
    return member.schema.GetIdentifierName() == kEsSchema;
  }
};

struct EsNames {
  EsTables tables;
  std::vector<NamedAlias> aliases;

  explicit EsNames(duckdb::CatalogEntryRetriever& retriever) {
    auto& context = retriever.GetContext();
    auto schema = EsCatalog(context).GetSchema(
      duckdb::NoCheck, context, duckdb::Identifier{kEsSchema},
      duckdb::OnEntryNotFound::RETURN_NULL);
    if (!schema) {
      return;
    }
    const auto view = retriever.View(*schema);
    schema->Scan(
      context, duckdb::CatalogType::TABLE_ENTRY,
      [&](duckdb::CatalogEntry& entry) {
        if (entry.type == duckdb::CatalogType::TABLE_ENTRY) {
          if (retriever.Shows(entry, view)) {
            tables.emplace_back(entry.Cast<duckdb::TableCatalogEntry>());
          }
        } else if (auto members = catalog::ReadEsAlias(entry)) {
          aliases.emplace_back(entry.name.GetIdentifierName(),
                               std::move(*members));
        }
      });
    absl::c_sort(aliases, [](const NamedAlias& lhs, const NamedAlias& rhs) {
      return lhs.name < rhs.name;
    });
  }

  EsTables Matching(std::string_view pattern) const {
    EsTables matching;
    for (const auto table : tables) {
      if (MatchesPattern(table.get().name.GetIdentifierName(), pattern) ||
          absl::c_any_of(aliases, [&](const NamedAlias& alias) {
            return MatchesPattern(alias.name, pattern) && alias.Has(table);
          })) {
        matching.push_back(table);
      }
    }
    return matching;
  }
};

[[noreturn]] void ThrowInvalidIndexName(std::string_view name,
                                        std::string_view why) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                  ERR_MSG("Invalid index name [", name, "], ", why));
}

[[noreturn]] void ThrowInvalidAliasName(std::string_view name,
                                        std::string_view why) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                  ERR_MSG("Invalid alias name [", name, "]: ", why));
}

[[noreturn]] void ThrowMalformed(std::string_view why) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_JSON_TEXT), ERR_MSG(why));
}

void ValidateAliasName(std::string_view name) {
  if (absl::StartsWith(name, "_") || absl::StartsWith(name, "-") ||
      absl::StartsWith(name, "+")) {
    ThrowInvalidAliasName(name, "must not start with '_', '-', or '+'");
  }
  if (name.find_first_of(" \"*,/<>?\\|") != std::string_view::npos) {
    ThrowInvalidAliasName(
      name,
      R"(must not contain the following characters [' ','"','*',',','/','<',)"
      R"('>','?','\','|'])");
  }
  for (const char c : {'#', ':'}) {
    if (absl::StrContains(name, c)) {
      ThrowInvalidAliasName(
        name, absl::StrCat("must not contain '", std::string_view{&c, 1}, "'"));
    }
  }
  if (name == "." || name == "..") {
    ThrowInvalidAliasName(name, "must not be '.' or '..'");
  }
  if (name.size() > 255) {
    ThrowInvalidAliasName(name, "name is too long");
  }
}

duckdb::TableCatalogEntry& RequireEsTable(
  duckdb::CatalogEntryRetriever& retriever, std::string_view name) {
  auto entry = FindEsRelation(retriever, name);
  if (entry && catalog::ReadEsAlias(*entry)) {
    ThrowMatchesAlias(name);
  }
  if (!entry || entry->type != duckdb::CatalogType::TABLE_ENTRY) {
    ThrowNoSuchIndex(name);
  }
  return entry->Cast<duckdb::TableCatalogEntry>();
}

void DropEntry(duckdb::ClientContext& context, duckdb::CatalogType type,
               const duckdb::Identifier& name) {
  auto& db_catalog = EsCatalog(context);
  duckdb::DropInfo drop;
  drop.type = type;
  drop.SetQualifiedName(duckdb::QualifiedName{
    db_catalog.GetName(), duckdb::Identifier{kEsSchema}, name});
  drop.cascade = type == duckdb::CatalogType::TABLE_ENTRY;
  drop.if_not_found = duckdb::OnEntryNotFound::RETURN_NULL;
  db_catalog.DropEntry(context, drop);
}

// An index named by filtered aliases alone is read through any of their
// filters; one that is also named otherwise is read as a whole.
void ReadFilters(const EsNames& names, std::span<const std::string_view> parts,
                 const EsIndicesOptions& options, std::span<EsIndex> indices) {
  irs::containers::FlatHashSet<std::string_view> named;
  for (auto part : parts) {
    const bool exclude = absl::ConsumePrefix(&part, "-");
    const auto name = [&](std::string_view found) {
      if (exclude) {
        named.erase(found);
      } else {
        named.insert(found);
      }
    };
    if (!IsPattern(part) || !options.expand_wildcards) {
      name(part);
      continue;
    }
    for (const auto table : names.tables) {
      if (const auto& index = table.get().name.GetIdentifierName();
          MatchesPattern(index, part)) {
        name(index);
      }
    }
    for (const auto& alias : names.aliases) {
      if (MatchesPattern(alias.name, part)) {
        name(alias.name);
      }
    }
  }
  for (auto& [table, filters] : indices) {
    if (named.contains(table.name.GetIdentifierName())) {
      continue;
    }
    std::vector<std::string_view> each;
    const bool whole =
      absl::c_any_of(names.aliases, [&](const NamedAlias& alias) {
        const auto member =
          named.contains(alias.name)
            ? absl::c_find_if(alias.members,
                              [&](const catalog::EsAliasMember& member) {
                                return NamedAlias::IsMember(member) &&
                                       member.table == table.name;
                              })
            : alias.members.end();
        if (member == alias.members.end()) {
          return false;
        }
        each.emplace_back(member->filter);
        return member->filter.empty();
      });
    if (!whole && !each.empty()) {
      filters = absl::StrCat("[", absl::StrJoin(each, ","), "]");
    }
  }
}

class AliasChanges {
 public:
  AliasChanges(duckdb::ClientContext& context, const duckdb::RoleAccess& role)
    : _context{context}, _role{role}, _retriever{context, role} {}

  void Resolve(EsAliasAction& action) {
    std::vector<std::string> indices;
    for (const auto& index : action.indices) {
      if (IsPattern(index) || index == kAll) {
        const auto matching = EsNames{_retriever}.Matching(index);
        if (matching.empty()) {
          ThrowNoSuchIndex(index);
        }
        for (const auto table : matching) {
          indices.emplace_back(table.get().name.GetIdentifierName());
        }
      } else {
        RequireEsTable(_retriever, index);
        indices.push_back(index);
      }
    }
    absl::c_sort(indices);
    indices.erase(std::ranges::unique(indices).begin(), indices.end());
    action.indices = std::move(indices);
  }

  void DropIndices(const EsAliasAction& action) {
    for (const auto& index : action.indices) {
      auto& table = RequireEsTable(_retriever, index);
      duckdb::Check<duckdb::AclMode::Drop>(_context, _role, table).Require();
      DropEntry(_context, duckdb::CatalogType::TABLE_ENTRY, table.name);
    }
  }

  void Load() {
    for (auto& [name, members] : EsNames{_retriever}.aliases) {
      std::erase_if(members, [](const catalog::EsAliasMember& member) {
        return !NamedAlias::IsMember(member);
      });
      _before.emplace(name, members);
      _after.emplace(name, std::move(members));
    }
  }

  void Add(const EsAliasAction& action) {
    for (const auto& index : action.indices) {
      auto& table = RequireEsTable(_retriever, index);
      RequireOwned(table);
      const auto wrong =
        action.filter.empty()
          ? std::string{}
          : network::http::es::QueryError(action.filter,
                                          EsMappings(_context, table, true));
      for (const auto& name : action.aliases) {
        ValidateAliasName(name);
        if (!wrong.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("failed to parse filter for alias [", name, "]: ", wrong));
        }
        if (!_before.contains(name) && FindEsRelation(_retriever, name)) {
          ThrowInvalidAliasName(
            name,
            "an index, data stream, ESQL view, or ESQL dataset exists with the "
            "same name as the alias");
        }
        auto& members = _after[name];
        auto member = Find(members, table);
        if (member == members.end()) {
          member = members.insert(
            member, {duckdb::Identifier{kEsSchema}, table.name, {}, {}});
        }
        member->is_write_index = action.is_write_index;
        member->filter = action.filter;
      }
    }
  }

  void Remove(EsAliasAction& action) {
    action.found = false;
    for (const auto& index : action.indices) {
      const auto& table = RequireEsTable(_retriever, index);
      for (const auto& name : action.aliases) {
        for (auto& [alias, members] : _before) {
          if ((name != alias && !MatchesPattern(alias, name)) ||
              Find(members, table) == members.end()) {
            continue;
          }
          action.found = true;
          RequireOwned(table);
          auto& left = _after[alias];
          if (auto member = Find(left, table); member != left.end()) {
            left.erase(member);
          }
        }
      }
    }
  }

  void Install() {
    for (auto& [name, members] : _after) {
      absl::c_sort(members, [](const auto& lhs, const auto& rhs) {
        return lhs.table.GetIdentifierName() < rhs.table.GetIdentifierName();
      });
      const auto before = _before.find(name);
      if (before != _before.end() && Same(before->second, members)) {
        continue;
      }
      if (members.empty()) {
        if (before != _before.end()) {
          auto entry = FindEsRelation(_retriever, name);
          SDB_ASSERT(entry);
          duckdb::Check<duckdb::AclMode::Drop>(_context, _role, *entry)
            .Require();
          DropEntry(_context, duckdb::CatalogType::VIEW_ENTRY, entry->name);
        }
        continue;
      }
      CheckWriteIndex(name, members);
      Create(name, members);
    }
  }

 private:
  using Aliases = std::map<std::string, catalog::EsAliasMembers>;

  static bool Same(const catalog::EsAliasMembers& lhs,
                   const catalog::EsAliasMembers& rhs) {
    return absl::c_equal(lhs, rhs, [](const auto& a, const auto& b) {
      return a.table == b.table && a.is_write_index == b.is_write_index &&
             a.filter == b.filter;
    });
  }

  static catalog::EsAliasMembers::iterator Find(
    catalog::EsAliasMembers& members, const duckdb::TableCatalogEntry& table) {
    return absl::c_find_if(
      members, [&](const auto& member) { return member.table == table.name; });
  }

  static void CheckWriteIndex(std::string_view name,
                              const catalog::EsAliasMembers& members) {
    std::vector<std::string> writers;
    for (const auto& member : members) {
      if (member.is_write_index.value_or(false)) {
        writers.push_back(member.table.GetIdentifierName());
      }
    }
    if (writers.size() > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("alias [", name, "] has more than one write ",
                              "index [", absl::StrJoin(writers, ","), "]"));
    }
  }

  void RequireOwned(const duckdb::TableCatalogEntry& table) {
    duckdb::Check<duckdb::AclMode::Own>(_context, _role, table).Require();
  }

  void Create(const std::string& name, const catalog::EsAliasMembers& members) {
    auto info = std::make_unique<duckdb::CreateViewInfo>();
    info->SetQualifiedName(duckdb::QualifiedName{
      duckdb::DatabaseManager::GetDefaultDatabase(_context),
      duckdb::Identifier{kEsSchema}, duckdb::Identifier{name}});
    info->on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    info->security_invoker = true;
    info->query = catalog::EsAliasQuery(members);
    auto statement = std::make_unique<duckdb::CreateStatement>();
    statement->info = std::move(info);
    duckdb::Planner planner{_context};
    planner.binder->BindAsFunctionBody(_role);
    planner.CreatePlan(std::move(statement));
    EsCatalog(_context).CreateView(_context,
                                   planner.plan->Cast<duckdb::LogicalCreate>()
                                     .info->Cast<duckdb::CreateViewInfo>());
  }

  duckdb::ClientContext& _context;
  const duckdb::RoleAccess& _role;
  duckdb::CatalogEntryRetriever _retriever;
  Aliases _before;
  Aliases _after;
};

using JsonValue = simdjson::ondemand::value;

std::string ReadName(JsonValue value, std::string_view key) {
  std::string_view name;
  if (value.get_string().get(name) != simdjson::SUCCESS) {
    ThrowMalformed(absl::StrCat("[", key, "] must be a string"));
  }
  if (name.empty()) {
    ThrowMalformed(absl::StrCat("[", key, "] can't be empty string"));
  }
  return std::string{name};
}

std::vector<std::string> ReadNames(JsonValue value, std::string_view key) {
  if (value.type() != simdjson::ondemand::json_type::array) {
    return {ReadName(value, key)};
  }
  std::vector<std::string> names;
  for (auto element : value.get_array()) {
    names.push_back(ReadName(element.value(), key));
  }
  if (names.empty()) {
    ThrowMalformed(absl::StrCat("[", key, "] can't be empty"));
  }
  return names;
}

bool ReadFlag(JsonValue value) {
  if (bool flag; value.get_bool().get(flag) == simdjson::SUCCESS) {
    return flag;
  }
  std::string_view text;
  if (value.get_string().get(text) == simdjson::SUCCESS) {
    if (text == "true" || text == "false") {
      return text == "true";
    }
  } else {
    text = absl::StripAsciiWhitespace(value.raw_json_token());
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Failed to parse value [", text,
                          "] as only [true] or [false] are allowed."));
}

// Empty for one that matches every document.
std::string ReadFilter(JsonValue value) {
  const auto unexpected = [](std::string_view token) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_JSON_TEXT),
                    ERR_MSG("Unexpected token [", token, "]"));
  };
  switch (value.type()) {
    case simdjson::ondemand::json_type::object:
      break;
    case simdjson::ondemand::json_type::array:
      unexpected("START_ARRAY");
      break;
    case simdjson::ondemand::json_type::null:
      unexpected("VALUE_NULL");
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Unsupported field [filter]"));
  }
  const std::string_view json = value.raw_json();
  std::string filter;
  auto error = simdjson::SUCCESS;
  filter.resize_and_overwrite(json.size(), [&](char* data, size_t size) {
    error = simdjson::minify(json.data(), json.size(), data, size);
    return error == simdjson::SUCCESS ? size : 0;
  });
  if (error != simdjson::SUCCESS) {
    ThrowMalformed("malformed [filter]");
  }
  if (filter == "{}") {
    filter.clear();
  }
  return filter;
}

bool ReadAliasOption(std::string_view key, JsonValue value,
                     EsAliasAction& action) {
  if (key == "is_write_index") {
    action.is_write_index = ReadFlag(value);
    return true;
  }
  if (key == "filter") {
    action.filter = ReadFilter(value);
    return true;
  }
  if (key == "routing" || key == "index_routing" || key == "indexRouting" ||
      key == "index-routing" || key == "search_routing" ||
      key == "searchRouting" || key == "search-routing" ||
      (key == "is_hidden" && ReadFlag(value))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("[", key, "] of an alias is not supported yet"));
  }
  return key == "is_hidden";
}

EsAliasAction ReadAction(std::string_view type,
                         simdjson::ondemand::object fields) {
  EsAliasAction action;
  if (type == "add") {
    action.type = EsAliasAction::Type::Add;
  } else if (type == "remove") {
    action.type = EsAliasAction::Type::Remove;
  } else if (type == "remove_index") {
    action.type = EsAliasAction::Type::RemoveIndex;
  } else {
    ThrowMalformed(absl::StrCat("[alias_action] unknown field [", type, "]"));
  }
  const bool drops = action.type == EsAliasAction::Type::RemoveIndex;
  for (auto field : fields) {
    const std::string_view key = field.unescaped_key();
    JsonValue value = field.value();
    if (key == "index" || key == "indices") {
      if (!action.indices.empty()) {
        ThrowMalformed("Only one of [index] and [indices] is supported");
      }
      action.indices = ReadNames(value, key);
    } else if (!drops && (key == "alias" || key == "aliases")) {
      if (!action.aliases.empty()) {
        ThrowMalformed("Only one of [alias] and [aliases] is supported");
      }
      action.aliases = ReadNames(value, key);
    } else if (action.type == EsAliasAction::Type::Remove &&
               key == "must_exist") {
      action.must_exist = ReadFlag(value);
    } else if (action.type != EsAliasAction::Type::Add ||
               !ReadAliasOption(key, value, action)) {
      ThrowMalformed(absl::StrCat("[", type, "] unknown field [", key, "]"));
    }
  }
  if (!drops && action.aliases.empty()) {
    ThrowMalformed("One of [alias] or [aliases] is required");
  }
  if (action.indices.empty()) {
    ThrowMalformed("One of [index] or [indices] is required");
  }
  return action;
}

std::vector<EsAliasAction> ReadActions(std::string_view body) {
  std::vector<EsAliasAction> actions;
  utils::JsonParser json;
  try {
    if (json.Parse(body) != simdjson::SUCCESS) {
      ThrowMalformed("request body must be JSON");
    }
    for (auto field : json.Document().get_object()) {
      const std::string_view key = field.unescaped_key();
      if (key != "actions") {
        ThrowMalformed(absl::StrCat("[aliases] unknown field [", key, "]"));
      }
      for (auto entry : field.value().get_array()) {
        bool seen = false;
        for (auto action : entry.get_object()) {
          if (std::exchange(seen, true)) {
            ThrowMalformed("Too many operations declared on operation entry");
          }
          actions.push_back(
            ReadAction(action.unescaped_key(), action.value().get_object()));
        }
      }
    }
    if (!json.Document().at_end()) {
      ThrowMalformed("request body must be one JSON object");
    }
  } catch (const simdjson::simdjson_error& e) {
    ThrowMalformed(absl::StrCat("malformed [actions]: ", e.what()));
  }
  return actions;
}

struct EsAliasesState final : duckdb::GlobalTableFunctionState {
  struct Row {
    std::string index;
    std::optional<std::string> alias;
    std::optional<bool> is_write_index;
    std::string filter;
  };

  duckdb::RoleAccess role;
  std::vector<Row> rows;
  size_t offset = 0;
  bool loaded = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsAliasesState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

struct EsIndicesBindData final : duckdb::TableFunctionData {
  std::string expression;
  std::optional<std::string> aliases;
  EsIndicesOptions options;
  bool internal = false;
};

std::unique_ptr<EsIndicesBindData> BindIndices(
  duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsIndicesBindData>();
  if (!input.inputs[0].IsNull()) {
    data->expression = input.inputs[0].GetValue<std::string>();
  }
  std::span<const duckdb::Value> rest{input.inputs};
  rest = rest.subspan(1);
  if (!rest.empty() &&
      rest.front().type().id() != duckdb::LogicalTypeId::BOOLEAN) {
    if (!rest.front().IsNull()) {
      data->aliases = rest.front().GetValue<std::string>();
    }
    rest = rest.subspan(1);
  }
  data->options = EsIndicesOptions::Read(rest);
  return data;
}

struct EsIndicesState final : duckdb::GlobalTableFunctionState {
  duckdb::RoleAccess role;
  std::vector<EsIndex> indices;
  size_t offset = 0;
  bool loaded = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsIndicesState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

std::unique_ptr<duckdb::FunctionData> EsIndicesBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  names = {"index", "mappings", "filters", "settings"};
  return_types.assign(names.size(), duckdb::LogicalType::VARCHAR);
  return BindIndices(input);
}

std::unique_ptr<duckdb::FunctionData> EsSearchedBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = EsIndicesBind(context, input, return_types, names);
  data->Cast<EsIndicesBindData>().internal = true;
  return data;
}

// Empty text is NULL.
void SetText(duckdb::Vector& column, size_t row, std::string_view text) {
  if (text.empty()) {
    duckdb::FlatVector::ValidityMutable(column).SetInvalid(row);
  } else {
    SetString(column, row, text);
  }
}

void EsIndicesExecute(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsIndicesState>();
  const auto& data = input.bind_data->Cast<EsIndicesBindData>();
  if (!std::exchange(state.loaded, true)) {
    duckdb::CatalogEntryRetriever retriever{context, state.role};
    state.indices = ResolveEsIndices(retriever, data.expression, data.options);
  }
  const auto count =
    std::min<size_t>(state.indices.size() - state.offset, STANDARD_VECTOR_SIZE);
  for (size_t row = 0; row < count; ++row, ++state.offset) {
    const auto& [table, filters] = state.indices[state.offset];
    SetString(output.data[0], row, table.name.GetIdentifierName());
    SetString(output.data[1], row, EsMappings(context, table, data.internal));
    SetText(output.data[2], row, filters);
    SetText(output.data[3], row,
            data.internal
              ? std::string{}
              : EsSettingsJson(table.name.GetIdentifierName(), table.tags));
  }
  output.SetChildCardinality(count);
}

std::unique_ptr<duckdb::FunctionData> EsAliasesBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  names = {"index", "alias", "is_write_index", "filter"};
  return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                  duckdb::LogicalType::BOOLEAN, duckdb::LogicalType::VARCHAR};
  return BindIndices(input);
}

void EsAliasesExecute(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsAliasesState>();
  if (!std::exchange(state.loaded, true)) {
    const auto& data = input.bind_data->Cast<EsIndicesBindData>();
    duckdb::CatalogEntryRetriever retriever{context, state.role};
    const auto indices =
      ResolveEsIndices(retriever, data.expression, data.options);
    const EsNames names{retriever};
    std::optional<EsAliasFilter> filter;
    if (data.aliases) {
      filter.emplace(*data.aliases);
    }
    for (const auto& resolved : indices) {
      const auto& index = resolved.table.name.GetIdentifierName();
      bool any = false;
      for (const auto& [alias, members] : names.aliases) {
        for (const auto& member : members) {
          if (NamedAlias::IsMember(member) &&
              member.table == resolved.table.name &&
              (!filter || filter->Matches(alias))) {
            state.rows.emplace_back(index, alias, member.is_write_index,
                                    member.filter);
            any = true;
          }
        }
      }
      if (!any && !filter) {
        state.rows.emplace_back(index);
      }
    }
  }
  const auto count =
    std::min<size_t>(state.rows.size() - state.offset, STANDARD_VECTOR_SIZE);
  auto* writes = duckdb::FlatVector::GetDataMutable<bool>(output.data[2]);
  for (size_t row = 0; row < count; ++row, ++state.offset) {
    const auto& [index, alias, is_write_index, filter] =
      state.rows[state.offset];
    SetString(output.data[0], row, index);
    if (alias) {
      SetString(output.data[1], row, *alias);
    } else {
      duckdb::FlatVector::ValidityMutable(output.data[1]).SetInvalid(row);
    }
    if (is_write_index) {
      writes[row] = *is_write_index;
    } else {
      duckdb::FlatVector::ValidityMutable(output.data[2]).SetInvalid(row);
    }
    SetText(output.data[3], row, filter);
  }
  output.SetChildCardinality(count);
}

struct EsUpdateAliasesState final : duckdb::GlobalTableFunctionState {
  duckdb::RoleAccess role;
  std::vector<EsAliasAction> actions;
  size_t offset = 0;
  bool done = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsUpdateAliasesState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

std::unique_ptr<duckdb::FunctionData> EsUpdateAliasesBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindIndices(input);
  if (input.binder) {
    input.binder->GetStatementProperties().RegisterDBModify(
      EsCatalog(context), context,
      duckdb::DatabaseModificationType::CREATE_CATALOG_ENTRY |
        duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY |
        duckdb::DatabaseModificationType::ALTER_TABLE);
  }
  names = {"action", "indices", "aliases", "found"};
  return_types = {duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR,
                  duckdb::LogicalType::VARCHAR, duckdb::LogicalType::BOOLEAN};
  return data;
}

std::string JsonNames(std::span<const std::string> names) {
  utils::JsonBuilder sb;
  sb.StartArray();
  for (const auto& name : names) {
    if (&name != &names.front()) {
      sb.Comma();
    }
    sb.AppendQuoted(name);
  }
  sb.EndArray();
  return std::string{sb.View()};
}

void EsUpdateAliasesExecute(duckdb::ClientContext& context,
                            duckdb::TableFunctionInput& input,
                            duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsUpdateAliasesState>();
  if (!std::exchange(state.done, true)) {
    state.actions =
      ReadActions(input.bind_data->Cast<EsIndicesBindData>().expression);
    if (state.actions.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("No action specified"));
    }
    ApplyEsAliasActions(context, state.role, state.actions);
  }
  const auto count =
    std::min<size_t>(state.actions.size() - state.offset, STANDARD_VECTOR_SIZE);
  auto* found = duckdb::FlatVector::GetDataMutable<bool>(output.data[3]);
  for (size_t row = 0; row < count; ++row, ++state.offset) {
    const auto& action = state.actions[state.offset];
    SetString(output.data[0], row, irs::SnakeCaseName(action.type));
    SetString(output.data[1], row, JsonNames(action.indices));
    SetString(output.data[2], row, JsonNames(action.aliases));
    found[row] = action.found;
  }
  output.SetChildCardinality(count);
}

}  // namespace

void ThrowNoSuchIndex(std::string_view index) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                  ERR_MSG("no such index [", index, "]"));
}

void ThrowMatchesAlias(std::string_view name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("The provided expression [", name,
            "] matches an alias, specify the corresponding concrete indices "
            "instead."));
}

std::optional<catalog::EsAliasMembers> FindEsAlias(
  duckdb::CatalogEntryRetriever& retriever, std::string_view name) {
  const auto entry = FindEsRelation(retriever, name);
  if (!entry) {
    return std::nullopt;
  }
  auto members = catalog::ReadEsAlias(*entry);
  if (members) {
    std::erase_if(*members, [](const catalog::EsAliasMember& member) {
      return !NamedAlias::IsMember(member);
    });
  }
  return members;
}

EsIndicesOptions EsIndicesOptions::Read(
  std::span<const duckdb::Value> arguments) {
  if (arguments.empty()) {
    return {};
  }
  return {.ignore_unavailable = duckdb::BooleanValue::Get(arguments[0]),
          .allow_no_indices = duckdb::BooleanValue::Get(arguments[1]),
          .expand_wildcards = duckdb::BooleanValue::Get(arguments[2])};
}

std::vector<EsIndex> ResolveEsIndices(duckdb::CatalogEntryRetriever& retriever,
                                      std::string_view expression,
                                      const EsIndicesOptions& options) {
  if (!expression.empty()) {
    if (auto table =
          FindEsTable(duckdb::AclMode::NoRights, retriever, expression)) {
      return {{*table, {}}};
    }
  }
  std::vector<std::string_view> parts = absl::StrSplit(expression, ',');
  while (!parts.empty() && parts.back().empty()) {
    parts.pop_back();
  }
  const bool all = parts.empty() || expression == kAll;
  if (all) {
    parts.assign(1, "*");
  }

  std::optional<EsNames> names;
  const auto matching = [&](std::string_view pattern) {
    if (!names) {
      names.emplace(retriever);
    }
    auto tables = names->Matching(pattern);
    std::erase_if(tables, [&](const duckdb::TableCatalogEntry& table) {
      return !duckdb::Check<duckdb::AclMode::Select>(
        retriever.GetContext(), retriever.LookupRole(), table);
    });
    return tables;
  };

  std::map<std::string, duckdb::CatalogEntry*> named;
  for (const auto part : parts) {
    auto name = part;
    const bool exclude = absl::ConsumePrefix(&name, "-");
    if (name.empty()) {
      ThrowInvalidIndexName("", exclude ? "exclusion cannot be empty"
                                        : "expression cannot be empty");
    }
    if (name.front() == '_') {
      ThrowInvalidIndexName(name, "must not start with '_'.");
    }
    if (IsPattern(name) && options.expand_wildcards) {
      const auto tables = matching(name);
      if (tables.empty() && !exclude && !options.allow_no_indices) {
        ThrowNoSuchIndex(all ? kAll : name);
      }
      for (const auto table : tables) {
        const auto& index = table.get().name.GetIdentifierName();
        if (exclude) {
          named.erase(index);
        } else {
          named.insert_or_assign(index, &table.get());
        }
      }
      continue;
    }
    if (exclude) {
      named.erase(std::string{name});
      continue;
    }
    if (all) {
      continue;
    }
    auto entry = FindEsRelation(retriever, name);
    if (entry && entry->type != duckdb::CatalogType::TABLE_ENTRY &&
        !catalog::ReadEsAlias(*entry)) {
      entry = nullptr;
    }
    if (entry) {
      named.insert_or_assign(std::string{name}, entry.get());
    } else if (!options.ignore_unavailable) {
      ThrowNoSuchIndex(name);
    }
  }

  const auto is_filtered = [](const catalog::EsAliasMember& member) {
    return !member.filter.empty();
  };
  bool filtered = !all && names &&
                  absl::c_any_of(names->aliases, [&](const NamedAlias& alias) {
                    return absl::c_any_of(alias.members, is_filtered);
                  });
  std::map<std::string, duckdb::TableCatalogEntry*> tables;
  for (const auto& [name, entry] : named) {
    if (entry->type == duckdb::CatalogType::TABLE_ENTRY) {
      tables.emplace(name, &entry->Cast<duckdb::TableCatalogEntry>());
      continue;
    }
    const auto members = catalog::ReadEsAlias(*entry);
    filtered |= absl::c_any_of(*members, is_filtered);
    for (const auto& member : *members) {
      const auto& index = member.table.GetIdentifierName();
      if (!NamedAlias::IsMember(member) || tables.contains(index)) {
        continue;
      }
      tables.emplace(index, &AliasedTable(retriever, name, member));
    }
  }
  if (tables.empty() && !options.allow_no_indices) {
    ThrowNoSuchIndex(all ? kAll : expression);
  }
  std::vector<EsIndex> resolved;
  resolved.reserve(tables.size());
  for (const auto& [name, table] : tables) {
    resolved.emplace_back(*table);
  }
  if (filtered) {
    if (!names) {
      names.emplace(retriever);
    }
    ReadFilters(*names, parts, options, resolved);
  }
  return resolved;
}

EsReadIndex ResolveEsReadIndex(duckdb::CatalogEntryRetriever& retriever,
                               std::string_view name) {
  const auto members = FindEsAlias(retriever, name);
  if (!members || members->empty()) {
    ThrowNoSuchIndex(name);
  }
  if (members->size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("alias [", name, "] has more than one index associated with it [",
              absl::StrJoin(*members, ", ",
                            [](std::string* out, const auto& member) {
                              absl::StrAppend(out,
                                              member.table.GetIdentifierName());
                            }),
              "], can't execute a single index op"));
  }
  const auto& member = members->front();
  const auto& table = AliasedTable(retriever, name, member);
  return {
    .index = table.name.GetIdentifierName(),
    .filters = member.filter.empty() ? std::string{}
                                     : absl::StrCat("[", member.filter, "]"),
    .oid = table.oid,
  };
}

std::string ResolveEsWriteIndex(duckdb::CatalogEntryRetriever& retriever,
                                std::string_view name, bool require_alias) {
  const auto members = FindEsAlias(retriever, name);
  if (!members || members->empty()) {
    if (require_alias) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_TABLE),
        ERR_MSG("no such index [", name, "] and [require_alias] request flag ",
                "is [true] and [", name, "] is not an alias"));
    }
    if (FindEsTable(duckdb::AclMode::NoRights, retriever, name)) {
      return std::string{name};
    }
    ThrowNoSuchIndex(name);
  }
  const bool only = members->size() == 1;
  const auto writer =
    absl::c_find_if(*members, [&](const catalog::EsAliasMember& member) {
      return member.is_write_index.value_or(only);
    });
  if (writer == members->end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("no write index is defined for alias [", name,
              "]. The write index may be explicitly disabled using "
              "is_write_index=false or the alias points to multiple indices "
              "without one being designated as a write index"));
  }
  return AliasedTable(retriever, name, *writer).name.GetIdentifierName();
}

EsAliasFilter::EsAliasFilter(std::string_view expression) {
  bool patterns = false;
  for (std::string_view text : absl::StrSplit(expression, ',')) {
    const bool exclude = patterns && absl::ConsumePrefix(&text, "-");
    const bool pattern = IsPattern(text) || text == kAll;
    patterns |= pattern;
    _parts.emplace_back(std::string{text}, exclude, pattern);
  }
}

bool EsAliasFilter::Matches(std::string_view alias) const {
  bool matches = false;
  for (const auto& part : _parts) {
    if (part.pattern ? MatchesPattern(alias, part.text) : alias == part.text) {
      matches = !part.exclude;
    }
  }
  return matches;
}

std::vector<std::string> EsAliasFilter::Missing(
  std::span<const std::string> found) const {
  std::vector<std::string> missing;
  for (const auto& part : _parts) {
    if (!part.pattern && !part.exclude &&
        !absl::c_linear_search(found, part.text)) {
      missing.push_back(part.text);
    }
  }
  return missing;
}

void ApplyEsAliasActions(duckdb::ClientContext& context,
                         const duckdb::RoleAccess& role,
                         std::span<EsAliasAction> actions) {
  AliasChanges changes{context, role};
  for (auto& action : actions) {
    changes.Resolve(action);
  }
  for (const auto& action : actions) {
    if (action.type == EsAliasAction::Type::RemoveIndex) {
      changes.DropIndices(action);
    }
  }
  changes.Load();
  const EsAliasAction* missing = nullptr;
  bool found = false;
  for (auto& action : actions) {
    if (action.type == EsAliasAction::Type::Add) {
      changes.Add(action);
    } else if (action.type == EsAliasAction::Type::Remove) {
      changes.Remove(action);
    }
    if (action.found) {
      found = true;
    } else if (!missing || action.must_exist) {
      missing = &action;
    }
  }
  if (missing && (!found || missing->must_exist)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("aliases [", absl::StrJoin(missing->aliases, ","), "] missing"));
  }
  changes.Install();
}

std::vector<EsAliasAction> ReadEsIndexAliases(std::string_view index,
                                              std::string_view body) {
  std::vector<EsAliasAction> actions;
  if (body.empty()) {
    return actions;
  }
  utils::JsonParser json;
  try {
    if (json.Parse(body) != simdjson::SUCCESS) {
      return actions;
    }
    for (auto field : json.Document().get_object()) {
      if (std::string_view{field.unescaped_key()} != "aliases") {
        continue;
      }
      simdjson::ondemand::object aliases;
      if (field.value().get_object().get(aliases) != simdjson::SUCCESS) {
        ThrowMalformed("key [aliases] must be an object");
      }
      for (auto alias : aliases) {
        EsAliasAction action{
          .indices = {std::string{index}},
          .aliases = {std::string{std::string_view{alias.unescaped_key()}}},
        };
        const auto& name = action.aliases.front();
        if (name == index) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("alias name [", name, "] self-conflicts with index name"));
        }
        for (auto option : alias.value().get_object()) {
          const std::string_view key = option.unescaped_key();
          if (!ReadAliasOption(key, option.value(), action)) {
            ThrowMalformed(
              absl::StrCat("Unknown field [", key, "] in alias [", name, "]"));
          }
        }
        actions.push_back(std::move(action));
      }
    }
  } catch (const simdjson::simdjson_error& e) {
    ThrowMalformed(absl::StrCat("malformed [aliases]: ", e.what()));
  }
  return actions;
}

void RegisterEsAliases(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;
  const auto kBoolean = duckdb::LogicalType::BOOLEAN;
  for (auto arguments : {std::vector<duckdb::LogicalType>{kVarchar},
                         std::vector<duckdb::LogicalType>{
                           kVarchar, kBoolean, kBoolean, kBoolean}}) {
    loader.AddFunction(duckdb::TableFunction{"sdb_es_indices", arguments,
                                             EsIndicesExecute, EsIndicesBind,
                                             EsIndicesState::Init});
    // With sdb_es_field_types() as the mappings.
    loader.AddFunction(duckdb::TableFunction{
      "sdb_es_searched_indices", arguments, EsIndicesExecute, EsSearchedBind,
      EsIndicesState::Init});
    arguments.insert(arguments.begin() + 1, kVarchar);
    loader.AddFunction(duckdb::TableFunction{
      "sdb_es_aliases", std::move(arguments), EsAliasesExecute, EsAliasesBind,
      EsAliasesState::Init});
  }
  loader.AddFunction(duckdb::TableFunction{"sdb_es_update_aliases",
                                           {kVarchar},
                                           EsUpdateAliasesExecute,
                                           EsUpdateAliasesBind,
                                           EsUpdateAliasesState::Init});
}

}  // namespace sdb::connector
