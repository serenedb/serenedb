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

#include "connector/functions/es_alias.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <simdjson.h>

#include <algorithm>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar/string_common.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <map>
#include <memory>
#include <utility>

#include "catalog/definition.hpp"
#include "catalog/view.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_settings.hpp"
#include "network/http/es/dsl.hpp"
#include "pg/catalog/utils/lookup.hpp"
#include "server/utils/simdjson_sink.hpp"
#include "utils/json_builder.hpp"

namespace sdb::connector {
namespace {

using duckdb::Col;

constexpr std::string_view kAll = "_all";

bool IsPattern(std::string_view name) { return absl::StrContains(name, '*'); }

bool MatchesPattern(std::string_view name, std::string_view pattern) {
  return pattern == kAll || duckdb::Glob(name.data(), name.size(),
                                         pattern.data(), pattern.size(), false);
}

bool IsTable(const catalog::LocalRelation& relation) {
  return relation.object->header.kind == catalog::Kind::Table;
}

const std::string& NameOf(const catalog::LocalRelation& relation) {
  return relation.object->header.name;
}

std::optional<catalog::LocalRelation> FindLocal(const catalog::Lookup& lookup,
                                                std::string_view name) {
  const auto qualified = InEsSchema(name);
  auto found = lookup.FindRelation({.name = qualified});
  auto* local = found ? std::get_if<catalog::LocalRelation>(&*found) : nullptr;
  return local ? std::optional{std::move(*local)} : std::nullopt;
}

// An index or an alias. Privileges on an alias are the ones on its indices, so
// its view is found without any on the view itself.
std::optional<catalog::LocalRelation> FindEsRelation(
  const catalog::Lookup& lookup, std::string_view name) {
  if (auto relation = FindLocal(lookup, name)) {
    return relation;
  }
  auto relation = FindLocal(WithoutRights(lookup), name);
  if (!relation || !catalog::ReadEsAlias(*relation->object)) {
    return std::nullopt;
  }
  const auto& view = lookup.View();
  const auto* schema =
    relation->version->Find(relation->object->header.parent).get();
  return schema && catalog::Check(view, *lookup.ActsAs().lookups, *schema,
                                  catalog::AclMode::Usage)
           ? relation
           : std::nullopt;
}

catalog::LocalRelation AliasedTable(const catalog::Lookup& lookup,
                                    std::string_view name,
                                    const catalog::LocalRelation& alias,
                                    const catalog::EsAliasMember& member) {
  const auto& object = alias.version->Find(member.table);
  SDB_ASSERT(object);
  auto table =
    FindEsTable(lookup, object->header.name, catalog::AclMode::NoRights);
  if (!table || table->object->header.oid != member.table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied for an index of alias ", name));
  }
  return *std::move(table);
}

struct NamedAlias {
  std::string name;
  catalog::EsAliasMembers members;

  bool Has(const catalog::LocalRelation& table) const {
    return absl::c_any_of(members, [&](const catalog::EsAliasMember& member) {
      return member.table == table.object->header.oid;
    });
  }
};

struct EsNames {
  std::optional<catalog::CatalogView> directory;
  EsTables tables;
  std::vector<NamedAlias> aliases;

  explicit EsNames(const catalog::Lookup& lookup)
    : directory{pg::DirectoryView(lookup.Context(), lookup.Scope().place)} {
    const auto place = lookup.Scope().place;
    const auto& view = directory ? *directory : lookup.View();
    const auto& version = view.VersionOf(place);
    catalog::Observer observer{view, *lookup.ActsAs().lookups};
    view.ForEachIn(
      version.Find({place, catalog::NameSet::Schemas, kEsSchema}),
      catalog::NameSet::Relations,
      [&](std::string_view name, const catalog::ObjectPtr& object) {
        if (object->header.kind == catalog::Kind::Table) {
          if (observer.Sees(*object)) {
            tables.push_back({.version = &version, .object = object.get()});
          }
        } else if (auto members = catalog::ReadEsAlias(*object)) {
          aliases.emplace_back(std::string{name}, *std::move(members));
        }
      });
    absl::c_sort(tables, [](const auto& lhs, const auto& rhs) {
      return NameOf(lhs) < NameOf(rhs);
    });
    absl::c_sort(aliases, [](const NamedAlias& lhs, const NamedAlias& rhs) {
      return lhs.name < rhs.name;
    });
  }
  EsNames(EsNames&&) = delete;

  EsTables Matching(std::string_view pattern) const {
    EsTables matching;
    for (const auto& table : tables) {
      if (MatchesPattern(NameOf(table), pattern) ||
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

catalog::LocalRelation RequireEsTable(const catalog::Lookup& lookup,
                                      std::string_view name) {
  auto relation = FindEsRelation(lookup, name);
  if (relation && catalog::ReadEsAlias(*relation->object)) {
    ThrowMatchesAlias(name);
  }
  if (!relation || !IsTable(*relation)) {
    ThrowNoSuchIndex(name);
  }
  return *std::move(relation);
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
    for (const auto& table : names.tables) {
      if (MatchesPattern(NameOf(table), part)) {
        name(NameOf(table));
      }
    }
    for (const auto& alias : names.aliases) {
      if (MatchesPattern(alias.name, part)) {
        name(alias.name);
      }
    }
  }
  for (auto& [table, filters] : indices) {
    if (named.contains(NameOf(table))) {
      continue;
    }
    std::vector<std::string_view> each;
    const bool whole =
      absl::c_any_of(names.aliases, [&](const NamedAlias& alias) {
        const auto member =
          named.contains(alias.name)
            ? absl::c_find_if(alias.members,
                              [&](const catalog::EsAliasMember& member) {
                                return member.table == table.object->header.oid;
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
  AliasChanges(duckdb::ClientContext& context, const catalog::RunScope* scope)
    : _context{context}, _scope{scope} {}

  void Resolve(EsAliasAction& action) {
    std::vector<std::string> indices;
    for (const auto& index : action.indices) {
      if (IsPattern(index) || index == kAll) {
        const EsNames names{Lookup()};
        const auto matching = names.Matching(index);
        if (matching.empty()) {
          ThrowNoSuchIndex(index);
        }
        for (const auto& table : matching) {
          indices.push_back(NameOf(table));
        }
      } else {
        RequireEsTable(Lookup(), index);
        indices.push_back(index);
      }
    }
    absl::c_sort(indices);
    indices.erase(std::ranges::unique(indices).begin(), indices.end());
    action.indices = std::move(indices);
  }

  void DropIndices(const EsAliasAction& action) {
    for (const auto& index : action.indices) {
      RequireEsTable(Lookup(), index);
      Drop(duckdb::ObjectType::Table, index);
    }
  }

  void Load() {
    EsNames names{Lookup()};
    for (auto& [name, members] : names.aliases) {
      _before.emplace(name, members);
      _after.emplace(name, std::move(members));
    }
  }

  void Add(const EsAliasAction& action) {
    const auto lookup = Lookup();
    for (const auto& index : action.indices) {
      const auto table = RequireEsTable(lookup, index);
      RequireOwned(table);
      const auto wrong = action.filter.empty()
                           ? std::string{}
                           : network::http::es::QueryError(
                               action.filter, EsMappings(table, true));
      for (const auto& name : action.aliases) {
        ValidateAliasName(name);
        if (!wrong.empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("failed to parse filter for alias [", name, "]: ", wrong));
        }
        if (!_before.contains(name) && FindEsRelation(lookup, name)) {
          ThrowInvalidAliasName(
            name,
            "an index, data stream, ESQL view, or ESQL dataset exists with the "
            "same name as the alias");
        }
        auto& members = _after[name];
        auto member = Find(members, table);
        if (member == members.end()) {
          member = members.insert(member, {.table = table.object->header.oid});
        }
        member->is_write_index = action.is_write_index;
        member->filter = action.filter;
      }
    }
  }

  void Remove(EsAliasAction& action) {
    action.found = false;
    const auto lookup = Lookup();
    for (const auto& index : action.indices) {
      const auto table = RequireEsTable(lookup, index);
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
      absl::c_sort(members, [&](const auto& lhs, const auto& rhs) {
        return IndexName(lhs) < IndexName(rhs);
      });
      const auto before = _before.find(name);
      if (before != _before.end() && before->second == members) {
        continue;
      }
      if (members.empty()) {
        if (before != _before.end()) {
          Drop(duckdb::ObjectType::View, name);
        }
        continue;
      }
      CheckWriteIndex(name, members);
      Create(name, members);
    }
  }

 private:
  using Aliases = std::map<std::string, catalog::EsAliasMembers>;

  static catalog::EsAliasMembers::iterator Find(
    catalog::EsAliasMembers& members, const catalog::LocalRelation& table) {
    return absl::c_find_if(members, [&](const auto& member) {
      return member.table == table.object->header.oid;
    });
  }

  catalog::Lookup Lookup() const {
    return catalog::RunLookup(_context, _scope);
  }

  const std::string& IndexName(const catalog::EsAliasMember& member) const {
    return _context.View().Get(member.table).header.name;
  }

  void CheckWriteIndex(std::string_view name,
                       const catalog::EsAliasMembers& members) const {
    std::vector<std::string_view> writers;
    for (const auto& member : members) {
      if (member.is_write_index.value_or(false)) {
        writers.push_back(IndexName(member));
      }
    }
    if (writers.size() > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("alias [", name, "] has more than one write ",
                              "index [", absl::StrJoin(writers, ","), "]"));
    }
  }

  void RequireOwned(const catalog::LocalRelation& table) const {
    catalog::Check(_context.View(), catalog::RunRole(_context, _scope),
                   *table.object, catalog::AclMode::Own)
      .Require();
  }

  void Drop(duckdb::ObjectType type, std::string_view name) {
    RunEsStatement(_context, _scope,
                   duckdb::DropStatement{{
                     .type = type,
                     .objects = {duckdb::ObjectName{InEsSchema(name)}},
                     .cascade = type == duckdb::ObjectType::Table,
                   }});
  }

  void Create(const std::string& name, const catalog::EsAliasMembers& members) {
    auto info = std::make_unique<duckdb::CreateViewInfo>();
    info->name = InEsSchema(name);
    info->on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    info->security_invoker = true;
    info->query = catalog::EsAliasQuery(_context.View(), members);
    RunEsStatement(_context, _scope, duckdb::CreateStatement{std::move(info)});
  }

  duckdb::ClientContext& _context;
  const catalog::RunScope* _scope;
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

struct EsIndicesBindData final : duckdb::TableFunctionData {
  std::string expression;
  std::optional<std::string> aliases;
  EsIndicesOptions options;
  std::shared_ptr<const catalog::RunScope> scope;
};

std::unique_ptr<duckdb::FunctionData> BindIndices(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input) {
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
  if (input.binder) {
    data->scope = input.binder->GetRunScope();
  }
  return data;
}

std::unique_ptr<duckdb::FunctionData> BindUpdateAliases(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input) {
  if (input.binder) {
    input.binder->GetStatementProperties().Writes(0);
  }
  return BindIndices(context, input);
}

struct EsIndexRow {
  std::string index;
  std::string mappings;
  std::string filters;
  std::string settings;
};

template<bool Internal>
duckdb::ListedRows<EsIndexRow> ListIndices(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& data = irs::utils::downCast<EsIndicesBindData>(*input.bind_data);
  std::vector<EsIndexRow> rows;
  for (auto& [table, filters] :
       ResolveEsIndices(catalog::RunLookup(context, data.scope.get()),
                        data.expression, data.options)) {
    const auto& index = NameOf(table);
    rows.push_back({
      .index = index,
      .mappings = EsMappings(table, Internal),
      .filters = std::move(filters),
      .settings =
        Internal ? std::string{}
                 : EsSettingsJson(
                     index, table.object->As<catalog::TableDefinition>().tags),
    });
  }
  return rows;
}

const std::string* FiltersOf(const EsIndexRow& row) {
  return duckdb::NonEmptyText(row.filters);
}

const std::string* SettingsOf(const EsIndexRow& row) {
  return duckdb::NonEmptyText(row.settings);
}

constexpr std::tuple kIndicesColumns{
  Col{"index", &EsIndexRow::index},
  Col{"mappings", &EsIndexRow::mappings},
  Col{"filters", FiltersOf},
  Col{"settings", SettingsOf},
};

struct EsAliasRow {
  std::string index;
  std::optional<std::string> alias;
  std::optional<bool> is_write_index;
  std::string filter;
};

const std::string* FilterOf(const EsAliasRow& row) {
  return duckdb::NonEmptyText(row.filter);
}

constexpr std::tuple kAliasColumns{
  Col{"index", &EsAliasRow::index},
  Col{"alias", &EsAliasRow::alias},
  Col{"is_write_index", &EsAliasRow::is_write_index},
  Col{"filter", FilterOf},
};

duckdb::ListedRows<EsAliasRow> ListAliases(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& data = irs::utils::downCast<EsIndicesBindData>(*input.bind_data);
  const auto lookup = catalog::RunLookup(context, data.scope.get());
  const auto indices = ResolveEsIndices(lookup, data.expression, data.options);
  const EsNames names{lookup};
  std::optional<EsAliasFilter> filter;
  if (data.aliases) {
    filter.emplace(*data.aliases);
  }
  std::vector<EsAliasRow> rows;
  for (const auto& resolved : indices) {
    const auto& index = NameOf(resolved.table);
    bool any = false;
    for (const auto& [alias, members] : names.aliases) {
      for (const auto& member : members) {
        if (member.table == resolved.table.object->header.oid &&
            (!filter || filter->Matches(alias))) {
          rows.emplace_back(index, alias, member.is_write_index, member.filter);
          any = true;
        }
      }
    }
    if (!any && !filter) {
      rows.push_back({.index = index});
    }
  }
  return rows;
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

std::string_view ActionOf(const EsAliasAction& action) {
  return irs::SnakeCaseName(action.type);
}

std::string IndicesOf(const EsAliasAction& action) {
  return JsonNames(action.indices);
}

std::string AliasesOf(const EsAliasAction& action) {
  return JsonNames(action.aliases);
}

constexpr std::tuple kActionColumns{
  Col{"action", ActionOf},
  Col{"indices", IndicesOf},
  Col{"aliases", AliasesOf},
  Col{"found", &EsAliasAction::found},
};

class UpdatedAliases {
 public:
  explicit UpdatedAliases(const EsIndicesBindData& data) : _data{data} {}

  const EsAliasAction* Next(duckdb::ClientContext& context) {
    if (!_done) {
      _actions = ReadActions(_data.expression);
      if (_actions.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("No action specified"));
      }
      ApplyEsAliasActions(context, _data.scope.get(), _actions);
      _done = true;
    }
    return _next < _actions.size() ? &_actions[_next++] : nullptr;
  }
  double Progress() const noexcept { return _done ? 100.0 : 0.0; }

 private:
  const EsIndicesBindData& _data;
  std::vector<EsAliasAction> _actions;
  size_t _next = 0;
  bool _done = false;
};

UpdatedAliases UpdateAliases(duckdb::ClientContext&,
                             duckdb::TableFunctionInitInput& input) {
  return UpdatedAliases{
    irs::utils::downCast<EsIndicesBindData>(*input.bind_data)};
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
  const catalog::Lookup& lookup, std::string_view name) {
  const auto relation = FindEsRelation(lookup, name);
  return relation ? catalog::ReadEsAlias(*relation->object) : std::nullopt;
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

std::vector<EsIndex> ResolveEsIndices(const catalog::Lookup& lookup,
                                      std::string_view expression,
                                      const EsIndicesOptions& options) {
  if (!expression.empty()) {
    if (auto table =
          FindEsTable(lookup, expression, catalog::AclMode::NoRights)) {
      std::vector<EsIndex> resolved;
      resolved.push_back({.table = *std::move(table)});
      return resolved;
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
      names.emplace(lookup);
    }
    auto tables = names->Matching(pattern);
    const auto& view = names->directory ? *names->directory : lookup.View();
    std::erase_if(tables, [&](const catalog::LocalRelation& table) {
      return !catalog::Check(view, *lookup.ActsAs().lookups, *table.object,
                             catalog::AclMode::Select);
    });
    return tables;
  };

  std::map<std::string, catalog::LocalRelation> named;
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
      for (const auto& table : tables) {
        if (exclude) {
          named.erase(NameOf(table));
        } else {
          named.insert_or_assign(NameOf(table), table);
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
    auto relation = FindEsRelation(lookup, name);
    if (relation &&
        (IsTable(*relation) || catalog::ReadEsAlias(*relation->object))) {
      named.insert_or_assign(std::string{name}, *std::move(relation));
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
  std::map<std::string, catalog::LocalRelation> tables;
  for (const auto& [name, relation] : named) {
    if (IsTable(relation)) {
      tables.emplace(name, relation);
      continue;
    }
    const auto members = catalog::ReadEsAlias(*relation.object);
    filtered |= absl::c_any_of(*members, is_filtered);
    for (const auto& member : *members) {
      auto table = AliasedTable(lookup, name, relation, member);
      auto index = NameOf(table);
      tables.emplace(std::move(index), std::move(table));
    }
  }
  if (tables.empty() && !options.allow_no_indices) {
    ThrowNoSuchIndex(all ? kAll : expression);
  }
  std::vector<EsIndex> resolved;
  resolved.reserve(tables.size());
  for (auto& [name, table] : tables) {
    resolved.push_back({.table = std::move(table)});
  }
  if (filtered) {
    if (!names) {
      names.emplace(lookup);
    }
    ReadFilters(*names, parts, options, resolved);
  }
  return resolved;
}

EsReadIndex ResolveEsReadIndex(const catalog::Lookup& lookup,
                               std::string_view name) {
  const auto alias = FindEsRelation(lookup, name);
  const auto members =
    alias ? catalog::ReadEsAlias(*alias->object) : std::nullopt;
  if (!members) {
    ThrowNoSuchIndex(name);
  }
  if (members->size() > 1) {
    std::vector<std::string_view> indices;
    indices.reserve(members->size());
    for (const auto& member : *members) {
      indices.push_back(alias->version->Find(member.table)->header.name);
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("alias [", name, "] has more than one index associated with it [",
              absl::StrJoin(indices, ", "),
              "], can't execute a single index op"));
  }
  const auto& member = members->front();
  const auto table = AliasedTable(lookup, name, *alias, member);
  return {
    .index = NameOf(table),
    .filters = member.filter.empty() ? std::string{}
                                     : absl::StrCat("[", member.filter, "]"),
    .oid = table.object->header.oid,
  };
}

std::string ResolveEsWriteIndex(const catalog::Lookup& lookup,
                                std::string_view name, bool require_alias) {
  const auto alias = FindEsRelation(lookup, name);
  const auto members =
    alias ? catalog::ReadEsAlias(*alias->object) : std::nullopt;
  if (!members) {
    if (require_alias) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_TABLE),
        ERR_MSG("no such index [", name, "] and [require_alias] request flag ",
                "is [true] and [", name, "] is not an alias"));
    }
    if (alias && IsTable(*alias)) {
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
  return NameOf(AliasedTable(lookup, name, *alias, *writer));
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
                         const catalog::RunScope* scope,
                         std::span<EsAliasAction> actions) {
  AliasChanges changes{context, scope};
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
    loader.AddFunction(
      duckdb::ListingFunction<kIndicesColumns, ListIndices<false>, BindIndices>(
        "sdb_es_indices", EsArguments(arguments)));
    // With sdb_es_field_types() as the mappings.
    loader.AddFunction(
      duckdb::ListingFunction<kIndicesColumns, ListIndices<true>, BindIndices>(
        "sdb_es_searched_indices", EsArguments(arguments)));
    arguments.insert(arguments.begin() + 1, kVarchar);
    loader.AddFunction(
      duckdb::ListingFunction<kAliasColumns, ListAliases, BindIndices>(
        "sdb_es_aliases", EsArguments(arguments)));
  }
  loader.AddFunction(
    duckdb::ListingFunction<kActionColumns, UpdateAliases, BindUpdateAliases>(
      "sdb_es_update_aliases", EsArguments({{kVarchar}})));
}

}  // namespace sdb::connector
