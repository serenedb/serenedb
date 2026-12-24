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

#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/es_alias.h"

namespace sdb::connector {

struct EsIndicesOptions {
  bool ignore_unavailable = false;
  bool allow_no_indices = true;
  bool expand_wildcards = true;

  // From the arguments that follow the index expression in SQL.
  static EsIndicesOptions Read(std::span<const duckdb::Value> arguments);
};

using EsTables = std::vector<std::reference_wrapper<duckdb::TableCatalogEntry>>;

struct EsIndex {
  duckdb::TableCatalogEntry& table;
  // A JSON array of the filters of the aliases that name the index: a document
  // has to match one of them. Empty = every document counts.
  std::string filters;
};

// The indices an expression names (an index, an alias, a pattern, `_all`, or
// a list of them with exclusions), ordered by name. Patterns skip the indices
// the role can't read.
std::vector<EsIndex> ResolveEsIndices(duckdb::CatalogEntryRetriever& retriever,
                                      std::string_view expression,
                                      const EsIndicesOptions& options);

std::optional<catalog::EsAliasMembers> FindEsAlias(
  duckdb::CatalogEntryRetriever& retriever, std::string_view name);

struct EsReadIndex {
  std::string index;
  std::string filters;  // as in EsIndex
  duckdb::idx_t oid = 0;
};

// The index behind a name that a single document is read from or written to.
EsReadIndex ResolveEsReadIndex(duckdb::CatalogEntryRetriever& retriever,
                               std::string_view name);
std::string ResolveEsWriteIndex(duckdb::CatalogEntryRetriever& retriever,
                                std::string_view name, bool require_alias);

[[noreturn]] void ThrowNoSuchIndex(std::string_view index);
[[noreturn]] void ThrowMatchesAlias(std::string_view name);

class EsAliasFilter {
 public:
  explicit EsAliasFilter(std::string_view expression);

  bool Matches(std::string_view alias) const;
  std::vector<std::string> Missing(std::span<const std::string> found) const;

 private:
  struct Part {
    std::string text;
    bool exclude;
    bool pattern;
  };
  std::vector<Part> _parts;
};

struct EsAliasAction {
  enum class Type : uint8_t {
    Add,
    Remove,
    RemoveIndex,
  };

  std::vector<std::string> indices;
  std::vector<std::string> aliases;
  std::optional<bool> is_write_index;
  std::string filter;
  Type type = Type::Add;
  bool must_exist = false;
  bool found = true;
};

void ApplyEsAliasActions(duckdb::ClientContext& context,
                         const duckdb::RoleAccess& role,
                         std::span<EsAliasAction> actions);

// The `aliases` of a request that creates an index.
std::vector<EsAliasAction> ReadEsIndexAliases(std::string_view index,
                                              std::string_view body);

}  // namespace sdb::connector
