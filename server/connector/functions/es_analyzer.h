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
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/client_context.hpp>
#include <map>
#include <string>
#include <string_view>

#include "connector/functions/es_mapping.h"

namespace sdb::connector {

// The analyzer of text fields: in new indices, and in old ones, where it also
// folds accents.
inline constexpr std::string_view kEsStandardDictionary = "words_lowercase";
inline constexpr std::string_view kEsFoldingDictionary = "standard";

using EsTags = decltype(duckdb::CreateInfo::tags);

// The settings of an index, by name and without "index.".
using EsSettings = std::map<std::string, std::string, std::less<>>;

// The analyzers a `text` field of an index can name. Each is a text search
// dictionary of the es schema; an empty one isn't supported.
class EsAnalyzers {
 public:
  // Of a new index.
  explicit EsAnalyzers(const std::map<std::string, std::string>& configured);
  explicit EsAnalyzers(const duckdb::TableCatalogEntry& table);

  // Throws if the index doesn't have the analyzers of the field.
  std::string DictionaryOf(std::string_view name,
                           const EsFieldMapping& field) const;
  // The analyzer as a mapping shows it, empty for the default one.
  std::string NameOf(const EsFieldMapping& field) const;

  void Store(EsTags& tags) const;

 private:
  std::string Find(std::string_view field, std::string_view parameter,
                   std::string_view analyzer) const;

  bool _folds_accents = false;
  std::string _default;
  std::map<std::string, std::string, std::less<>> _configured;
};

// The analyzers that `settings` define, with their dictionaries.
std::map<std::string, std::string> ReadEsAnalyzers(const EsSettings& settings);

// Creates the dictionary if it is missing.
void CreateEsDictionary(duckdb::ClientContext& context,
                        std::string_view dictionary,
                        const duckdb::TableCatalogEntry& table);

}  // namespace sdb::connector
