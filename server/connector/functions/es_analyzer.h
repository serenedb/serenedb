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
#include <vector>

#include "connector/functions/es_mapping.h"

namespace sdb::connector {

// The analyzer of text fields.
inline constexpr std::string_view kEsStandardDictionary = "words_lowercase";

using EsTags = decltype(duckdb::CreateInfo::tags);

struct EsSetting {
  std::string text;
  // Of an array, which has no text.
  std::vector<std::string> list;
};

// The settings of an index, by name and without "index.".
using EsSettings = std::map<std::string, EsSetting, std::less<>>;

// Of a `text` field.
struct EsDictionaries {
  // Of the inverted index: how the values are split, and what it has of them.
  std::string index;
  // Of a query and of the phrases of a query, empty if they don't differ.
  std::string search;
  std::string quote;
};

// The analyzers a `text` field of an index can name. Each is a text search
// dictionary of the es schema; an empty one isn't supported.
class EsAnalyzers {
 public:
  // Of a new index.
  explicit EsAnalyzers(const EsIndexSettings& settings);
  explicit EsAnalyzers(const duckdb::TableCatalogEntry& table);

  // Throws if the index doesn't have the analyzers of the field.
  EsDictionaries DictionariesOf(std::string_view name,
                                const EsFieldMapping& field) const;
  // The filters of the normalizer of a `keyword`, joined by "_".
  std::string NormalizationOf(std::string_view name,
                              const EsFieldMapping& field) const;
  // Whether queries use another analyzer than the default one.
  bool HasDefaultSearch() const;
  void Store(EsTags& tags) const;

 private:
  std::string Find(std::string_view field, std::string_view parameter,
                   std::string_view analyzer) const;

  std::string _default;
  std::map<std::string, std::string, std::less<>> _configured;
  std::map<std::string, std::string, std::less<>> _normalizers;
};

// The analyzers that `settings` define, with their dictionaries.
std::map<std::string, std::string> ReadEsAnalyzers(const EsSettings& settings);

// The normalizers that `settings` define, each as its filters joined by "_".
std::map<std::string, std::string> ReadEsNormalizers(
  const EsSettings& settings);

// `sql` with the filters applied in their order.
std::string EsNormalizedSql(std::string sql, std::string_view normalization);

// Creates the dictionary if it is missing.
void CreateEsDictionary(duckdb::ClientContext& context,
                        std::string_view dictionary,
                        const duckdb::TableCatalogEntry& table);

}  // namespace sdb::connector
