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

#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "connector/functions/es_analyzer.h"

namespace sdb::connector {

// The similarities a field of an index can name, each a scorer as SQL calls it:
// `bm25(1.5,0.2)`.
class EsSimilarities {
 public:
  // Of a new index.
  explicit EsSimilarities(std::map<std::string, std::string> configured);
  explicit EsSimilarities(const duckdb::TableCatalogEntry& table);

  // Empty for Elasticsearch's default. Throws if the index doesn't have the
  // similarity of the field.
  std::string_view ScorerOf(std::string_view name,
                            const EsFieldMapping& field) const;
  // nullopt = no such similarity.
  std::optional<std::string_view> Find(std::string_view similarity) const;
  void Store(EsTags& tags) const;

 private:
  std::map<std::string, std::string, std::less<>> _configured;
};

// The similarities that `settings` define, with their scorers.
std::map<std::string, std::string> ReadEsSimilarities(
  const EsSettings& settings);

}  // namespace sdb::connector
