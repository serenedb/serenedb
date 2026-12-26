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

#include <simdjson.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "network/http/request.hpp"
#include "server/utils/simdjson_sink.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

struct SourceFilter {
  std::vector<std::string> includes;
  std::vector<std::string> excludes;
  bool fetch = true;
  bool given = false;    // the request asks for it, or not to have it
  bool vectors = false;  // shows the vectors too, not only the ones it includes

  // Whether the answer can have a vector.
  bool Whole() const { return fetch && (vectors || !includes.empty()); }
};

// Whether a pattern, whose only operator is *, covers the whole text.
bool MatchesWildcard(std::string_view text, std::string_view pattern);

// Nothing but the document is stored, so a list of other fields leaves only it
// out.
void ApplyStoredFields(std::span<const std::string> names, SourceFilter& out);

void ReadSourceFilter(simdjson::ondemand::value value, SourceFilter& out);

void ReadSourceFilter(std::span<const HttpParam> query, SourceFilter& out);

// A string or an array of them.
std::vector<std::string> ReadPaths(simdjson::ondemand::value value,
                                   std::string_view what);

std::vector<std::string> SplitPaths(std::string_view text);

void AppendSourceFilter(const SourceFilter& filter,
                        sdb::utils::JsonBuilder& out);

// Elasticsearch has two sets of rules. When an exclude has a wildcard, `*`
// crosses dots and an object left empty stays. Otherwise `*` stays within a
// name, `**` stands for one or more names, and what is left empty goes.
class SourceWriter {
 public:
  explicit SourceWriter(const SourceFilter& filter);

  void Append(std::string_view source, sdb::utils::JsonBuilder& out);

 private:
  using Value = simdjson::ondemand::value;

  bool AppendObject(simdjson::ondemand::object object, bool included,
                    size_t depth);
  bool AppendArray(simdjson::ondemand::array array, bool included,
                   size_t depth);
  bool AppendValue(Value value, bool included, size_t depth);
  bool Covered(std::span<const std::string> patterns) const;

  bool _crosses_dots;
  std::vector<std::string> _includes;
  std::vector<std::string> _excludes;
  std::string _path;
  sdb::utils::JsonBuilder* _out = nullptr;
  sdb::utils::JsonParser _json;
};

}  // namespace sdb::network::http::es
