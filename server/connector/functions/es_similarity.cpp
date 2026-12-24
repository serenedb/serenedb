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

#include "connector/functions/es_similarity.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <array>
#include <cmath>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <utility>

#include "search/scorer_options.h"

namespace sdb::connector {
namespace {

// Numbered; "<scorer>\n<similarity>".
constexpr std::string_view kSimilaritiesTag = "es.similarities.";
constexpr std::string_view kBoolean = "constant(1)";

[[noreturn]] IRS_NO_INLINE void Refuse(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(reason));
}

float ReadFloat(search::ScorerParameters& given, std::string_view name,
                float otherwise) {
  const auto node = given.extract(name);
  float value = otherwise;
  if (node && !absl::SimpleAtof(node.mapped(), &value)) {
    Refuse(absl::StrCat("Failed to parse float setting [", name,
                        "] with value [", node.mapped(), "]"));
  }
  return value;
}

// As Java prints it.
std::string Shown(float value) {
  auto text = absl::StrCat(value);
  if (std::isfinite(value) && !absl::StrContains(text, '.') &&
      !absl::StrContains(text, 'e')) {
    text += ".0";
  }
  return text;
}

float ReadNonNegative(search::ScorerParameters& given, std::string_view name,
                      float otherwise) {
  const auto value = ReadFloat(given, name, otherwise);
  if (!std::isfinite(value) || value < 0) {
    Refuse(absl::StrCat("illegal ", name, " value: ", Shown(value),
                        ", must be a non-negative finite value"));
  }
  return value;
}

std::string Bm25(search::ScorerParameters& given) {
  const auto k1 = ReadNonNegative(given, "k1", 1.2F);
  const auto b = ReadFloat(given, "b", 0.75F);
  if (!(b >= 0 && b <= 1)) {
    Refuse(
      absl::StrCat("illegal b value: ", Shown(b), ", must be between 0 and 1"));
  }
  // No analyzer puts two tokens at one position.
  if (const auto node = given.extract("discount_overlaps");
      node && node.mapped() != "true" && node.mapped() != "false") {
    Refuse(absl::StrCat("Failed to parse value [", node.mapped(),
                        "] as only [true] or [false] are allowed."));
  }
  return absl::StrCat("bm25(", k1, ",", b, ")");
}

std::string Dfi(search::ScorerParameters& given) {
  const auto node = given.extract("independence_measure");
  const std::string_view measure = node ? node.mapped() : std::string_view{};
  if (measure != "standardized" && measure != "saturated" &&
      measure != "chisquared") {
    Refuse(absl::StrCat("Unsupported IndependenceMeasure [",
                        node ? measure : "null",
                        "], expected one of [standardized, saturated, "
                        "chisquared]"));
  }
  return absl::StrCat("dfi('",
                      measure == "chisquared" ? "chi_squared" : measure, "')");
}

std::string LmDirichlet(search::ScorerParameters& given) {
  return absl::StrCat("lm_dirichlet(", ReadNonNegative(given, "mu", 2000), ")");
}

std::string LmJelinekMercer(search::ScorerParameters& given) {
  const auto lambda = ReadFloat(given, "lambda", 0.1F);
  if (!(lambda > 0 && lambda <= 1)) {
    Refuse("lambda must be in the range (0 .. 1]");
  }
  return absl::StrCat("lm_jm(", lambda, ")");
}

std::string Boolean(search::ScorerParameters&) { return std::string{kBoolean}; }

struct Kind {
  std::string_view type;
  std::string (*scorer)(search::ScorerParameters&);
};

// Elasticsearch's own; any other type is a scorer of SQL.
constexpr auto kKinds = std::to_array<Kind>({
  {"BM25", Bm25},
  {"DFI", Dfi},
  {"LMDirichlet", LmDirichlet},
  {"LMJelinekMercer", LmJelinekMercer},
  {"boolean", Boolean},
});

constexpr auto kOtherTypes = std::to_array<std::string_view>({
  "DFR",
  "IB",
  "scripted",
});

std::string ScorerFor(std::string_view similarity,
                      search::ScorerParameters given) {
  const auto node = given.extract("type");
  if (!node) {
    Refuse(absl::StrCat("Similarity [", similarity,
                        "] must have an associated type"));
  }
  const std::string_view type = node.mapped();
  if (absl::c_linear_search(kOtherTypes, type)) {
    Refuse(absl::StrCat("similarity [", similarity, "] of type [", type,
                        "] is not supported yet"));
  }
  const auto kind = absl::c_find_if(
    kKinds, [&](const Kind& kind) { return kind.type == type; });
  const auto scorer = kind != kKinds.end() ? std::optional{kind->scorer(given)}
                                           : search::ScorerCall(type, given);
  if (!scorer) {
    Refuse(absl::StrCat("Unknown Similarity type [", type, "] for [",
                        similarity, "]"));
  }
  if (!given.empty()) {
    Refuse(
      absl::StrCat("Unknown settings for similarity of type [", type, "]: [",
                   absl::StrJoin(given, ", ",
                                 [](std::string* out, const auto& parameter) {
                                   absl::StrAppend(out, parameter.first);
                                 }),
                   "]"));
  }
  return *scorer;
}

}  // namespace

std::map<std::string, std::string> ReadEsSimilarities(
  const EsSettings& settings) {
  constexpr std::string_view kPrefix = "similarity.";
  std::map<std::string, search::ScorerParameters> given;
  for (auto it = settings.lower_bound(kPrefix);
       it != settings.end() && it->first.starts_with(kPrefix); ++it) {
    const auto path = std::string_view{it->first}.substr(kPrefix.size());
    const auto dot = path.find('.');
    if (dot == std::string_view::npos) {
      Refuse(absl::StrCat("malformed setting [index.", it->first, "]"));
    }
    given[std::string{path.substr(0, dot)}].emplace(path.substr(dot + 1),
                                                    it->second.text);
  }
  std::map<std::string, std::string> similarities;
  for (auto& [name, parameters] : given) {
    if (name == "BM25" || name == "boolean") {
      Refuse(absl::StrCat("illegal value for [index.similarity.", name,
                          "] cannot redefine built-in similarity"));
    }
    similarities.emplace(name, ScorerFor(name, std::move(parameters)));
  }
  return similarities;
}

EsSimilarities::EsSimilarities(std::map<std::string, std::string> configured)
  : _configured{std::make_move_iterator(configured.begin()),
                std::make_move_iterator(configured.end())} {}

EsSimilarities::EsSimilarities(const duckdb::TableCatalogEntry& table) {
  for (const auto& [tag, value] : table.tags) {
    if (tag.starts_with(kSimilaritiesTag)) {
      const std::pair<std::string, std::string> parts =
        absl::StrSplit(value, absl::MaxSplits('\n', 1));
      _configured.emplace(parts.second, parts.first);
    }
  }
}

void EsSimilarities::Store(EsTags& tags) const {
  for (const auto& [name, scorer] : _configured) {
    tags[absl::StrCat(kSimilaritiesTag, tags.size())] =
      absl::StrCat(scorer, "\n", name);
  }
}

std::optional<std::string_view> EsSimilarities::Find(
  std::string_view similarity) const {
  if (const auto it = _configured.find(similarity); it != _configured.end()) {
    return it->second;
  }
  if (similarity == "boolean") {
    return kBoolean;
  }
  if (similarity == "BM25" || similarity == "default") {
    return std::string_view{};
  }
  return std::nullopt;
}

std::string_view EsSimilarities::ScorerOf(std::string_view name,
                                          const EsFieldMapping& field) const {
  if (field.type != "text" && field.type != "keyword" &&
      field.type != "boolean") {
    return {};
  }
  const auto given = field.Get("similarity");
  const auto scorer = Find(given.empty() ? "default" : given);
  if (!scorer) {
    RefuseEsMapping(absl::StrCat("Unknown Similarity type [", given,
                                 "] for field [", name, "]"));
  }
  return *scorer;
}

}  // namespace sdb::connector
