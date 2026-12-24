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

#include "connector/functions/es_analyzer.h"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <simdutf.h>

#include <array>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <vector>

#include "connector/functions/es_common.h"

namespace sdb::connector {
namespace {

// A table with this tag names the dictionary of its fields without `analyzer`.
// One without it is from before the tag: its fields use kFoldingDictionary.
constexpr std::string_view kAnalyzerTag = kEsAnalyzerTag;
// Numbered; "<dictionary> <analyzer>".
constexpr std::string_view kAnalyzersTag = "es.analyzers.";

constexpr std::string_view kFoldingDictionary = "standard";
constexpr std::string_view kStandardDictionary = "words_lowercase";

struct Part {
  std::string_view name;
  std::string_view stage;
};

// A dictionary is named after its parts: a tokenizer and then filters.
constexpr auto kTokenizers = std::to_array<Part>({
  {"words", "split_text(case := 'none')"},
  {"letters", "split_by_pattern('\\p{L}+', 0)"},
  {"keyword", "keyword()"},
});

constexpr auto kFilters = std::to_array<Part>({
  {"lowercase", "lower()"},
  {"asciifolding", "sdb_es_ascii_fold()"},
});

// Java's Character.isWhitespace, which leaves out the no-break spaces.
constexpr std::u32string_view kWhitespace =
  U"\011\012\013\014\015\034\035\036\037\040\u1680\u2000\u2001\u2002\u2003"
  U"\u2004\u2005\u2006\u2008\u2009\u200A\u2028\u2029\u205F\u3000";

// Elasticsearch's own analyzers.
constexpr auto kBuiltIn = std::to_array<Part>({
  {"keyword", "keyword"},
  {"simple", "letters_lowercase"},
  {"standard", kStandardDictionary},
  {"whitespace", "whitespace"},
});

constexpr auto kOtherTypes = std::to_array<std::string_view>({
  "arabic",      "armenian",   "basque",     "bengali",    "brazilian",
  "bulgarian",   "catalan",    "chinese",    "cjk",        "czech",
  "danish",      "default",    "dutch",      "english",    "estonian",
  "fingerprint", "finnish",    "french",     "galician",   "german",
  "greek",       "hindi",      "hungarian",  "indonesian", "irish",
  "italian",     "latvian",    "lithuanian", "norwegian",  "pattern",
  "persian",     "portuguese", "romanian",   "russian",    "serbian",
  "snowball",    "sorani",     "spanish",    "stop",       "swedish",
  "thai",        "turkish",
});

constexpr auto kOtherTokenizers = std::to_array<std::string_view>({
  "PathHierarchy",
  "char_group",
  "classic",
  "edgeNGram",
  "edge_ngram",
  "nGram",
  "ngram",
  "path_hierarchy",
  "pattern",
  "simple_pattern",
  "simple_pattern_split",
  "thai",
  "uax_url_email",
});

[[noreturn]] IRS_NO_INLINE void Refuse(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(reason));
}

template<size_t N>
const Part* FindPart(const std::array<Part, N>& parts, std::string_view name) {
  const auto it =
    absl::c_find_if(parts, [&](const Part& part) { return part.name == name; });
  return it == parts.end() ? nullptr : &*it;
}

std::string Utf8(char32_t c) {
  std::array<char, 4> bytes;
  const auto size = simdutf::convert_utf32_to_utf8(&c, 1, bytes.data());
  return {bytes.data(), size};
}

std::string DefinitionOf(std::string_view dictionary) {
  if (dictionary == kFoldingDictionary) {
    return "split_text(case := 'lower') | "
           "normalize_tokens('en_US.UTF-8', accent := false)";
  }
  const std::vector<std::string_view> parts = absl::StrSplit(dictionary, '_');
  std::string definition;
  if (parts.front() == "whitespace") {
    std::string delimiters;
    for (const auto c : kWhitespace) {
      absl::StrAppend(&delimiters, delimiters.empty() ? "" : ", ",
                      absl::StrCat("'", Utf8(c), "'"));
    }
    definition = absl::StrCat("split_by_delimiters([", delimiters, "])");
  } else {
    definition = FindPart(kTokenizers, parts.front())->stage;
  }
  size_t next = 1;
  if (parts.front() == "words" && parts.size() > 1 && parts[1] == "lowercase") {
    definition = "split_text(case := 'lower')";
    ++next;
  }
  for (; next < parts.size(); ++next) {
    absl::StrAppend(&definition, " | ", FindPart(kFilters, parts[next])->stage);
  }
  return definition;
}

std::vector<std::string_view> ListOf(std::string_view text) {
  std::vector<std::string_view> values;
  absl::ConsumePrefix(&text, "[");
  absl::ConsumeSuffix(&text, "]");
  for (auto value : absl::StrSplit(text, ',', absl::SkipWhitespace())) {
    value = absl::StripAsciiWhitespace(value);
    absl::ConsumePrefix(&value, "\"");
    absl::ConsumeSuffix(&value, "\"");
    values.push_back(value);
  }
  return values;
}

using Parameters = std::map<std::string_view, std::string_view>;

// Empty = not supported.
std::string DictionaryFor(std::string_view analyzer, Parameters parameters,
                          const EsSettings& settings) {
  const auto take = [&](std::string_view name) {
    const auto node = parameters.extract(name);
    return node ? node.mapped() : std::string_view{};
  };
  const auto customizes = [&](std::string_view kind, std::string_view name) {
    const auto prefix = absl::StrCat("analysis.", kind, ".", name, ".");
    const auto it = settings.lower_bound(prefix);
    return it != settings.end() && it->first.starts_with(prefix);
  };
  const auto type = take("type");
  if (!type.empty() && type != "custom") {
    const auto* built_in = FindPart(kBuiltIn, type);
    if (!built_in && !absl::c_linear_search(kOtherTypes, type)) {
      Refuse(absl::StrCat("Unknown analyzer type [", type, "] for [", analyzer,
                          "]"));
    }
    return std::string{built_in && parameters.empty() ? built_in->stage : ""};
  }
  const auto tokenizer = take("tokenizer");
  if (tokenizer.empty()) {
    Refuse(absl::StrCat("analyzer [", analyzer,
                        "] must specify either an analyzer type, or a "
                        "tokenizer"));
  }
  std::string dictionary{tokenizer == "standard"    ? "words"
                         : tokenizer == "letter"    ? "letters"
                         : tokenizer == "lowercase" ? "letters_lowercase"
                         : tokenizer == "whitespace" || tokenizer == "keyword"
                           ? tokenizer
                           : ""};
  if (customizes("tokenizer", tokenizer)) {
    return {};
  }
  if (dictionary.empty()) {
    if (!absl::c_linear_search(kOtherTokenizers, tokenizer)) {
      Refuse(absl::StrCat("Custom Analyzer [", analyzer,
                          "] failed to find tokenizer under name [", tokenizer,
                          "]"));
    }
    return {};
  }
  for (const auto filter : ListOf(take("filter"))) {
    if (!FindPart(kFilters, filter) || customizes("filter", filter)) {
      return {};
    }
    if (!dictionary.ends_with(absl::StrCat("_", filter))) {
      absl::StrAppend(&dictionary, "_", filter);
    }
  }
  if (!ListOf(take("char_filter")).empty() || !parameters.empty()) {
    return {};
  }
  return dictionary;
}

}  // namespace

std::map<std::string, std::string> ReadEsAnalyzers(const EsSettings& settings) {
  constexpr std::string_view kPrefix = "analysis.analyzer.";
  std::map<std::string_view, Parameters> given;
  for (auto it = settings.lower_bound(kPrefix);
       it != settings.end() && it->first.starts_with(kPrefix); ++it) {
    const auto path = std::string_view{it->first}.substr(kPrefix.size());
    const auto dot = path.rfind('.');
    if (dot == std::string_view::npos) {
      Refuse(absl::StrCat("malformed setting [index.", it->first, "]"));
    }
    given[path.substr(0, dot)].emplace(path.substr(dot + 1), it->second);
  }
  std::map<std::string, std::string> analyzers;
  for (auto& [name, parameters] : given) {
    auto dictionary = DictionaryFor(name, std::move(parameters), settings);
    if (name == "default" && dictionary.empty()) {
      Refuse("this default analyzer is not supported yet");
    }
    analyzers.emplace(name, std::move(dictionary));
  }
  return analyzers;
}

EsAnalyzers::EsAnalyzers(const std::map<std::string, std::string>& configured)
  : _default{kStandardDictionary},
    _configured{configured.begin(), configured.end()} {
  if (const auto node = _configured.extract("default")) {
    _default = node.mapped();
  }
}

EsAnalyzers::EsAnalyzers(const duckdb::TableCatalogEntry& table)
  : _folds_accents{!table.tags.contains(std::string{kAnalyzerTag})},
    _default{kFoldingDictionary} {
  for (const auto& [tag, value] : table.tags) {
    if (tag == kAnalyzerTag) {
      _default = value;
    } else if (tag.starts_with(kAnalyzersTag)) {
      const std::pair<std::string, std::string> parts =
        absl::StrSplit(value, absl::MaxSplits(' ', 1));
      _configured.emplace(parts.second, parts.first);
    }
  }
}

void EsAnalyzers::Store(EsTags& tags) const {
  tags[std::string{kAnalyzerTag}] = _default;
  for (const auto& [name, dictionary] : _configured) {
    tags[absl::StrCat(kAnalyzersTag, tags.size())] =
      absl::StrCat(dictionary, " ", name);
  }
}

std::string EsAnalyzers::NameOf(const EsFieldMapping& field) const {
  const bool implied = field.analyzer == "default" ||
                       (_folds_accents && field.analyzer == "standard");
  return implied ? std::string{} : field.analyzer;
}

std::string EsAnalyzers::Find(std::string_view field,
                              std::string_view parameter,
                              std::string_view analyzer) const {
  if (analyzer.empty() || analyzer == "default") {
    return _default;
  }
  const auto configured = _configured.find(analyzer);
  const auto* built_in = FindPart(kBuiltIn, analyzer);
  if (configured == _configured.end() && !built_in &&
      !absl::c_linear_search(kOtherTypes, analyzer)) {
    RefuseEsMapping(absl::StrCat("analyzer [", analyzer,
                                 "] has not been configured in mappings"));
  }
  std::string dictionary{configured != _configured.end() ? configured->second
                         : !built_in                     ? std::string_view{}
                         : _folds_accents && analyzer == "standard"
                           ? kFoldingDictionary
                           : built_in->stage};
  if (dictionary.empty()) {
    RefuseEsMapping(absl::StrCat("[", parameter, "] on field [", field,
                                 "] is not supported yet: analyzer [", analyzer,
                                 "]"));
  }
  return dictionary;
}

std::string EsAnalyzers::DictionaryOf(std::string_view name,
                                      const EsFieldMapping& field) const {
  auto dictionary = Find(name, "analyzer", field.analyzer);
  for (const auto& [parameter, analyzer] : field.search_analyzers) {
    if (Find(name, parameter, analyzer) != dictionary) {
      RefuseEsMapping(absl::StrCat("[", parameter, "] on field [", name,
                                   "] is not supported yet: it differs from "
                                   "the [analyzer]"));
    }
  }
  return dictionary;
}

void CreateEsDictionary(duckdb::ClientContext& context,
                        std::string_view dictionary,
                        const duckdb::TableCatalogEntry& table) {
  duckdb::CreateTokenizerInfo tokenizer;
  tokenizer.SetQualifiedName(
    duckdb::QualifiedName{duckdb::Identifier{}, duckdb::Identifier{kEsSchema},
                          duckdb::Identifier{dictionary}});
  tokenizer.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  tokenizer.definition = DefinitionOf(dictionary);
  tokenizer.options["frequency"] = duckdb::Value::BOOLEAN(true);
  tokenizer.options["position"] = duckdb::Value::BOOLEAN(true);
  tokenizer.options["norm"] = duckdb::Value::BOOLEAN(true);
  tokenizer.permissions.owner = table.permissions.owner;
  duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context))
    .CreateTokenizer(context, tokenizer);
}

}  // namespace sdb::connector
