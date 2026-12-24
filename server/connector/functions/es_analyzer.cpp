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
#include <absl/strings/str_join.h>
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

// Names the dictionary of the fields without `analyzer`.
constexpr std::string_view kAnalyzerTag = kEsAnalyzerTag;
// Numbered; "<dictionary> <analyzer>".
constexpr std::string_view kAnalyzersTag = "es.analyzers.";
// Numbered; "<filters> <normalizer>".
constexpr std::string_view kNormalizersTag = "es.normalizers.";
constexpr std::string_view kUnsupported = "unsupported";

struct Part {
  std::string_view name;
  std::string_view stage;
};

// A dictionary is named after its parts: a tokenizer and then filters.
constexpr auto kTokenizers = std::to_array<Part>({
  {"words", "split_text(case := 'none')"},
  {"letters", "split_by_pattern('\\p{L}+', 0)"},
  // Elasticsearch doesn't lowercase what it only normalizes for this one.
  {"lowerletters", "split_by_pattern('\\p{L}+', 0) | lower()"},
  {"keyword", "keyword()"},
});

constexpr auto kFilters = std::to_array<Part>({
  {"lowercase", "lower()"},
  {"asciifolding", "sdb_es_ascii_fold()"},
});

constexpr std::string_view kDefaultSearch = "default_search";

// What a dictionary leaves out of the inverted index or adds to it, the last
// parts of its name.
constexpr std::string_view kDocs = "docs";
constexpr std::string_view kFreqs = "freqs";
constexpr std::string_view kOffsets = "offsets";
constexpr std::string_view kNoNorms = "nonorms";

// Java's Character.isWhitespace, which leaves out the no-break spaces.
constexpr std::u32string_view kWhitespace =
  U"\011\012\013\014\015\034\035\036\037\040\u1680\u2000\u2001\u2002\u2003"
  U"\u2004\u2005\u2006\u2008\u2009\u200A\u2028\u2029\u205F\u3000";

// Elasticsearch's own analyzers.
constexpr auto kBuiltIn = std::to_array<Part>({
  {"keyword", "keyword"},
  {"simple", "letters_lowercase"},
  {"standard", kEsStandardDictionary},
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
    if (const auto* filter = FindPart(kFilters, parts[next])) {
      absl::StrAppend(&definition, " | ", filter->stage);
    }
  }
  return definition;
}

std::vector<std::string_view> ListOf(const EsSetting& setting) {
  std::vector<std::string_view> values{setting.list.begin(),
                                       setting.list.end()};
  for (const std::string_view value :
       absl::StrSplit(setting.text, ',', absl::SkipWhitespace())) {
    values.push_back(absl::StripAsciiWhitespace(value));
  }
  return values;
}

using Parameters = std::map<std::string_view, EsSetting>;

EsSetting Take(Parameters& parameters, std::string_view name) {
  auto node = parameters.extract(name);
  return node ? std::move(node.mapped()) : EsSetting{};
}

// The parameters below `prefix`, by what they define.
std::map<std::string, Parameters> Definitions(const EsSettings& settings,
                                              std::string_view prefix) {
  std::map<std::string, Parameters> definitions;
  for (auto it = settings.lower_bound(prefix);
       it != settings.end() && it->first.starts_with(prefix); ++it) {
    const auto path = std::string_view{it->first}.substr(prefix.size());
    const auto dot = path.rfind('.');
    if (dot == std::string_view::npos) {
      Refuse(absl::StrCat("malformed setting [index.", it->first, "]"));
    }
    definitions[std::string{path.substr(0, dot)}].emplace(path.substr(dot + 1),
                                                          it->second);
  }
  return definitions;
}

bool Customizes(const EsSettings& settings, std::string_view kind,
                std::string_view name) {
  const auto prefix = absl::StrCat("analysis.", kind, ".", name, ".");
  const auto it = settings.lower_bound(prefix);
  return it != settings.end() && it->first.starts_with(prefix);
}

// Empty = not supported.
std::string DictionaryFor(std::string_view analyzer, Parameters parameters,
                          const EsSettings& settings) {
  const auto type = Take(parameters, "type").text;
  if (!type.empty() && type != "custom") {
    const auto* built_in = FindPart(kBuiltIn, type);
    if (!built_in && !absl::c_linear_search(kOtherTypes, type)) {
      Refuse(absl::StrCat("Unknown analyzer type [", type, "] for [", analyzer,
                          "]"));
    }
    return std::string{built_in && parameters.empty() ? built_in->stage : ""};
  }
  const auto tokenizer = Take(parameters, "tokenizer").text;
  if (tokenizer.empty()) {
    Refuse(absl::StrCat("analyzer [", analyzer,
                        "] must specify either an analyzer type, or a "
                        "tokenizer"));
  }
  std::string dictionary{tokenizer == "standard"    ? "words"
                         : tokenizer == "letter"    ? "letters"
                         : tokenizer == "lowercase" ? "lowerletters"
                         : tokenizer == "whitespace" || tokenizer == "keyword"
                           ? std::string_view{tokenizer}
                           : ""};
  if (Customizes(settings, "tokenizer", tokenizer)) {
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
  const auto filters = Take(parameters, "filter");
  for (const auto filter : ListOf(filters)) {
    if (!FindPart(kFilters, filter) || Customizes(settings, "filter", filter)) {
      return {};
    }
    if (!dictionary.ends_with(absl::StrCat("_", filter))) {
      absl::StrAppend(&dictionary, "_", filter);
    }
  }
  if (!ListOf(Take(parameters, "char_filter")).empty() || !parameters.empty()) {
    return {};
  }
  return dictionary;
}

std::string NormalizationFor(std::string_view normalizer, Parameters parameters,
                             const EsSettings& settings) {
  const auto type = Take(parameters, "type").text;
  if (type == "lowercase") {
    return std::string{type};
  }
  if (!type.empty() && type != "custom") {
    Refuse(absl::StrCat("Unknown normalizer type [", type, "] for [",
                        normalizer, "]"));
  }
  if (parameters.contains("tokenizer")) {
    Refuse(absl::StrCat("Custom normalizer [", normalizer,
                        "] cannot configure a tokenizer"));
  }
  const auto filters = Take(parameters, "filter");
  std::vector<std::string_view> parts;
  for (const auto filter : ListOf(filters)) {
    if (!FindPart(kFilters, filter) || Customizes(settings, "filter", filter)) {
      return std::string{kUnsupported};
    }
    parts.push_back(filter);
  }
  if (!ListOf(Take(parameters, "char_filter")).empty() || !parameters.empty()) {
    return std::string{kUnsupported};
  }
  return absl::StrJoin(parts, "_");
}

}  // namespace

std::map<std::string, std::string> ReadEsAnalyzers(const EsSettings& settings) {
  std::map<std::string, std::string> analyzers;
  for (auto& [name, parameters] : Definitions(settings, "analysis.analyzer.")) {
    auto dictionary = DictionaryFor(name, std::move(parameters), settings);
    if (dictionary.empty() && (name == "default" || name == kDefaultSearch ||
                               name == "default_search_quote")) {
      Refuse("this default analyzer is not supported yet");
    }
    analyzers.emplace(name, std::move(dictionary));
  }
  return analyzers;
}

std::map<std::string, std::string> ReadEsNormalizers(
  const EsSettings& settings) {
  std::map<std::string, std::string> normalizers;
  for (auto& [name, parameters] :
       Definitions(settings, "analysis.normalizer.")) {
    normalizers.emplace(
      name, NormalizationFor(name, std::move(parameters), settings));
  }
  return normalizers;
}

std::string EsNormalizedSql(std::string sql, std::string_view normalization) {
  for (const auto filter :
       absl::StrSplit(normalization, '_', absl::SkipEmpty())) {
    sql = filter == "lowercase" ? absl::StrCat("lower(", sql, ")")
                                : absl::StrCat("sdb_es_ascii_fold(", sql, ")");
  }
  return sql;
}

EsAnalyzers::EsAnalyzers(const EsIndexSettings& settings)
  : _default{kEsStandardDictionary},
    _configured{settings.analyzers.begin(), settings.analyzers.end()},
    _normalizers{settings.normalizers.begin(), settings.normalizers.end()} {
  if (const auto node = _configured.extract("default")) {
    _default = node.mapped();
  }
}

EsAnalyzers::EsAnalyzers(const duckdb::TableCatalogEntry& table)
  : _default{kEsStandardDictionary} {
  const auto add = [](auto& names, std::string_view value) {
    const std::pair<std::string, std::string> parts =
      absl::StrSplit(value, absl::MaxSplits(' ', 1));
    names.emplace(parts.second, parts.first);
  };
  for (const auto& [tag, value] : table.tags) {
    if (tag == kAnalyzerTag) {
      _default = value;
    } else if (tag.starts_with(kAnalyzersTag)) {
      add(_configured, value);
    } else if (tag.starts_with(kNormalizersTag)) {
      add(_normalizers, value);
    }
  }
}

void EsAnalyzers::Store(EsTags& tags) const {
  tags[std::string{kAnalyzerTag}] = _default;
  for (const auto& [name, dictionary] : _configured) {
    tags[absl::StrCat(kAnalyzersTag, tags.size())] =
      absl::StrCat(dictionary, " ", name);
  }
  for (const auto& [name, filters] : _normalizers) {
    tags[absl::StrCat(kNormalizersTag, tags.size())] =
      absl::StrCat(filters, " ", name);
  }
}

bool EsAnalyzers::HasDefaultSearch() const {
  return _configured.contains(kDefaultSearch);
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
                                                         : built_in->stage};
  if (dictionary.empty()) {
    RefuseEsMapping(absl::StrCat("[", parameter, "] on field [", field,
                                 "] is not supported yet: analyzer [", analyzer,
                                 "]"));
  }
  return dictionary;
}

EsDictionaries EsAnalyzers::DictionariesOf(std::string_view name,
                                           const EsFieldMapping& field) const {
  const auto analyzer = field.Get("analyzer");
  const bool defaulted = analyzer.empty() || analyzer == "default";
  const auto dictionary = [&](std::string_view parameter,
                              std::string_view otherwise,
                              const std::string& inherited) {
    auto given = field.Get(parameter);
    if (given.empty() && defaulted && _configured.contains(otherwise)) {
      given = otherwise;
    }
    return given.empty() ? inherited : Find(name, parameter, given);
  };
  EsDictionaries found{.index = Find(name, "analyzer", analyzer)};
  auto search = dictionary("search_analyzer", kDefaultSearch, found.index);
  auto quote =
    dictionary("search_quote_analyzer", "default_search_quote", search);
  if (quote != search) {
    found.quote = std::move(quote);
  }
  if (search != found.index) {
    found.search = std::move(search);
  } else if (!found.quote.empty()) {
    found.search = found.index;
  }
  const auto options = field.Get("index_options");
  const bool norms = field.Get("norms") != "false";
  if (options == kDocs && norms) {
    RefuseEsMapping(absl::StrCat("[index_options] on field [", name,
                                 "] is not supported yet: [docs] needs "
                                 "[norms] set to false"));
  }
  if (!options.empty()) {
    absl::StrAppend(&found.index, "_", options);
  }
  if (!norms) {
    absl::StrAppend(&found.index, "_", kNoNorms);
  }
  return found;
}

std::string EsAnalyzers::NormalizationOf(std::string_view name,
                                         const EsFieldMapping& field) const {
  const auto parameter = field.parameters.find("normalizer");
  if (parameter == field.parameters.end()) {
    return {};
  }
  const auto& normalizer = parameter->second;
  const auto configured = _normalizers.find(normalizer);
  if (configured == _normalizers.end()) {
    if (normalizer == "lowercase") {
      return normalizer;
    }
    RefuseEsMapping(absl::StrCat("normalizer [", normalizer,
                                 "] not found for field [", name, "]"));
  }
  if (configured->second == kUnsupported) {
    RefuseEsMapping(absl::StrCat("[normalizer] on field [", name,
                                 "] is not supported yet: normalizer [",
                                 normalizer,
                                 "] has other filters than "
                                 "[lowercase] and [asciifolding]"));
  }
  return configured->second;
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
  const std::vector<std::string_view> parts = absl::StrSplit(dictionary, '_');
  const auto has = [&](std::string_view part) {
    return absl::c_linear_search(parts, part);
  };
  const bool frequency = !has(kDocs);
  const bool position = frequency && !has(kFreqs);
  tokenizer.options["frequency"] = duckdb::Value::BOOLEAN(frequency);
  tokenizer.options["position"] = duckdb::Value::BOOLEAN(position);
  tokenizer.options["norm"] = duckdb::Value::BOOLEAN(!has(kNoNorms));
  if (has(kOffsets)) {
    tokenizer.options["offset"] = duckdb::Value::BOOLEAN(true);
  }
  tokenizer.permissions.owner = table.permissions.owner;
  duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context))
    .CreateTokenizer(context, tokenizer);
}

}  // namespace sdb::connector
