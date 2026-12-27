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

#include "replication/published_index.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "catalog/lookup.hpp"
#include "pg/sql_utils.hpp"

namespace sdb::replication {
namespace {

constexpr auto kLanguages =
  std::to_array<std::pair<std::string_view, std::string_view>>({
    {"arabic", "ar"},     {"armenian", "hy"},   {"basque", "eu"},
    {"catalan", "ca"},    {"czech", "cs"},      {"danish", "da"},
    {"dutch", "nl"},      {"english", "en"},    {"esperanto", "eo"},
    {"estonian", "et"},   {"finnish", "fi"},    {"french", "fr"},
    {"german", "de"},     {"greek", "el"},      {"hindi", "hi"},
    {"hungarian", "hu"},  {"indonesian", "id"}, {"irish", "ga"},
    {"italian", "it"},    {"lithuanian", "lt"}, {"nepali", "ne"},
    {"norwegian", "no"},  {"persian", "fa"},    {"polish", "pl"},
    {"portuguese", "pt"}, {"romanian", "ro"},   {"russian", "ru"},
    {"serbian", "sr"},    {"spanish", "es"},    {"swedish", "sv"},
    {"tamil", "ta"},      {"turkish", "tr"},    {"ukrainian", "uk"},
    {"yiddish", "yi"},
  });

constexpr std::string_view kTrigrams = "trigrams";
constexpr std::string_view kWords = "split_text(case := 'lower')";
constexpr std::string_view kEnglishStopWords =
  " | remove_stopwords(['i', 'me', 'my', 'myself', 'we', 'our', 'ours', "
  "'ourselves', 'you', 'your', 'yours', 'yourself', 'yourselves', 'he', 'him', "
  "'his', 'himself', 'she', 'her', 'hers', 'herself', 'it', 'its', 'itself', "
  "'they', 'them', 'their', 'theirs', 'themselves', 'what', 'which', 'who', "
  "'whom', 'this', 'that', 'these', 'those', 'am', 'is', 'are', 'was', 'were', "
  "'be', 'been', 'being', 'have', 'has', 'had', 'having', 'do', 'does', 'did', "
  "'doing', 'a', 'an', 'the', 'and', 'but', 'if', 'or', 'because', 'as', "
  "'until', 'while', 'of', 'at', 'by', 'for', 'with', 'about', 'against', "
  "'between', 'into', 'through', 'during', 'before', 'after', 'above', "
  "'below', 'to', 'from', 'up', 'down', 'in', 'out', 'on', 'off', 'over', "
  "'under', 'again', 'further', 'then', 'once', 'here', 'there', 'when', "
  "'where', 'why', 'how', 'all', 'any', 'both', 'each', 'few', 'more', 'most', "
  "'other', 'some', 'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', "
  "'than', 'too', 'very', 's', 't', 'can', 'will', 'just', 'don', 'should', "
  "'now'])";

std::string StagesOf(std::string_view configuration) {
  if (configuration == "simple") {
    return std::string{kWords};
  }
  if (configuration == kTrigrams) {
    return "generate_wildcard_ngrams(keyword(), 3)";
  }
  const auto language = absl::c_find_if(kLanguages, [&](const auto& known) {
    return known.first == configuration;
  });
  if (language == kLanguages.end()) {
    return {};
  }
  return absl::StrCat(
    kWords, configuration == "english" ? kEnglishStopWords : std::string_view{},
    " | stem_words('", language->second, "')");
}

}  // namespace

std::unique_ptr<duckdb::CreateIndexInfo> ParseIndex(
  const catalog::PublishedTable& table, std::string_view definition) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery(
    absl::StrCat("CREATE INDEX ON ", pg::QuoteIdentifier(table.schema), ".",
                 pg::QuoteIdentifier(table.name), " ", definition));
  if (parser.statements.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("the publisher sent more than an index: ", definition));
  }
  auto& statement =
    irs::utils::downCast<duckdb::CreateStatement>(*parser.statements.front());
  return std::make_unique<duckdb::CreateIndexInfo>(
    irs::utils::downCast<duckdb::CreateIndexInfo>(*statement.info));
}

std::unique_ptr<duckdb::CreateDictionaryInfo> MissingDictionary(
  duckdb::ClientContext& context, const catalog::PublishedTable& table,
  const duckdb::ParsedIndexKey& key) {
  if (!key.opclass || key.opclass->IsQualified()) {
    return nullptr;
  }
  const auto stages = StagesOf(key.opclass->name);
  if (stages.empty()) {
    return nullptr;
  }
  auto info = std::make_unique<duckdb::CreateDictionaryInfo>();
  info->name = {duckdb::Identifier{table.schema}, key.opclass->name};
  const auto lookup = catalog::RunLookup(context, nullptr);
  if (lookup.Find(catalog::NameSet::Dictionaries, {.name = info->name}) ||
      lookup.Find(catalog::NameSet::Dictionaries, {.name = *key.opclass})) {
    return nullptr;
  }
  info->stages =
    duckdb::Parser::GetBuiltinParser().ParseSingleExpression(stages);
  if (key.opclass->name != kTrigrams) {
    for (const auto* feature : {"frequency", "position", "norm"}) {
      info->options.emplace(feature, duckdb::ConstantExpression::Boolean(true));
    }
  }
  return info;
}

}  // namespace sdb::replication
