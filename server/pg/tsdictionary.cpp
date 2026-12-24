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

#include "pg/tsdictionary.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <iresearch/analysis/classification_tokenizer.hpp>
#include <iresearch/analysis/collation_tokenizer.hpp>
#include <iresearch/analysis/delimited_tokenizer.hpp>
#include <iresearch/analysis/filter_tokens_tokenizer.hpp>
#include <iresearch/analysis/geo_tokenizer.hpp>
#include <iresearch/analysis/html_strip_tokenizer.hpp>
#include <iresearch/analysis/icu_text_tokenizer.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/multi_delimited_tokenizer.hpp>
#include <iresearch/analysis/nearest_neighbors_tokenizer.hpp>
#include <iresearch/analysis/ngram_tokenizer.hpp>
#include <iresearch/analysis/normalizing_tokenizer.hpp>
#include <iresearch/analysis/path_hierarchy_tokenizer.hpp>
#include <iresearch/analysis/pattern_tokenizer.hpp>
#include <iresearch/analysis/pipeline_tokenizer.hpp>
#include <iresearch/analysis/solr_synonyms_tokenizer.hpp>
#include <iresearch/analysis/sparse_ngram_tokenizer.hpp>
#include <iresearch/analysis/split_by_non_alpha_tokenizer.hpp>
#include <iresearch/analysis/stemming_tokenizer.hpp>
#include <iresearch/analysis/stopwords_tokenizer.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/union_tokenizer.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/analysis/text/dict/stopwords_loader.hpp>
#include <iresearch/analysis/wordnet_synonyms_tokenizer.hpp>
#include <iresearch/icu/text/text_normalizer.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/attribute_provider.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/locale_serde.hpp>
#include <iresearch/utils/misc.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/snowball_stemmer.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "connector/functions/tokenizer_functions.h"
#include "pg/option_help.h"
#include "pg/tokenizer_options.h"

namespace sdb::pg {
namespace {

using namespace std::string_view_literals;

template<const auto& Array>
void VisitValues(auto&& callback) {
  [&]<std::size_t... Is>(std::index_sequence<Is...>) {
    (callback.template operator()<Array[Is]>(), ...);
  }(std::make_index_sequence<std::size(Array)>{});
}

uint32_t ParseKeepMark(std::string_view item) {
  uint32_t mark = 0;
  if (item.size() > 2 && (item[0] == 'U' || item[0] == 'u') && item[1] == '+') {
    const auto* begin = item.data() + 2;
    const auto* end = item.data() + item.size();
    const auto [ptr, ec] = fast_float::from_chars(begin, end, mark, 16);
    if (ec != std::errc{} || ptr != end) {
      mark = 0;
    }
  } else {
    std::vector<uint32_t> chars;
    irs::utf8_utils::DecodeReplacing(item, chars);
    if (chars.size() == 1) {
      mark = chars[0];
    }
  }
  if (mark > 0x10FFFF || !duckdb::text::Normalizer::IsNonspacingMark(mark)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value in \"keep_marks\" parameter"),
      ERR_DETAIL("\"", item, "\" is not a single nonspacing mark"),
      ERR_HINT(tokenizer_options::kKeepMarks.description));
  }
  return mark;
}

void ParseCommaSeparated(std::string_view input,
                         std::invocable<std::string_view> auto&& callback) {
  for (std::string_view token :
       absl::StrSplit(input, ',', absl::SkipWhitespace())) {
    token = absl::StripAsciiWhitespace(token);
    if (token.size() < 2 || token.front() != '\"' || token.back() != '\"') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid format of list of words(should be "
                              "comma-separated and quoted)"));
    }
    token = token.substr(1, token.size() - 2);
    if (!token.empty()) {
      callback(token);
    }
  }
}

bool ForEachListValue(const duckdb::Value& value,
                      std::invocable<std::string_view> auto&& callback) {
  const auto id = value.type().id();
  if (id != duckdb::LogicalTypeId::LIST && id != duckdb::LogicalTypeId::ARRAY) {
    return false;
  }
  const auto& children = id == duckdb::LogicalTypeId::LIST
                           ? duckdb::ListValue::GetChildren(value)
                           : duckdb::ArrayValue::GetChildren(value);
  for (const auto& item : children) {
    if (item.IsNull()) {
      continue;
    }
    const auto text =
      item.DefaultCastAs(duckdb::LogicalType::VARCHAR).GetValue<std::string>();
    if (!text.empty()) {
      callback(std::string_view{text});
    }
  }
  return true;
}

void ForEachWord(const duckdb::Value& value,
                 std::invocable<std::string_view> auto&& callback) {
  if (!ForEachListValue(value, callback)) {
    ParseCommaSeparated(
      value.DefaultCastAs(duckdb::LogicalType::VARCHAR).GetValue<std::string>(),
      callback);
  }
}

constexpr OptionInfo kTSDictionaryRootOptions[] = {
  tokenizer_options::kTemplate};
constexpr OptionGroup kTSDictionaryGroup = {
  "Text Search Dictionary", kTSDictionaryRootOptions,
  tokenizer_options::kTokenizerSubgroups};

std::string_view TypeNameOf(const irs::analysis::TokenizerOptions& cfg) {
  return std::visit(
    [](const auto& opts) {
      using Options = std::decay_t<decltype(opts)>;
      return Options::Owner::type_name();
    },
    cfg.config);
}

constexpr std::string_view kCreateOperation = "CREATE TEXT SEARCH DICTIONARY";

class CreateTSDictionaryOptions : public OptionsParser {
 public:
  CreateTSDictionaryOptions(std::string_view type, Options options,
                            TokenizerOptionsList children,
                            std::string_view operation)
    : OptionsParser{std::move(options),
                    kTSDictionaryGroup,
                    {.operation = operation}},
      _children{std::move(children)} {
    ParseOptions([&] { Dispatch(type, _config); });
  }

  irs::analysis::TokenizerOptions Result() && { return std::move(_config); }

 private:
  TokenizerOptionsList TakeChildren() { return std::move(_children); }

  template<const OptionInfo& Info, typename T = OptionInfo::CppType<Info.type>>
  T Value() {
    return OptionsParser::EraseOptionOrDefault<Info>();
  }

  template<const OptionInfo& Info>
  duckdb::Value EraseValue() {
    auto entry = OptionsParser::EraseOption(Info, /*requires_parameter=*/true);
    if (!entry) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("required parameter \"", Info.name, "\" was not found"));
    }
    SDB_ASSERT(*entry);
    return std::move(**entry);
  }

  template<const OptionInfo& Info>
  void ForEachListItem(std::invocable<std::string_view> auto&& callback) {
    ForEachWord(EraseValue<Info>(), callback);
  }

  template<const OptionInfo& Info>
  std::vector<std::string> PathSegments() {
    std::vector<std::string> segments;
    const duckdb::Value value = EraseValue<Info>();
    if (ForEachListValue(value, [&](std::string_view segment) {
          segments.emplace_back(segment);
        })) {
      return segments;
    }
    const auto path =
      value.DefaultCastAs(duckdb::LogicalType::VARCHAR).GetValue<std::string>();
    return absl::StrSplit(path, '/', absl::SkipEmpty());
  }

  template<const OptionInfo& Info, typename Field>
  void ResolveStringInto(Field& field) {
    const auto assign = [](Field& f, std::string&& s) {
      if constexpr (std::is_same_v<Field, std::string>) {
        f = std::move(s);
      } else {
        f.assign(reinterpret_cast<const typename Field::value_type*>(s.data()),
                 s.size());
      }
    };
    if (OptionsParser::HasOption(Info.name)) {
      auto raw = OptionsParser::EraseOptionOrDefault<Info>();
      if (!raw.empty()) {
        assign(field, std::move(raw));
      }
      return;
    }
    auto def = Info.GetDefaultValue<std::string>();
    if (!def.empty()) {
      assign(field, std::move(def));
    }
  }

  template<const OptionInfo& Info>
  duckdb::text::Locale ResolveLocale() {
    if (OptionsParser::HasOption(Info.name)) {
      auto raw = OptionsParser::EraseOptionOrDefault<Info>();
      if (raw.empty()) {
        return {};
      }
      duckdb::text::Locale loc;
      std::string reason;
      if (!duckdb::text::Locale::TryParse(raw, loc, reason)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid locale \"", raw, "\" for option \"",
                                Info.name, "\""),
                        ERR_DETAIL(reason));
      }
      return loc;
    }
    return {};
  }

  template<const OptionInfo& Info, typename Enum>
  Enum ResolveEnum() {
    if (OptionsParser::HasOption(Info.name)) {
      auto raw = OptionsParser::EraseOptionOrDefault<Info>();
      auto parsed =
        magic_enum::enum_cast<Enum>(raw, magic_enum::case_insensitive);
      SDB_ASSERT(parsed.has_value());
      return *parsed;
    }
    auto default_view = Info.GetDefaultValue<std::string>();
    auto parsed =
      magic_enum::enum_cast<Enum>(default_view, magic_enum::case_insensitive);
    SDB_ASSERT(parsed.has_value());
    return *parsed;
  }

  irs::KeywordTokenizer::Options BuildKeyword() { return {}; }

  irs::analysis::StemmingTokenizer::Options BuildStem() {
    irs::analysis::StemmingTokenizer::Options opts;
    opts.locale = ResolveLocale<tokenizer_options::kLocale>();
    if (!opts.locale.IsBogus()) {
      const std::string language{opts.locale.GetLanguage()};
      if (!irs::make_stemmer_ptr(language.c_str(), nullptr)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("stem_words: there is no stemmer for the language \"",
                  language, "\" of locale \"", opts.locale.GetName(), "\""));
      }
    }
    return opts;
  }

  irs::analysis::CollationTokenizer::Options BuildCollation() {
    irs::analysis::CollationTokenizer::Options opts;
    opts.locale = ResolveLocale<tokenizer_options::kLocale>();
    std::string collation;
    if (!opts.locale.IsBogus() && !opts.locale.GetCollation(collation)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("collate_tokens: there is no collation for locale \"",
                opts.locale.GetName(), "\""));
    }
    return opts;
  }

  irs::analysis::NormalizingTokenizer::Options BuildNormalizing() {
    irs::analysis::NormalizingTokenizer::Options opts;
    opts.locale = ResolveLocale<tokenizer_options::kNormLocale>();
    const std::string convert = Value<tokenizer_options::kNormCase>();
    if (absl::EqualsIgnoreCase(convert, tokenizer_options::kFoldCase)) {
      opts.fold = true;
      opts.case_convert = irs::Case::Lower;
    } else {
      const auto parsed =
        magic_enum::enum_cast<irs::Case>(convert, magic_enum::case_insensitive);
      SDB_ASSERT(parsed.has_value());
      opts.case_convert = *parsed;
    }
    opts.accent = Value<tokenizer_options::kAccent>();
    opts.form =
      ResolveEnum<tokenizer_options::kForm, irs::analysis::NormForm>();
    if (OptionsParser::HasOption(tokenizer_options::kKeepMarks)) {
      if (opts.accent) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("\"keep_marks\" parameter requires \"accent\" to be false"));
      }
      ForEachListItem<tokenizer_options::kKeepMarks>(
        [&](std::string_view item) {
          opts.keep_marks.push_back(ParseKeepMark(item));
        });
      absl::c_sort(opts.keep_marks);
      opts.keep_marks.erase(std::ranges::unique(opts.keep_marks).begin(),
                            opts.keep_marks.end());
    }
    return opts;
  }

  irs::analysis::DelimitedTokenizer::Options BuildDelimiter() {
    irs::analysis::DelimitedTokenizer::Options opts;
    opts.delimiter =
      OptionsParser::EraseOptionOrDefault<tokenizer_options::kDelimiter>();
    return opts;
  }

  irs::analysis::MultiDelimitedTokenizer::Options BuildMultiDelimiter() {
    irs::analysis::MultiDelimitedTokenizer::Options opts;
    ForEachListItem<tokenizer_options::kDelimiters>([&](std::string_view d) {
      opts.delimiters.emplace_back(irs::ViewCast<irs::byte_type>(d));
    });
    return opts;
  }

  irs::analysis::PatternTokenizer::Options BuildPattern() {
    irs::analysis::PatternTokenizer::Options opts;
    opts.pattern =
      OptionsParser::EraseOptionOrDefault<tokenizer_options::kPattern>();
    opts.group = Value<tokenizer_options::kGroup>();
    return opts;
  }

  irs::analysis::SqlTokenizer::Options BuildSql() {
    irs::analysis::SqlTokenizer::Options opts;
    opts.expression =
      OptionsParser::EraseOptionOrDefault<tokenizer_options::kSqlExpression>();
    return opts;
  }

  irs::analysis::PathHierarchyTokenizer::Options BuildPathHierarchy() {
    irs::analysis::PathHierarchyTokenizer::Options opts;
    ResolveStringInto<tokenizer_options::kPathDelimiter>(opts.delimiter);
    // `replacement` defaults to the delimiter (separators kept verbatim); the
    // option's own default is empty, so it only overrides when given.
    opts.replacement = opts.delimiter;
    ResolveStringInto<tokenizer_options::kPathReplacement>(opts.replacement);
    opts.reverse = Value<tokenizer_options::kReverse>();
    opts.skip = static_cast<size_t>(Value<tokenizer_options::kSkip>());
    return opts;
  }

  irs::analysis::NGramTokenizer::Options BuildNGram() {
    using IT = irs::analysis::NGramTokenizer::InputType;
    using NM = irs::analysis::NGramTokenizer::NGramMode;
    irs::analysis::NGramTokenizer::Options opts;
    opts.min_gram = static_cast<size_t>(Value<tokenizer_options::kMinGram>());
    opts.max_gram = static_cast<size_t>(Value<tokenizer_options::kMaxGram>());
    opts.preserve_original = Value<tokenizer_options::kPreserveOriginal>();
    opts.stream_bytes_type = ResolveEnum<tokenizer_options::kInputType, IT>();
    ResolveStringInto<tokenizer_options::kStartMarker>(opts.start_marker);
    ResolveStringInto<tokenizer_options::kEndMarker>(opts.end_marker);
    opts.ngram_mode = ResolveEnum<tokenizer_options::kMode, NM>();
    return opts;
  }

  irs::analysis::SparseNGramTokenizer::Options BuildSparseNGram() {
    irs::analysis::SparseNGramTokenizer::Options opts;
    opts.max_ngram_length = Value<tokenizer_options::kMaxNGramLength>();
    opts.covering = Value<tokenizer_options::kCovering>();
    opts.min_ngram_length =
      static_cast<size_t>(Value<tokenizer_options::kMinNGramLength>());
    opts.min_cutoff_length =
      static_cast<size_t>(Value<tokenizer_options::kMinCutoffLength>());
    if (opts.max_ngram_length < opts.min_ngram_length) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("\"max_ngram_length\" must be >= \"min_ngram_length\""));
    }
    if (opts.min_cutoff_length != 0 &&
        (opts.min_cutoff_length < opts.min_ngram_length ||
         opts.min_cutoff_length > opts.max_ngram_length)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("\"min_cutoff_length\" must be between "
                              "\"min_ngram_length\" and \"max_ngram_length\""));
    }
    return opts;
  }

  irs::analysis::TextTokenizer::Options BuildText() {
    using Opts = irs::analysis::TextTokenizer::Options;
    Opts opts;
    if (OptionsParser::HasOption(tokenizer_options::kBreak)) {
      auto raw =
        OptionsParser::EraseOptionOrDefault<tokenizer_options::kBreak>();
      const auto accept =
        magic_enum::enum_cast<Opts::Accept>(raw, magic_enum::case_insensitive);
      const auto separate = magic_enum::enum_cast<Opts::Separate>(
        raw, magic_enum::case_insensitive);
      if (accept) {
        opts.accept = *accept;
      } else if (separate && *separate != Opts::Separate::Word &&
                 *separate != Opts::Separate::None) {
        opts.separate = *separate;
        opts.accept = *separate == Opts::Separate::Grapheme
                        ? Opts::Accept::Graphic
                        : Opts::Accept::Any;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("invalid value in \"break\" parameter"),
                        ERR_HINT(tokenizer_options::kBreak.description));
      }
    } else {
      opts.accept = Opts::Accept::AlphaNumeric;
    }

    opts.convert = ResolveEnum<tokenizer_options::kCase, irs::Case>();
    return opts;
  }

  irs::analysis::IcuTextTokenizer::Options BuildIcuText() {
    using Opts = irs::analysis::IcuTextTokenizer::Options;
    Opts opts;
    opts.locale = ResolveLocale<tokenizer_options::kIcuTextLocale>();
    if (OptionsParser::HasOption(tokenizer_options::kIcuTextBreak)) {
      auto raw =
        OptionsParser::EraseOptionOrDefault<tokenizer_options::kIcuTextBreak>();
      const auto accept =
        magic_enum::enum_cast<Opts::Accept>(raw, magic_enum::case_insensitive);
      const auto separate = magic_enum::enum_cast<Opts::Separate>(
        raw, magic_enum::case_insensitive);
      if (accept) {
        opts.accept = *accept;
      } else if (separate && *separate != Opts::Separate::Word) {
        opts.separate = *separate;
        opts.accept = Opts::Accept::Any;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("invalid value in \"break\" parameter"),
                        ERR_HINT(tokenizer_options::kIcuTextBreak.description));
      }
    } else {
      opts.accept = Opts::Accept::AlphaNumeric;
    }
    return opts;
  }

  irs::analysis::StopwordsTokenizer::Options BuildStopwords() {
    irs::analysis::StopwordsTokenizer::Options opts;
    const bool hex = Value<tokenizer_options::kHex>();
    if (OptionsParser::HasOption(tokenizer_options::kStopwords)) {
      ForEachListItem<tokenizer_options::kStopwords>([&](std::string_view w) {
        if (!hex) {
          opts.mask.emplace_back(w);
          return;
        }
        std::string decoded;
        if (!absl::HexStringToBytes(w, &decoded)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("invalid hex stopword"));
        }
        opts.mask.emplace_back(std::move(decoded));
      });
    }
    ResolveStringInto<tokenizer_options::kStopwordsPath>(opts.stopwords_path);
    return opts;
  }

  irs::analysis::SplitByNonAlphaTokenizer::Options BuildSplitByNonAlpha() {
    irs::analysis::SplitByNonAlphaTokenizer::Options opts;
    opts.case_convert = ResolveEnum<tokenizer_options::kCase, irs::Case>();
    opts.chars =
      ResolveEnum<tokenizer_options::kNonAlphaBreak,
                  irs::analysis::SplitByNonAlphaTokenizer::Options::Chars>();
    return opts;
  }

  irs::analysis::HtmlStripTokenizer::Options BuildHtmlStrip() {
    irs::analysis::HtmlStripTokenizer::Options opts;
    opts.join_inline_tags = Value<tokenizer_options::kJoinInlineTags>();
    return opts;
  }

  irs::analysis::FilterTokensTokenizer::Options BuildFilterTokens() {
    irs::analysis::FilterTokensTokenizer::Options opts;
    opts.predicate = Value<tokenizer_options::kPredicate>();
    opts.min_length =
      static_cast<size_t>(Value<tokenizer_options::kMinLength>());
    opts.max_length =
      static_cast<size_t>(Value<tokenizer_options::kMaxLength>());
    if (opts.max_length != 0 && opts.max_length < opts.min_length) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("\"max_length\" must be >= \"min_length\""));
    }
    return opts;
  }

  irs::analysis::ClassificationTokenizer::Options BuildClassification() {
    irs::analysis::ClassificationTokenizer::Options opts;
    ResolveStringInto<tokenizer_options::kModelLocation>(opts.model_location);
    opts.threshold = Value<tokenizer_options::kThreshold>();
    opts.top_k = Value<tokenizer_options::kTopK>();
    return opts;
  }

  irs::analysis::NearestNeighborsTokenizer::Options BuildNearestNeighbors() {
    irs::analysis::NearestNeighborsTokenizer::Options opts;
    ResolveStringInto<tokenizer_options::kModelLocation>(opts.model_location);
    opts.top_k = Value<tokenizer_options::kTopK>();
    return opts;
  }

  irs::analysis::SolrSynonymsTokenizer::Options BuildSolrSynonyms() {
    irs::analysis::SolrSynonymsTokenizer::Options opts;
    opts.synonyms_text =
      OptionsParser::EraseOptionOrDefault<tokenizer_options::kSolrSynonyms>();
    return opts;
  }

  irs::analysis::WordnetSynonymsTokenizer::Options BuildWordnetSynonyms() {
    irs::analysis::WordnetSynonymsTokenizer::Options opts;
    opts.synonyms_text = OptionsParser::EraseOptionOrDefault<
      tokenizer_options::kWordnetSynonyms>();
    return opts;
  }

  void ResolveGeoS2(irs::geo::GeoOptions& opts) {
    opts.max_cells = Value<tokenizer_options::kGeoMaxCells>();
    opts.min_level = Value<tokenizer_options::kGeoMinLevel>();
    opts.max_level = Value<tokenizer_options::kGeoMaxLevel>();
    opts.level_mod =
      static_cast<int8_t>(Value<tokenizer_options::kGeoLevelMod>());
    opts.optimize_for_space = Value<tokenizer_options::kGeoOptimizeForSpace>();
  }

  irs::analysis::GeoPointTokenizer::Options BuildGeoPoint() {
    irs::analysis::GeoPointTokenizer::Options opts;
    bool lat_set = false;
    bool lng_set = false;
    if (OptionsParser::HasOption(tokenizer_options::kGeoLatitude)) {
      opts.latitude = PathSegments<tokenizer_options::kGeoLatitude>();
      lat_set = !opts.latitude.empty();
    }
    if (OptionsParser::HasOption(tokenizer_options::kGeoLongitude)) {
      opts.longitude = PathSegments<tokenizer_options::kGeoLongitude>();
      lng_set = !opts.longitude.empty();
    }
    if (lat_set != lng_set) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("'latitude' and 'longitude' must be both set or both "
                "left empty for the geopoint tokenizer"));
    }
    ResolveGeoS2(opts.options);
    return opts;
  }

  irs::analysis::GeoJsonTokenizer::Options BuildGeoJson() {
    using GJ = irs::analysis::GeoJsonTokenizer;
    irs::analysis::GeoJsonTokenizer::Options opts;
    opts.type = ResolveEnum<tokenizer_options::kGeoJsonType, GJ::Type>();
    opts.coding = ResolveEnum<tokenizer_options::kGeoJsonCoding, GJ::Coding>();
    ResolveGeoS2(opts.options);
    return opts;
  }

  template<typename Opts>
  Opts BuildComposite() {
    return Opts{.children = TakeChildren()};
  }

  std::unique_ptr<irs::analysis::TokenizerOptions> TakeBaseAnalyzer() {
    auto children = TakeChildren();
    SDB_ASSERT(children.size() == 1);
    return std::move(children.front());
  }

  irs::analysis::WildcardTokenizer::Options BuildWildcard() {
    irs::analysis::WildcardTokenizer::Options opts;
    opts.base_analyzer = TakeBaseAnalyzer();
    opts.ngram_size =
      static_cast<size_t>(Value<tokenizer_options::kNGramSize>());
    return opts;
  }

  irs::analysis::ShingleTokenizer::Options BuildShingle() {
    irs::analysis::ShingleTokenizer::Options opts;
    opts.base_analyzer = TakeBaseAnalyzer();
    opts.min_shingle_size =
      static_cast<uint32_t>(Value<tokenizer_options::kMinShingleSize>());
    opts.max_shingle_size =
      static_cast<uint32_t>(Value<tokenizer_options::kMaxShingleSize>());
    if (opts.max_shingle_size < opts.min_shingle_size) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("\"max_gram\" must be >= \"min_gram\""));
    }
    opts.output_unigrams = Value<tokenizer_options::kOutputUnigrams>();
    opts.fallback_unigrams =
      Value<tokenizer_options::kOutputUnigramsIfNoShingles>();
    if (OptionsParser::HasOption(tokenizer_options::kFrequentWords)) {
      ForEachListItem<tokenizer_options::kFrequentWords>(
        [&](std::string_view w) {
          opts.frequent_words.emplace_back(
            reinterpret_cast<const irs::byte_type*>(w.data()), w.size());
        });
    }
    if (OptionsParser::HasOption(tokenizer_options::kTokenSeparator)) {
      const auto raw = OptionsParser::EraseOptionOrDefault<
        tokenizer_options::kTokenSeparator>();
      opts.token_separator.assign(
        reinterpret_cast<const irs::byte_type*>(raw.data()), raw.size());
    }
    return opts;
  }

  template<auto Builder>
  static void Build(CreateTSDictionaryOptions& self,
                    irs::analysis::TokenizerOptions& cfg) {
    cfg.config = (self.*Builder)();
  }

  void Dispatch(std::string_view type, irs::analysis::TokenizerOptions& out) {
    using namespace irs::analysis;
    using Self = CreateTSDictionaryOptions;
    using Builder = void (*)(Self&, TokenizerOptions&);
    static const irs::containers::FlatHashMap<std::string_view, Builder>
      kBuilders{
        {NGramTokenizer::type_name(), &Build<&Self::BuildNGram>},
        {SparseNGramTokenizer::type_name(), &Build<&Self::BuildSparseNGram>},
        {NearestNeighborsTokenizer::type_name(),
         &Build<&Self::BuildNearestNeighbors>},
        {StemmingTokenizer::type_name(), &Build<&Self::BuildStem>},
        {StopwordsTokenizer::type_name(), &Build<&Self::BuildStopwords>},
        {ClassificationTokenizer::type_name(),
         &Build<&Self::BuildClassification>},
        {CollationTokenizer::type_name(), &Build<&Self::BuildCollation>},
        {SplitByNonAlphaTokenizer::type_name(),
         &Build<&Self::BuildSplitByNonAlpha>},
        {DelimitedTokenizer::type_name(), &Build<&Self::BuildDelimiter>},
        {MultiDelimitedTokenizer::type_name(),
         &Build<&Self::BuildMultiDelimiter>},
        {WildcardTokenizer::type_name(), &Build<&Self::BuildWildcard>},
        {NormalizingTokenizer::type_name(), &Build<&Self::BuildNormalizing>},
        {TextTokenizer::type_name(), &Build<&Self::BuildText>},
        {IcuTextTokenizer::type_name(), &Build<&Self::BuildIcuText>},
        {PipelineTokenizer::type_name(),
         &Build<&Self::BuildComposite<PipelineTokenizer::Options>>},
        {PatternTokenizer::type_name(), &Build<&Self::BuildPattern>},
        {SqlTokenizer::type_name(), &Build<&Self::BuildSql>},
        {ShingleTokenizer::type_name(), &Build<&Self::BuildShingle>},
        {PathHierarchyTokenizer::type_name(),
         &Build<&Self::BuildPathHierarchy>},
        {UnionTokenizer::type_name(),
         &Build<&Self::BuildComposite<UnionTokenizer::Options>>},
        {GeoPointTokenizer::type_name(), &Build<&Self::BuildGeoPoint>},
        {GeoJsonTokenizer::type_name(), &Build<&Self::BuildGeoJson>},
        {irs::KeywordTokenizer::type_name(), &Build<&Self::BuildKeyword>},
        {SolrSynonymsTokenizer::type_name(), &Build<&Self::BuildSolrSynonyms>},
        {WordnetSynonymsTokenizer::type_name(),
         &Build<&Self::BuildWordnetSynonyms>},
        {HtmlStripTokenizer::type_name(), &Build<&Self::BuildHtmlStrip>},
        {FilterTokensTokenizer::type_name(), &Build<&Self::BuildFilterTokens>},
      };
    const auto it = kBuilders.find(type);
    SDB_ASSERT(it != kBuilders.end());
    it->second(*this, out);
  }

  irs::analysis::TokenizerOptions _config;
  TokenizerOptionsList _children;
};

// The WITH clause carries the feature flags and nothing else.
class FeatureOptions : public OptionsParser {
 public:
  explicit FeatureOptions(const catalog::Options& with)
    : OptionsParser{MakeOptions(with),
                    kTSDictionaryGroup,
                    {.operation = kCreateOperation}} {
    ParseOptions([&] {
      VisitValues<tokenizer_options::kFeaturesOptions>(
        [&]<const OptionInfo & Feature> {
          if (EraseOptionOrDefault<Feature>()) {
            const bool added = _features.Add(Feature.name);
            SDB_ASSERT(added);
          }
        });
    });
  }

  search::Features Take(std::string_view type) && {
    _features.Validate(type);
    return std::move(_features);
  }

 private:
  search::Features _features;
};

search::Features ParseFeatures(const catalog::Options& with,
                               std::string_view type) {
  return std::move(FeatureOptions{with}).Take(type);
}

std::vector<std::string> Parameters(const OptionGroup& group) {
  std::vector<std::string> params;
  for (const auto& info : group.FlatOptions()) {
    if (info.type == OptionInfo::Type::Lambda) {
      params.emplace_back("lambda x: <predicate>");
      continue;
    }
    if (info.IsRequired()) {
      params.emplace_back(info.name);
      continue;
    }
    params.push_back(absl::StrCat(
      info.name, " := ", connector::DefaultValue(info).ToSQLString()));
  }
  return params;
}

std::string Signature(const OptionGroup& group) {
  auto params = Parameters(group);
  if (group.kind == TemplateKind::Wrapper) {
    params.insert(params.begin(), "<analyzer>");
  }
  const auto name = ConstructorName(group);
  return absl::StrCat(name, "(", absl::StrJoin(params, ", "), ")");
}

std::string FunctionSignature(const OptionGroup& group) {
  auto params = Parameters(group);
  const auto lambda = absl::c_find(params, "lambda x: <predicate>");
  if (lambda == params.end()) {
    params.insert(params.begin(), "value");
    return absl::StrCat(group.function, "(", absl::StrJoin(params, ", "), ")");
  }
  params.erase(lambda);
  params.insert(params.begin(), "value");
  return absl::StrCat(group.function, "(", absl::StrJoin(params, ", "), ") or ",
                      group.function, "(value, lambda x: <predicate>)");
}

void AppendDescriptions(std::string& out, std::span<const OptionInfo> options) {
  size_t width = 0;
  for (const auto& info : options) {
    width = std::max(width, info.name.size());
  }
  for (const auto& info : options) {
    absl::StrAppend(&out, "  ", info.name,
                    std::string(width - info.name.size() + 2, ' '),
                    info.description, "\n");
  }
}

std::string FormatTSDictionaryHelp() {
  std::string out;
  absl::StrAppend(&out,
                  "CREATE TEXT SEARCH DICTIONARY <name> AS <analyzer> "
                  "[WITH (frequency, position, norm, offset)]\n",
                  "<analyzer> := <template>(<arguments>) | <analyzer> | "
                  "<analyzer> | [<analyzer>, ...] | <function>(<arguments>) | "
                  "(lambda <x>: <expression>) | <dictionary name>\n\n");
  for (const auto& group : tokenizer_options::kTokenizerSubgroups) {
    if (!IsUserTemplate(group)) {
      continue;
    }
    if (group.name == tokenizer_options::kPipelineGroup.name) {
      absl::StrAppend(&out, "<analyzer> | <analyzer>\n",
                      "  chain: each stage re-analyzes the tokens of the "
                      "previous one\n\n");
      continue;
    }
    if (group.name == tokenizer_options::kUnionGroup.name) {
      absl::StrAppend(&out, "[<analyzer>, <analyzer>, ...]\n",
                      "  union: every branch analyzes the same input, the "
                      "tokens are merged\n\n");
      continue;
    }
    absl::StrAppend(&out, Signature(group), "\n");
    if (!group.function.empty()) {
      absl::StrAppend(&out, "  as a function: ", FunctionSignature(group),
                      "\n");
    }
    AppendDescriptions(out, group.FlatOptions());
    absl::StrAppend(&out, "\n");
  }
  absl::StrAppend(&out, "<function>(<arguments>)\n",
                  "  an SQL stage: the value is passed as the first "
                  "argument, so lower() folds case and string_split(',') "
                  "fans a value out into tokens\n\n");
  absl::StrAppend(&out, "(lambda <parameter>: <expression>)\n",
                  "  a lambda stage, for an expression the value does not "
                  "lead, as in (lambda x: x || '!')\n\n");
  absl::StrAppend(&out, "<dictionary name>\n",
                  "  a stored dictionary as a stage: its analyzer is copied "
                  "as it stands when the new dictionary is created\n\n");
  absl::StrAppend(&out, "WITH (frequency, position, norm, offset)\n");
  AppendDescriptions(out, tokenizer_options::kFeaturesOptions);
  return out;
}

void CheckWithClause(const catalog::Options& with) {
  if (with.contains("help")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("\n", FormatTSDictionaryHelp()));
  }
  for (const auto& [name, _] : with) {
    if (name == tokenizer_options::kTemplate.name) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("option \"template\" is set by the expression"));
    }
    const bool feature =
      absl::c_any_of(tokenizer_options::kFeaturesOptions,
                     [&](const OptionInfo& info) { return info.name == name; });
    if (!feature) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("option \"", name, "\" is not applicable after AS"),
        ERR_HINT("Set analyzer options in the expression; WITH (...) takes "
                 "the feature flags frequency, position, norm and offset"));
    }
  }
}

irs::analysis::BoundTokenizerOptions BindAnyInput(
  duckdb::ClientContext& context, const irs::analysis::TokenizerOptions& cfg) {
  std::exception_ptr text_refusal;
  for (const auto& input : {duckdb::LogicalType{duckdb::LogicalType::VARCHAR},
                            duckdb::LogicalType{duckdb::LogicalType::BLOB},
                            duckdb::LogicalType::GEOMETRY()}) {
    try {
      return connector::BindOptions(context, irs::analysis::Clone(cfg), input);
    } catch (const irs::SqlException&) {
      if (!text_refusal) {
        text_refusal = std::current_exception();
      }
    }
  }
  std::rethrow_exception(text_refusal);
}

}  // namespace

irs::analysis::TokenizerOptions BuildStage(std::string_view type,
                                           Options options,
                                           TokenizerOptionsList children,
                                           std::string_view operation) {
  return std::move(CreateTSDictionaryOptions{type, std::move(options),
                                             std::move(children), operation})
    .Result();
}

Stopwords StopwordsOf(const duckdb::Value& words, const duckdb::Value& path,
                      const duckdb::Value& hex) {
  std::vector<std::string> all;
  ForEachWord(words, [&](std::string_view word) { all.emplace_back(word); });
  std::vector<std::string> of_file;
  irs::analysis::dict::ForEachStopword(
    duckdb::StringValue::Get(path),
    [&](std::string_view word) { of_file.emplace_back(word); });
  absl::c_sort(of_file);
  of_file.erase(std::ranges::unique(of_file).begin(), of_file.end());
  const bool encoded = !hex.IsNull() && hex.GetValue<bool>();
  const bool encode =
    encoded || !absl::c_all_of(of_file, [](const std::string& word) {
      return irs::utf8_utils::IsValid(word.data(), word.size());
    });
  if (encode && !encoded) {
    for (auto& word : all) {
      word = absl::BytesToHexString(word);
    }
  }
  std::vector<duckdb::Value> values;
  values.reserve(all.size() + of_file.size());
  for (auto& word : all) {
    values.emplace_back(std::move(word));
  }
  for (auto& word : of_file) {
    values.emplace_back(encode ? absl::BytesToHexString(word)
                               : std::move(word));
  }
  return {
    .list =
      duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, std::move(values)),
    .hex = encode,
  };
}

std::shared_ptr<irs::analysis::TokenizerPool> Dictionary::Bind(
  duckdb::ClientContext& context, const catalog::Object& dictionary,
  const duckdb::LogicalType& input) {
  {
    const absl::ReaderMutexLock lock{&_mutex};
    if (const auto it = _by_input.find(input.id()); it != _by_input.end()) {
      return it->second;
    }
  }
  auto pool = search::PoolOf(
    connector::BindOptions(context, OptionsOf(context, dictionary), input));
  const absl::MutexLock lock{&_mutex};
  return _by_input.try_emplace(input.id(), std::move(pool)).first->second;
}

std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  duckdb::ClientContext& context, const catalog::Object& dictionary,
  const duckdb::LogicalType& input) {
  return dictionary.RunningAs<Dictionary>().Bind(context, dictionary, input);
}

irs::analysis::TokenizerOptions OptionsOf(duckdb::ClientContext& context,
                                          const catalog::Object& dictionary) {
  const auto session = duckdb::Binder::CreateBinder(context);
  const auto binder = connector::StoredBinder(*session);
  return connector::CompileStages(
           *binder,
           duckdb::Parser::GetBuiltinParser().ParseSingleExpression(
             connector::StagesOf(*binder, dictionary)),
           absl::StrCat("text search dictionary \"", dictionary.header.name,
                        "\""))
    .options;
}

search::Features FeaturesOf(const catalog::DictionaryDefinition& dictionary) {
  return static_cast<irs::IndexFeatures>(dictionary.features);
}

catalog::DictionaryDefinition CompileDictionary(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::ParsedExpression> stages,
  const catalog::Options& with) {
  CheckWithClause(with);
  const auto binder = duckdb::Binder::CreateBinder(context);
  auto [cfg, definition] =
    connector::CompileStages(*binder, std::move(stages), kCreateOperation);
  const auto features = ParseFeatures(with, TypeNameOf(cfg));

  const auto bound = BindAnyInput(context, cfg);
  auto test_analyzer = irs::analysis::CreateTokenizer(
    bound, irs::Runtime::Get().SharedObjects());
  SDB_ASSERT(test_analyzer);
  test_analyzer->Bind(context);
  irs::Finally unbind = [&]() noexcept { test_analyzer->Unbind(); };
  const auto traits = irs::analysis::TraitsOf(bound);

  if (features.HasFeatures(irs::IndexFeatures::Offs) && !traits.offsets) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unsupported index features are specified: offset"),
      ERR_HINT("A step of this dictionary produces no text offsets."));
  }

  catalog::DictionaryDefinition result;
  result.stages = connector::ParseStages(*binder, definition);
  result.features = std::to_underlying(features.GetIndexFeatures());
  return result;
}

}  // namespace sdb::pg
