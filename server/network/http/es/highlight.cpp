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

#include "network/http/es/highlight.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <cmath>
#include <iresearch/utils/utf8_character_utils.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <optional>
#include <span>

#include "iresearch/icu/text/text_break_iterator.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "network/http/es/json_value.hpp"

namespace sdb::network::http::es {
namespace {

using duckdb::text::BreakIterator;
using duckdb::text::BreakKind;
using duckdb::text::BreakUnits;

int64_t ReadCount(JsonValue value, std::string_view what) {
  if (Type(value, what) != simdjson::ondemand::json_type::string) {
    return Int(value, what);
  }
  int32_t count = 0;
  if (const auto text = String(value, what); !absl::SimpleAtoi(text, &count)) {
    Fail(absl::StrCat("For input string: \"", text, "\""),
         "number_format_exception");
  }
  return count;
}

// The first of a tag or a list of them.
std::string ReadTag(JsonValue value, std::string_view what) {
  std::optional<std::string> tag;
  if (Type(value, what) == simdjson::ondemand::json_type::string) {
    tag = String(value, what);
  } else {
    ForEachElement(value, what, [&](JsonValue each) {
      auto text = Text(each, what);
      if (!tag) {
        tag = std::move(text);
      }
    });
  }
  if (!tag) {
    Fail("pre_tags or post_tags must not be empty");
  }
  return *std::move(tag);
}

std::string ReadRaw(JsonValue value, std::string_view what) {
  std::string_view raw;
  if (value.raw_json().get(raw) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed [", what, "]"));
  }
  return std::string{raw};
}

void ReadType(std::string_view type) {
  if (type == "plain" || type == "fvh") {
    Fail(
      absl::StrCat("the highlighter type [", type, "] is not supported yet"));
  }
  if (type != "unified") {
    Fail(absl::StrCat("unknown highlighter type [", type, "]"));
  }
}

void ReadScanner(std::string_view scanner) {
  if (scanner == "word") {
    Fail("[boundary_scanner] with the value [word] is not supported yet");
  }
  if (scanner != "sentence") {
    Fail(absl::StrCat("Invalid boundary scanner type: ", scanner));
  }
}

// Reads the options that all fields and a single one can have.
void ReadOptions(JsonObject object, std::string_view what,
                 HighlightOptions& out) {
  // What only other highlighters use.
  constexpr std::string_view kUnused[] = {
    "boundary_chars", "boundary_max_scan", "fragment_offset",
    "fragmenter",     "options",           "phrase_limit",
  };
  constexpr std::string_view kOther[] = {
    "boundary_scanner_locale",
    "matched_fields",
    "max_analyzed_offset",
  };
  bool before = false;
  bool after = false;
  for (auto entry : object) {
    const auto key = Key(entry);
    auto value = Value(entry);
    if (key == "fields" && what == "highlight") {
      continue;
    }
    if (key == "pre_tags") {
      out.before = ReadTag(value, key);
      before = true;
    } else if (key == "post_tags") {
      out.after = ReadTag(value, key);
      after = true;
    } else if (key == "tags_schema") {
      const auto schema = String(value, key);
      if (schema != "default" && schema != "styled") {
        Fail(absl::StrCat("Unknown tag schema [", schema, "]"));
      }
      out.before = schema == "styled" ? R"(<em class="hlt1">)" : "<em>";
      out.after = "</em>";
    } else if (key == "fragment_size") {
      out.fragment_size = ReadCount(value, key);
    } else if (key == "number_of_fragments") {
      out.fragments = ReadCount(value, key);
      if (out.fragments < 0) {
        Fail("[number_of_fragments] must not be negative");
      }
    } else if (key == "no_match_size") {
      out.no_match_size = ReadCount(value, key);
    } else if (key == "order") {
      out.by_score = String(value, key) == "score";
    } else if (key == "encoder") {
      out.html = String(value, key) == "html";
    } else if (key == "require_field_match") {
      out.any_field = !Bool(value, key);
    } else if (key == "highlight_query") {
      out.query = ReadRaw(value, key);
    } else if (key == "type") {
      ReadType(String(value, key));
    } else if (key == "boundary_scanner") {
      ReadScanner(absl::AsciiStrToLower(String(value, key)));
    } else if (absl::c_linear_search(kOther, key)) {
      Fail(absl::StrCat("[", what, "] with [", key, "] is not supported yet"));
    } else if (!absl::c_linear_search(kUnused, key)) {
      Fail(absl::StrCat("[", what, "] unknown field [", key, "]"),
           "x_content_parse_exception");
    }
  }
  if (before && !after) {
    Fail("pre_tags are set but post_tags are not set", "parsing_exception");
  }
}

void ReadFields(JsonValue value, const HighlightOptions& common,
                std::vector<HighlightedField>& out) {
  const auto read = [&](JsonValue fields) {
    size_t count = 0;
    for (auto field : Object(fields, "highlight.fields")) {
      auto& added = out.emplace_back(std::string{Key(field)}, common);
      ReadOptions(Object(Value(field), added.name), "highlight_field",
                  added.options);
      ++count;
    }
    return count;
  };
  const auto type = Type(value, "fields");
  if (type == simdjson::ondemand::json_type::object) {
    read(value);
    return;
  }
  if (type != simdjson::ondemand::json_type::array) {
    Fail("[highlight] fields must be an object or an array",
         "x_content_parse_exception");
  }
  ForEachElement(value, "highlight.fields", [&](JsonValue each) {
    if (Type(each, "fields") != simdjson::ondemand::json_type::object ||
        read(each) != 1) {
      Fail(
        "[fields] can be a single object with any number of fields or an array "
        "where each entry is an object with a single field",
        "x_content_parse_exception");
    }
  });
}

struct Match {
  size_t begin;
  size_t end;
};

struct Fragment {
  size_t begin;
  size_t end;
  std::span<const Match> matches;
  double score = 0;
};

size_t Units(char c) {
  return irs::utf8_utils::IsContinuation(static_cast<uint8_t>(c)) ? 0
         : static_cast<uint8_t>(c) >= 0xF0                        ? 2
                                                                  : 1;
}

size_t Units(std::string_view text) {
  size_t units = 0;
  for (const auto c : text) {
    units += Units(c);
  }
  return units;
}

// The place so many units behind another, or the end.
size_t Forward(std::string_view text, size_t at, size_t units) {
  while (at < text.size()) {
    if (const auto next = Units(text[at]); next > units) {
      break;
    } else {
      units -= next;
    }
    ++at;
  }
  return at;
}

size_t Backward(std::string_view text, size_t at, size_t units) {
  while (at > 0 && units > 0) {
    units -= std::min(units, Units(text[--at]));
  }
  return at;
}

std::vector<Match> ReadMatches(std::string_view text) {
  std::vector<Match> out;
  if (text.size() <= 2) {
    return out;
  }
  size_t begin = 0;
  bool open = false;
  for (const std::string_view part :
       absl::StrSplit(text.substr(1, text.size() - 2), ',')) {
    size_t at = 0;
    SDB_ENSURE(absl::SimpleAtoi(part, &at), "an offset is a number");
    if (open) {
      out.push_back({begin, at});
    }
    begin = at;
    open = !open;
  }
  return out;
}

std::vector<size_t> Sentences(std::string_view text) {
  BreakIterator sentences{BreakKind::SENTENCE, duckdb::text::Locale{},
                          BreakUnits::UTF8};
  sentences.SetText(text.data(), text.size());
  std::vector<size_t> out{0};
  for (auto at = sentences.Next(); at != BreakIterator::DONE;
       at = sentences.Next()) {
    out.push_back(static_cast<size_t>(at));
  }
  return out;
}

// The boundaries of words behind a place that is one.
class Words {
 public:
  explicit Words(std::string_view text) : _text{text} {}

  void StartAt(size_t place) {
    _start = place;
    _words.SetText(_text.data() + place, _text.size() - place);
  }

  // The last one before the place.
  size_t Before(size_t place) {
    const auto at = _words.Preceding(place - _start);
    return at == BreakIterator::DONE ? _start
                                     : _start + static_cast<size_t>(at);
  }

  // The first one behind the place.
  size_t After(size_t place) {
    if (place >= _text.size()) {
      return _text.size();
    }
    Before(place + 1);
    while (true) {
      const auto at = _words.Next();
      if (at == BreakIterator::DONE) {
        return _text.size();
      }
      if (const auto found = _start + static_cast<size_t>(at); found > place) {
        return found;
      }
    }
  }

 private:
  std::string_view _text;
  size_t _start = 0;
  BreakIterator _words{BreakKind::WORD, duckdb::text::Locale{},
                       BreakUnits::UTF8};
};

// A fragment is the sentences around a match that fit into the size. A longer
// sentence is cut at words, with the match in the middle.
std::vector<Fragment> Cut(std::string_view text, std::span<const Match> matches,
                          int64_t fragment_size) {
  const auto size = static_cast<size_t>(std::max<int64_t>(fragment_size, 0));
  const auto sentences = Sentences(text);
  Words words{text};
  std::vector<Fragment> out;
  size_t window = 0;
  for (size_t i = 0; i < matches.size(); ++i) {
    const auto& match = matches[i];
    if (!out.empty() && match.begin < out.back().end) {
      auto& last = out.back().matches;
      last = matches.subspan(last.data() - matches.data(), last.size() + 1);
      continue;
    }
    size_t begin = 0;
    if (window > match.begin) {
      begin = out.back().end;
    } else {
      auto next = absl::c_upper_bound(sentences, match.begin);
      begin = std::max(*std::prev(next), out.empty() ? 0 : out.back().end);
      window = next == sentences.end() ? text.size() : *next++;
      auto units = Units(text.substr(begin, window - begin));
      for (; next != sentences.end(); ++next) {
        units += Units(text.substr(window, *next - window));
        if (units > size) {
          break;
        }
        window = *next;
      }
    }
    size_t end = window;
    if (size > 0 && Forward(text, begin, size) < end) {
      const auto length =
        Units(text.substr(match.begin, match.end - match.begin));
      const auto middle = Forward(text, match.begin, length / 2);
      words.StartAt(begin);
      auto left = Units(text.substr(begin, middle - begin));
      if (left > size) {
        begin = words.Before(Backward(text, middle, size));
        left = Units(text.substr(begin, middle - begin));
      }
      const auto rest = Forward(text, middle, size - std::min(size, left));
      if (rest < window) {
        end = std::min(window, words.After(rest));
      }
    }
    out.push_back({begin, std::max(end, match.end), matches.subspan(i, 1)});
  }
  return out;
}

std::u32string Folded(std::string_view text) {
  std::u32string out;
  const auto* const bytes = reinterpret_cast<const uint8_t*>(text.data());
  for (size_t at = 0; at < text.size();) {
    out += static_cast<char32_t>(irs::utf8_utils::CharToLowerSimple(
      irs::utf8_utils::DecodeReplacing(bytes, text.size(), at)));
  }
  return out;
}

// As Elasticsearch ranks passages: by how many of the words they have, and the
// start of a text counts more.
double ScoreOf(const Fragment& fragment, size_t start, std::string_view text) {
  constexpr double kPivot = 87;
  std::vector<std::u32string> found;
  found.reserve(fragment.matches.size());
  for (const auto& match : fragment.matches) {
    found.push_back(Folded(text.substr(match.begin, match.end - match.begin)));
  }
  absl::c_sort(found);
  const auto length = static_cast<double>(
    Units(text.substr(fragment.begin, fragment.end - fragment.begin)));
  const double norm = 1.2 * (0.25 + 0.75 * length / kPivot);
  double score = 0;
  for (auto it = found.begin(); it != found.end();) {
    const auto next = std::upper_bound(it, found.end(), *it);
    const auto count = static_cast<double>(next - it);
    score += count / (count + norm);
    it = next;
  }
  return score * (1 + 1 / std::log(kPivot + static_cast<double>(start)));
}

void KeepBest(std::string_view text, const HighlightOptions& options,
              std::vector<Fragment>& fragments) {
  const auto most = static_cast<size_t>(options.fragments);
  if (fragments.size() <= most && !options.by_score) {
    return;
  }
  size_t at = 0;
  size_t units = 0;
  for (auto& fragment : fragments) {
    units += Units(text.substr(at, fragment.begin - at));
    at = fragment.begin;
    fragment.score = ScoreOf(fragment, units, text);
  }
  absl::c_sort(fragments, [](const Fragment& l, const Fragment& r) {
    return l.score != r.score ? l.score > r.score : l.begin > r.begin;
  });
  if (fragments.size() > most) {
    fragments.erase(fragments.begin() + most, fragments.end());
  }
  if (!options.by_score) {
    absl::c_sort(fragments, [](const Fragment& l, const Fragment& r) {
      return l.begin < r.begin;
    });
  }
}

void AppendText(std::string_view text, bool html, std::string& out) {
  if (!html) {
    out += text;
    return;
  }
  for (const auto c : text) {
    switch (c) {
      case '&':
        out += "&amp;";
        break;
      case '<':
        out += "&lt;";
        break;
      case '>':
        out += "&gt;";
        break;
      case '"':
        out += "&quot;";
        break;
      case '\'':
        out += "&#x27;";
        break;
      case '/':
        out += "&#x2F;";
        break;
      default:
        out += c;
    }
  }
}

std::string Mark(std::string_view text, const Fragment& fragment,
                 const HighlightOptions& options) {
  std::string out;
  auto at = fragment.begin;
  for (auto it = fragment.matches.begin(); it != fragment.matches.end();) {
    const auto begin = std::max(at, it->begin);
    auto end = it->end;
    while (++it != fragment.matches.end() && it->begin < end) {
      end = std::max(end, it->end);
    }
    end = std::min(end, fragment.end);
    AppendText(text.substr(at, begin - at), options.html, out);
    out += options.before;
    AppendText(text.substr(begin, end - begin), options.html, out);
    out += options.after;
    at = end;
  }
  if (at < fragment.end) {
    AppendText(text.substr(at, fragment.end - at), options.html, out);
  }
  return out;
}

}  // namespace

std::vector<HighlightedField> ReadHighlight(std::string_view json) {
  HighlightOptions common;
  ReadBody(json, [&](JsonObject& object) {
    ReadOptions(object, "highlight", common);
  });
  std::vector<HighlightedField> out;
  ReadBody(json, [&](JsonObject& object) {
    for (auto entry : object) {
      if (Key(entry) == "fields") {
        ReadFields(Value(entry), common, out);
      }
    }
  });
  return out;
}

bool AppendHighlight(const Highlight& highlight, std::string_view value,
                     std::string_view matches, utils::JsonBuilder& sb) {
  const auto& options = highlight.options;
  if (highlight.analyzed && value.size() > kMaxHighlighted) {
    if (const auto length = Units(value); length > kMaxHighlighted) {
      Fail(absl::StrCat("The length [", length, "] of field [", highlight.name,
                        "] exceeds the limit of [", kMaxHighlighted,
                        "] characters for a highlight"));
    }
  }
  const bool whole = options.fragments == 0;
  const auto found = ReadMatches(matches);
  std::vector<Fragment> fragments;
  if (found.empty()) {
    if (options.no_match_size <= 0 || value.empty()) {
      return false;
    }
    Words words{value};
    words.StartAt(0);
    fragments.push_back(
      {0, words.After(Forward(value, 0, options.no_match_size)), {}});
  } else if (whole ||
             (found.front().begin == 0 && found.front().end == value.size())) {
    fragments.push_back({0, value.size(), found});
  } else {
    fragments = Cut(value, found, options.fragment_size);
    KeepBest(value, options, fragments);
  }
  sb.AppendQuoted(highlight.name);
  sb.AppendRaw(":[");
  for (const auto& fragment : fragments) {
    if (&fragment != &fragments.front()) {
      sb.Comma();
    }
    const auto text = Mark(value, fragment, options);
    sb.AppendQuoted(whole ? std::string_view{text}
                          : absl::StripAsciiWhitespace(text));
  }
  sb.EndArray();
  return true;
}

}  // namespace sdb::network::http::es
