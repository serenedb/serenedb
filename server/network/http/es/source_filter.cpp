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

#include "network/http/es/source_filter.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <optional>

namespace sdb::network::http::es {
namespace {

using JsonType = simdjson::ondemand::json_type;

// Elasticsearch's limit on the nesting of a document.
constexpr size_t kMaxDepth = 1000;

[[noreturn]] IRS_NO_INLINE void ThrowMalformed(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("malformed [", what, "]"));
}

template<typename T>
T Get(simdjson::simdjson_result<T> result, std::string_view what) {
  T value;
  if (std::move(result).get(value) != simdjson::SUCCESS) {
    ThrowMalformed(what);
  }
  return value;
}

struct PathNames {
  std::string_view rest;
  bool more = true;

  std::string_view Next() {
    const auto dot = rest.find('.');
    const auto name = rest.substr(0, dot);
    more = dot != std::string_view::npos;
    rest.remove_prefix(more ? dot + 1 : rest.size());
    return name;
  }
};

bool Covers(std::string_view pattern, std::string_view path) {
  PathNames wanted{pattern};
  PathNames names{path};
  std::optional<PathNames> after_star;
  PathNames resume;
  while (wanted.more) {
    if (!names.more) {
      return false;
    }
    const auto want = wanted.Next();
    const auto name = names.Next();
    if (want == "**") {
      after_star = wanted;
      resume = names;
    } else if (!MatchesWildcard(name, want)) {
      if (!after_star || !resume.more) {
        return false;
      }
      resume.Next();
      names = resume;
      wanted = *after_star;
    }
  }
  return true;
}

bool MatchesBelow(std::string_view path,
                  std::span<const std::string> patterns) {
  return absl::c_any_of(patterns, [&](std::string_view pattern) {
    const auto star = pattern.find('*');
    if (star != std::string_view::npos && star <= path.size()) {
      return path.starts_with(pattern.substr(0, star));
    }
    return pattern.size() > path.size() && pattern[path.size()] == '.' &&
           pattern.starts_with(path);
  });
}

std::vector<std::string> WithBelow(std::span<const std::string> paths) {
  std::vector<std::string> patterns;
  patterns.reserve(paths.size() * 2);
  for (const auto& path : paths) {
    patterns.push_back(path);
    patterns.push_back(absl::StrCat(path, ".*"));
  }
  return patterns;
}

}  // namespace

std::vector<std::string> ReadPaths(simdjson::ondemand::value value,
                                   std::string_view what) {
  std::vector<std::string> paths;
  if (Get(value.type(), what) == JsonType::string) {
    paths.emplace_back(Get(value.get_string(), what));
    return paths;
  }
  for (auto path : Get(value.get_array(), what)) {
    paths.emplace_back(Get(path.get_string(), what));
  }
  return paths;
}

std::vector<std::string> SplitPaths(std::string_view text) {
  std::vector<std::string> paths;
  for (const auto path : absl::StrSplit(text, ',', absl::SkipWhitespace())) {
    paths.emplace_back(absl::StripAsciiWhitespace(path));
  }
  return paths;
}

bool MatchesWildcard(std::string_view text, std::string_view pattern) {
  size_t t = 0;
  size_t p = 0;
  size_t star = std::string_view::npos;
  size_t resume = 0;
  while (t < text.size()) {
    if (p < pattern.size() && pattern[p] == '*') {
      star = p++;
      resume = t;
    } else if (p < pattern.size() && pattern[p] == text[t]) {
      ++p;
      ++t;
    } else if (star != std::string_view::npos) {
      p = star + 1;
      t = ++resume;
    } else {
      return false;
    }
  }
  return pattern.find_first_not_of('*', p) == std::string_view::npos;
}

void ReadSourceFilter(simdjson::ondemand::value value, SourceFilter& out) {
  constexpr std::string_view kWhat = "_source";
  out = {.given = true};
  switch (Get(value.type(), kWhat)) {
    case JsonType::boolean:
      out.fetch = Get(value.get_bool(), kWhat);
      return;
    case JsonType::object:
      for (auto entry : Get(value.get_object(), kWhat)) {
        const auto key = Get(entry.unescaped_key(), kWhat);
        if (key == "includes" || key == "include") {
          out.includes = ReadPaths(Get(entry.value(), kWhat), key);
        } else if (key == "excludes" || key == "exclude") {
          out.excludes = ReadPaths(Get(entry.value(), kWhat), key);
        } else if (key == "exclude_vectors") {
          out.vectors = !Get(Get(entry.value(), kWhat).get_bool(), kWhat);
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("[_source] parameter [", key, "] is not supported yet"));
        }
      }
      return;
    default:
      out.includes = ReadPaths(value, kWhat);
  }
}

void ReadSourceFilter(std::span<const HttpParam> query, SourceFilter& out) {
  if (const auto exclude = FindParam(query, "_source_exclude_vectors");
      !exclude.empty()) {
    if (exclude != "true" && exclude != "false") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Failed to parse value [", exclude,
                              "] as only [true] or [false] are allowed."));
    }
    out.vectors = exclude == "false";
  }
  const auto source = FindParam(query, "_source");
  const auto includes = FindParam(query, "_source_includes");
  const auto excludes = FindParam(query, "_source_excludes");
  if (absl::c_none_of(query, [](const HttpParam& param) {
        return param.name == "_source" || param.name == "_source_includes" ||
               param.name == "_source_excludes";
      })) {
    return;
  }
  const bool flag = source == "true" || source == "false";
  out.given = true;
  out.fetch = source != "false";
  out.includes = SplitPaths(includes.empty() && !flag ? source : includes);
  out.excludes = SplitPaths(excludes);
}

void ApplyStoredFields(std::span<const std::string> names, SourceFilter& out) {
  if (!out.given) {
    out.fetch = absl::c_linear_search(names, "_source");
  }
}

void AppendSourceFilter(const SourceFilter& filter,
                        sdb::utils::JsonBuilder& out) {
  if (!filter.fetch) {
    out.AppendRaw("false");
    return;
  }
  const auto append = [&](std::string_view name,
                          std::span<const std::string> paths) {
    out.AppendQuoted(name);
    out.AppendRaw(":[");
    for (const auto& path : paths) {
      if (&path != paths.data()) {
        out.Comma();
      }
      out.AppendQuoted(std::string_view{path});
    }
    out.AppendRaw("]");
  };
  out.AppendRaw("{");
  append("includes", filter.includes);
  out.Comma();
  append("excludes", filter.excludes);
  if (filter.vectors) {
    out.AppendRaw(R"(,"exclude_vectors":false)");
  }
  out.AppendRaw("}");
}

SourceWriter::SourceWriter(const SourceFilter& filter)
  : _crosses_dots{absl::c_any_of(
      filter.excludes,
      [](const auto& path) { return absl::StrContains(path, '*'); })},
    _includes{_crosses_dots ? WithBelow(filter.includes) : filter.includes},
    _excludes{_crosses_dots ? WithBelow(filter.excludes) : filter.excludes} {}

bool SourceWriter::Covered(std::span<const std::string> patterns) const {
  return absl::c_any_of(patterns, [&](const auto& pattern) {
    return _crosses_dots ? MatchesWildcard(_path, pattern)
                         : Covers(pattern, _path);
  });
}

void SourceWriter::Append(std::string_view source,
                          sdb::utils::JsonBuilder& out) {
  if (_includes.empty() && _excludes.empty()) {
    out.AppendRaw(source);
    return;
  }
  if (_json.Parse(source) != simdjson::SUCCESS) {
    ThrowMalformed("_source");
  }
  _out = &out;
  _path.clear();
  AppendObject(Get(_json.Document().get_object(), "_source"), _includes.empty(),
               0);
}

bool SourceWriter::AppendObject(simdjson::ondemand::object object,
                                bool included, size_t depth) {
  if (depth == kMaxDepth) {
    ThrowMalformed("_source");
  }
  const auto parent = _path.size();
  bool any = false;
  bool empty = true;
  _out->StartObject();
  for (auto entry : object) {
    simdjson::ondemand::field field;
    if (std::move(entry).get(field) != simdjson::SUCCESS) {
      ThrowMalformed("_source");
    }
    const auto raw = field.escaped_key();
    absl::StrAppend(&_path, depth == 0 ? "" : ".",
                    Get(field.unescaped_key(true), "_source"));
    empty = false;
    if (!Covered(_excludes)) {
      const auto mark = _out->Size();
      if (any) {
        _out->Comma();
      }
      _out->AppendRaw('"');
      _out->AppendRaw(raw);
      _out->AppendRaw(R"(":)");
      if (AppendValue(field.value(), included || Covered(_includes),
                      depth + 1)) {
        any = true;
      } else {
        _out->Truncate(mark);
      }
    }
    _path.resize(parent);
  }
  _out->EndObject();
  return any || (empty && included && !_crosses_dots);
}

bool SourceWriter::AppendArray(simdjson::ondemand::array array, bool included,
                               size_t depth) {
  if (depth == kMaxDepth) {
    ThrowMalformed("_source");
  }
  bool any = false;
  bool empty = true;
  _out->StartArray();
  for (auto entry : array) {
    empty = false;
    const auto mark = _out->Size();
    if (any) {
      _out->Comma();
    }
    auto element = Get(std::move(entry), "_source");
    const auto type = Get(element.type(), "_source");
    const bool kept =
      type == JsonType::object
        ? AppendObject(Get(element.get_object(), "_source"), included, depth)
      : type == JsonType::array
        ? AppendArray(Get(element.get_array(), "_source"), included, depth + 1)
        : AppendValue(element, included, depth);
    if (kept) {
      any = true;
    } else {
      _out->Truncate(mark);
    }
  }
  _out->EndArray();
  return any || (empty && included && !_crosses_dots);
}

bool SourceWriter::AppendValue(Value value, bool included, size_t depth) {
  const auto type = Get(value.type(), "_source");
  const bool nested = type == JsonType::object || type == JsonType::array;
  if (!nested || (included && !MatchesBelow(_path, _excludes))) {
    if (included) {
      _out->AppendRaw(absl::StripTrailingAsciiWhitespace(
        nested ? Get(value.raw_json(), "_source") : value.raw_json_token()));
    }
    return included;
  }
  const bool any =
    type == JsonType::object
      ? AppendObject(Get(value.get_object(), "_source"), included, depth)
      : AppendArray(Get(value.get_array(), "_source"), included, depth);
  return any || (included && _crosses_dots);
}

}  // namespace sdb::network::http::es
