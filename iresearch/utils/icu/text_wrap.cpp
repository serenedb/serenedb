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

#include "iresearch/utils/icu/text_wrap.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace irs::utf8_utils {

size_t VisibleWidth(std::string_view text) {
  if (!text.contains('\033')) {
    return RenderWidth(text);
  }
  std::string visible;
  visible.reserve(text.size());
  while (!text.empty()) {
    if (text.starts_with("\033[")) {
      text.remove_prefix(std::min(text.find('m', 2), text.size() - 1) + 1);
      continue;
    }
    visible += text.front();
    text.remove_prefix(1);
  }
  return RenderWidth(visible);
}

static std::string_view PrefixOfWidth(std::string_view text, size_t width) {
  size_t end = 0;
  for (size_t used = 0; end < text.size();) {
    auto next = end + 1;
    while (next < text.size() && IsContinuation(text[next])) {
      ++next;
    }
    used += VisibleWidth(text.substr(end, next - end));
    if (used > width) {
      break;
    }
    end = next;
  }
  return text.substr(0, end);
}

std::string_view CutToWidth(std::string_view text, size_t width) {
  return VisibleWidth(text) <= width ? text : PrefixOfWidth(text, width);
}

std::string TruncateToWidth(std::string_view text, size_t width) {
  if (VisibleWidth(text) <= width) {
    return std::string{text};
  }
  return absl::StrCat(PrefixOfWidth(text, std::max<size_t>(width, 1) - 1),
                      "\u2026");
}

std::vector<std::string> WordWrap(std::string_view text, size_t width) {
  width = std::max<size_t>(width, 2);
  std::vector<std::string> lines;
  std::string line;
  size_t line_width = 0;
  while (!text.empty()) {
    const auto end = std::min(text.find(' '), text.size());
    auto word = text.substr(0, end);
    text.remove_prefix(std::min(end + 1, text.size()));
    if (word.empty()) {
      continue;
    }
    auto word_width = VisibleWidth(word);
    std::string truncated;
    if (word_width > width) {
      truncated = TruncateToWidth(word, width);
      word = truncated;
      word_width = VisibleWidth(word);
    }
    if (!line.empty() && line_width + 1 + word_width > width) {
      lines.push_back(std::move(line));
      line.clear();
      line_width = 0;
    }
    absl::StrAppend(&line, line.empty() ? "" : " ", word);
    line_width += word_width + (line_width == 0 ? 0 : 1);
  }
  if (!line.empty() || lines.empty()) {
    lines.push_back(std::move(line));
  }
  return lines;
}

}  // namespace irs::utf8_utils
