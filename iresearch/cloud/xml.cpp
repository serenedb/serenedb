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

#include "iresearch/cloud/xml.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>

#include <cstdint>

namespace irs::cloud::xml {
namespace {

constexpr size_t kMaxDepth = 256;

bool NameStart(char c) noexcept {
  return absl::ascii_isalpha(static_cast<unsigned char>(c)) || c == '_' ||
         c == ':';
}

bool NameChar(char c) noexcept {
  return NameStart(c) || absl::ascii_isdigit(static_cast<unsigned char>(c)) ||
         c == '.' || c == '-';
}

void AppendUtf8(std::string& out, uint32_t code) {
  if (code < 0x80) {
    out += static_cast<char>(code);
  } else if (code < 0x800) {
    out += static_cast<char>(0xC0 | (code >> 6));
    out += static_cast<char>(0x80 | (code & 0x3F));
  } else if (code < 0x10000) {
    out += static_cast<char>(0xE0 | (code >> 12));
    out += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
    out += static_cast<char>(0x80 | (code & 0x3F));
  } else {
    out += static_cast<char>(0xF0 | (code >> 18));
    out += static_cast<char>(0x80 | ((code >> 12) & 0x3F));
    out += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
    out += static_cast<char>(0x80 | (code & 0x3F));
  }
}

class Reader {
 public:
  explicit Reader(std::string_view input) noexcept : _in{input} {}

  std::optional<Node> Parse() {
    if (_in.starts_with("\xEF\xBB\xBF")) {
      _at = 3;
    }
    if (Rest().starts_with("<?xml")) {
      const auto end = _in.find("?>", _at);
      if (end == std::string_view::npos) {
        return std::nullopt;
      }
      _at = end + 2;
    }
    if (!SkipMisc()) {
      return std::nullopt;
    }
    Node root;
    if (_at == _in.size() || _in[_at] != '<' || !Element(root, 0)) {
      return std::nullopt;
    }
    if (!SkipMisc() || _at != _in.size()) {
      return std::nullopt;
    }
    return root;
  }

 private:
  std::string_view Rest() const noexcept { return _in.substr(_at); }

  void SkipSpace() noexcept {
    while (_at < _in.size() &&
           absl::ascii_isspace(static_cast<unsigned char>(_in[_at]))) {
      ++_at;
    }
  }

  bool SkipMisc() {
    while (true) {
      SkipSpace();
      if (!Rest().starts_with("<!--")) {
        return true;
      }
      if (!Comment()) {
        return false;
      }
    }
  }

  bool Comment() {
    const auto end = _in.find("-->", _at + 4);
    if (end == std::string_view::npos ||
        _in.substr(_at + 4, end - _at - 4).find("--") !=
          std::string_view::npos) {
      return false;
    }
    _at = end + 3;
    return true;
  }

  std::string_view Name() noexcept {
    const auto begin = _at;
    if (_at == _in.size() || !NameStart(_in[_at])) {
      return {};
    }
    while (_at < _in.size() && NameChar(_in[_at])) {
      ++_at;
    }
    return _in.substr(begin, _at - begin);
  }

  bool Reference(std::string& out) {
    const auto end = _in.find(';', _at);
    if (end == std::string_view::npos || end - _at > 12) {
      return false;
    }
    const auto entity = _in.substr(_at + 1, end - _at - 1);
    _at = end + 1;
    if (entity == "lt") {
      out += '<';
    } else if (entity == "gt") {
      out += '>';
    } else if (entity == "amp") {
      out += '&';
    } else if (entity == "apos") {
      out += '\'';
    } else if (entity == "quot") {
      out += '"';
    } else if (entity.size() > 1 && entity[0] == '#') {
      uint32_t code = 0;
      const bool hex = entity[1] == 'x';
      const auto digits = entity.substr(hex ? 2 : 1);
      if (digits.empty() ||
          !(hex ? absl::SimpleHexAtoi(digits, &code)
                : absl::SimpleAtoi(digits, &code)) ||
          code == 0 || code > 0x10FFFF || (code >= 0xD800 && code <= 0xDFFF)) {
        return false;
      }
      AppendUtf8(out, code);
    } else {
      return false;
    }
    return true;
  }

  bool Attributes(bool& closed) {
    while (true) {
      const auto spaced = _at;
      SkipSpace();
      if (_at == _in.size()) {
        return false;
      }
      if (_in[_at] == '>') {
        ++_at;
        closed = false;
        return true;
      }
      if (Rest().starts_with("/>")) {
        _at += 2;
        closed = true;
        return true;
      }
      if (spaced == _at || Name().empty()) {
        return false;
      }
      SkipSpace();
      if (_at == _in.size() || _in[_at] != '=') {
        return false;
      }
      ++_at;
      SkipSpace();
      if (_at == _in.size() || (_in[_at] != '"' && _in[_at] != '\'')) {
        return false;
      }
      const auto quote = _in[_at];
      const auto end = _in.find(quote, _at + 1);
      if (end == std::string_view::npos ||
          _in.substr(_at + 1, end - _at - 1).find('<') !=
            std::string_view::npos) {
        return false;
      }
      _at = end + 1;
    }
  }

  bool Element(Node& node, size_t depth) {
    if (depth == kMaxDepth) {
      return false;
    }
    ++_at;
    const auto qualified = Name();
    if (qualified.empty()) {
      return false;
    }
    const auto colon = qualified.rfind(':');
    node.name =
      colon == std::string_view::npos ? qualified : qualified.substr(colon + 1);
    bool closed = false;
    if (!Attributes(closed)) {
      return false;
    }
    if (closed) {
      return true;
    }
    while (_at < _in.size()) {
      const auto c = _in[_at];
      if (c == '&') {
        if (!Reference(node.text)) {
          return false;
        }
        continue;
      }
      if (c != '<') {
        node.text += c;
        ++_at;
        continue;
      }
      const auto rest = Rest();
      if (rest.starts_with("</")) {
        _at += 2;
        if (Name() != qualified) {
          return false;
        }
        SkipSpace();
        if (_at == _in.size() || _in[_at] != '>') {
          return false;
        }
        ++_at;
        return true;
      }
      if (rest.starts_with("<!--")) {
        if (!Comment()) {
          return false;
        }
        continue;
      }
      if (rest.starts_with("<![CDATA[")) {
        const auto end = _in.find("]]>", _at + 9);
        if (end == std::string_view::npos) {
          return false;
        }
        node.text.append(_in.substr(_at + 9, end - _at - 9));
        _at = end + 3;
        continue;
      }
      if (rest.starts_with("<!") || rest.starts_with("<?")) {
        return false;
      }
      auto& child = node.children.emplace_back();
      if (!Element(child, depth + 1)) {
        return false;
      }
    }
    return false;
  }

  std::string_view _in;
  size_t _at = 0;
};

}  // namespace

const Node* Node::Child(std::string_view child) const noexcept {
  for (const auto& node : children) {
    if (node.name == child) {
      return &node;
    }
  }
  return nullptr;
}

std::optional<std::string_view> Node::Text(
  std::string_view child) const noexcept {
  if (const auto* node = Child(child)) {
    return node->text;
  }
  return std::nullopt;
}

std::optional<Node> Parse(std::string_view input) {
  return Reader{input}.Parse();
}

void AppendEscaped(std::string& out, std::string_view text) {
  for (const char c : text) {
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
      case '\r':
        out += "&#13;";
        break;
      default:
        out += c;
    }
  }
}

}  // namespace irs::cloud::xml
