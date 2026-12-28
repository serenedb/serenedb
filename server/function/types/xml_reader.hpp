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

#include <libxml/parser.h>
#include <libxml/tree.h>
#include <libxml/xmlerror.h>

#include <memory>
#include <string>
#include <string_view>

namespace irs::pg {

template<auto Free>
struct XmlFree {
  void operator()(auto* object) const noexcept { Free(object); }
};

using XmlDoc = std::unique_ptr<xmlDoc, XmlFree<xmlFreeDoc>>;

inline constexpr int kXmlOptions =
  XML_PARSE_IGNORE_ENC | XML_PARSE_NO_SYS_CATALOG;

inline const xmlChar* AsXmlChars(std::string_view text) {
  return reinterpret_cast<const xmlChar*>(text.data());
}

inline std::string_view AsView(const xmlChar* text) {
  return text ? std::string_view{reinterpret_cast<const char*>(text)}
              : std::string_view{};
}

[[noreturn]] void ThrowNoMemoryForXml();

class XmlReader {
 public:
  XmlReader();

  XmlDoc Read(std::string_view text, int options, xmlErrorLevel min_level);

  xmlParserCtxt& Start(int options, xmlErrorLevel min_level);

  const std::string& Detail() const noexcept { return _detail; }
  bool Failed() const noexcept { return _failed; }

  static xmlParserInput* NewInput(std::string_view text);

 private:
  static void NoteError(void* data, const xmlError* error);

  std::unique_ptr<xmlParserCtxt, XmlFree<xmlFreeParserCtxt>> _context;
  std::string _detail;
  xmlErrorLevel _min_level = XML_ERR_FATAL;
  bool _failed = false;
};

}  // namespace irs::pg
