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

#include "server/remote/cloud/xml_reader.hpp"

#include <libxml/xmlreader.h>

#include <climits>
#include <memory>

namespace irs::cloud {
namespace {

constexpr int kOptions = XML_PARSE_NONET | XML_PARSE_NO_SYS_CATALOG |
                         XML_PARSE_NOERROR | XML_PARSE_NOWARNING;

std::string_view View(const xmlChar* text) noexcept {
  return text == nullptr
           ? std::string_view{}
           : std::string_view{reinterpret_cast<const char*>(text)};
}

}  // namespace

bool ReadXml(std::string_view body,
             absl::FunctionRef<void(int depth, std::string_view name)> start,
             absl::FunctionRef<void(int depth, std::string_view name,
                                    std::string_view text)>
               end) {
  if (body.empty() || body.size() > INT_MAX) {
    return false;
  }
  std::unique_ptr<xmlTextReader, decltype(&xmlFreeTextReader)> reader{
    xmlReaderForMemory(body.data(), static_cast<int>(body.size()), nullptr,
                       nullptr, kOptions),
    &xmlFreeTextReader};
  if (!reader) {
    return false;
  }
  std::string text;
  int status = 0;
  while ((status = xmlTextReaderRead(reader.get())) == 1) {
    switch (xmlTextReaderNodeType(reader.get())) {
      case XML_READER_TYPE_ELEMENT: {
        const auto depth = xmlTextReaderDepth(reader.get());
        const auto name = View(xmlTextReaderConstLocalName(reader.get()));
        text.clear();
        start(depth, name);
        if (xmlTextReaderIsEmptyElement(reader.get()) == 1) {
          end(depth, name, {});
        }
        break;
      }
      case XML_READER_TYPE_TEXT:
      case XML_READER_TYPE_CDATA:
      case XML_READER_TYPE_WHITESPACE:
      case XML_READER_TYPE_SIGNIFICANT_WHITESPACE:
        text.append(View(xmlTextReaderConstValue(reader.get())));
        break;
      case XML_READER_TYPE_END_ELEMENT:
        end(xmlTextReaderDepth(reader.get()),
            View(xmlTextReaderConstLocalName(reader.get())), text);
        text.clear();
        break;
      case XML_READER_TYPE_DOCUMENT_TYPE:
      case XML_READER_TYPE_ENTITY_REFERENCE:
        return false;
      default:
        break;
    }
  }
  return status == 0;
}

std::optional<XmlRoot> ParseXmlRoot(std::string_view body,
                                    std::string_view value) {
  XmlRoot root;
  const bool parsed = ReadXml(
    body,
    [&](int depth, std::string_view name) {
      if (depth == 0) {
        root.name = name;
      }
    },
    [&](int depth, std::string_view name, std::string_view text) {
      if (depth != 1) {
        return;
      }
      if (name == "Code") {
        root.code = text;
      } else if (name == "Message") {
        root.message = text;
      } else if (name == value) {
        root.value = text;
      }
    });
  if (!parsed) {
    return std::nullopt;
  }
  return root;
}

}  // namespace irs::cloud
