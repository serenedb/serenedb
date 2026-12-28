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

#include "server/function/types/xml_reader.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::pg {
namespace {

xmlParserErrors LoadNothing(void*, const char*, const char*, xmlResourceType,
                            xmlParserInputFlags, xmlParserInput** out) {
  *out = xmlNewInputFromString(nullptr, "", XML_INPUT_BUF_STATIC);
  return *out ? XML_ERR_OK : XML_ERR_NO_MEMORY;
}

}  // namespace

void ThrowNoMemoryForXml() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                  ERR_MSG("could not allocate XML parser state"));
}

XmlReader::XmlReader() : _context{xmlNewParserCtxt()} {
  if (!_context) {
    ThrowNoMemoryForXml();
  }
  xmlCtxtSetErrorHandler(_context.get(), NoteError, this);
  xmlCtxtSetResourceLoader(_context.get(), LoadNothing, nullptr);
}

xmlParserInput* XmlReader::NewInput(std::string_view text) {
  auto* input = xmlNewInputFromMemory(nullptr, text.data(), text.size(),
                                      XML_INPUT_BUF_STATIC);
  if (!input) {
    ThrowNoMemoryForXml();
  }
  return input;
}

xmlParserCtxt& XmlReader::Start(int options, xmlErrorLevel min_level) {
  _min_level = min_level;
  _failed = false;
  _detail.clear();
  xmlCtxtReset(_context.get());
  xmlCtxtSetOptions(_context.get(), options);
  return *_context;
}

XmlDoc XmlReader::Read(std::string_view text, int options,
                       xmlErrorLevel min_level) {
  auto& context = Start(options, min_level);
  XmlDoc doc{xmlCtxtParseDocument(&context, NewInput(text))};
  if (_failed) {
    doc.reset();
  }
  return doc;
}

void XmlReader::NoteError(void* data, const xmlError* error) {
  auto& reader = *static_cast<XmlReader*>(data);
  if (error->level < reader._min_level) {
    return;
  }
  if (!reader._failed && error->message) {
    reader._detail =
      absl::StrCat("line ", error->line, ": ",
                   absl::StripTrailingAsciiWhitespace(error->message));
  }
  reader._failed = true;
}

}  // namespace irs::pg
