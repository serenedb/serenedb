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

#include <podofo/main/PdfMemDocument.h>
#include <podofo/main/PdfPage.h>

#include <optional>
#include <string>
#include <vector>

#include "iresearch/main/client_context.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/pdf/podofo_layout.hpp"

namespace duckdb::pdf {

struct PageText {
  std::vector<PoDoFo::PdfTextEntry> entries;
  std::vector<TextWord> words;
  double width;
  double height;
};

PageText ExtractPage(ClientContext& context, const PoDoFo::PdfPage& page,
                     bool raw);
std::vector<std::vector<size_t>> TextRows(const PageText& page);
void GroupWords(const PageText& page, std::vector<int32_t>& line_ids,
                std::vector<int32_t>& column_ids);
std::string ListMarker(std::string_view text);
std::string PageTextContent(const PageText& page, std::string_view layout);
std::optional<std::string> PageLabel(ClientContext& context,
                                     const PoDoFo::PdfMemDocument& document,
                                     unsigned page);
void LoadTextFunctions(ExtensionLoader& loader);

}  // namespace duckdb::pdf
