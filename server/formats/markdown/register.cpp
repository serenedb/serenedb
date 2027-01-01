////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/markdown/copy.hpp"
#include "server/formats/markdown/reader.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"
#include "server/function/scalar/markdown/extraction_functions.hpp"
#include "server/function/scalar/markdown/scalar_functions.hpp"

namespace duckdb {

void RegisterMarkdown(BuiltinFunctions& loader) {
  MarkdownReader::RegisterFunction(loader);
  MarkdownFunctions::Register(loader);
  MarkdownExtractionFunctions::Register(loader);
  MdBlockFunctions::Register(loader);
  MarkdownTypes::Register(loader);
  MarkdownCopyFunction::Register(loader);
}

}  // namespace duckdb
