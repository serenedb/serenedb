////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/main/builtins.hpp"
#include "iresearch/markdown/markdown_copy.hpp"
#include "iresearch/markdown/markdown_extraction_functions.hpp"
#include "iresearch/markdown/markdown_reader.hpp"
#include "iresearch/markdown/markdown_scalar_functions.hpp"
#include "iresearch/markdown/markdown_types.hpp"
#include "iresearch/markdown/md_block_functions.hpp"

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
