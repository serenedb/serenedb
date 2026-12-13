#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/function/copy_function.hpp"

namespace duckdb {

const vector<string> markdown_extensions = {"md", "markdown"};

// Markdown copy function
CopyFunction GetMarkdownCopyFunction();

// Register Markdown copy functions
void RegisterMarkdownCopyFunctions(BuiltinFunctions &loader);

} // namespace duckdb
