#pragma once

#include "server/database/engine.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {

const std::vector<std::string> markdown_extensions = {"md", "markdown"};

// Markdown copy function
CopyFunction GetMarkdownCopyFunction();

// Register Markdown copy functions
void RegisterMarkdownCopyFunctions(BuiltinFunctions &loader);

} // namespace duckdb
