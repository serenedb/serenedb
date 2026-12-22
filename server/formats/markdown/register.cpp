#include "server/database/engine.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/copy_function.hpp"
#include "server/database/config.hpp"

#include "server/formats/markdown/register.hpp"
#include "server/formats/markdown/reader.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/function/scalar/markdown/scalar_functions.hpp"
#include "server/function/scalar/markdown/extraction_functions.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"
#include "server/database/builtins.hpp"

namespace duckdb {

void RegisterMarkdown(BuiltinFunctions &loader) {
	// Register Markdown reader
	MarkdownReader::RegisterFunction(loader);

	// Register Markdown functions
	MarkdownFunctions::Register(loader);

	// Register Markdown extraction functions
	MarkdownExtractionFunctions::Register(loader);

	// Register md_block conversion functions
	MdBlockFunctions::Register(loader);

	// Register Markdown types
	MarkdownTypes::Register(loader);

	// Register Markdown copy functions
	RegisterMarkdownCopyFunctions(loader);
}

} // namespace duckdb
