#include "iresearch/duckdb.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/config.hpp"

#include "iresearch/markdown/markdown_extension.hpp"
#include "iresearch/markdown/markdown_reader.hpp"
#include "iresearch/markdown/markdown_types.hpp"
#include "iresearch/markdown/markdown_scalar_functions.hpp"
#include "iresearch/markdown/markdown_extraction_functions.hpp"
#include "iresearch/markdown/md_block_functions.hpp"
#include "iresearch/main/builtin_extensions.hpp"

namespace duckdb {

void RegisterMarkdownExtension(ExtensionLoader &loader) {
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

	// Make bare `FROM 'file.md'` work, by registering the replacement scan.
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.replacement_scans.emplace_back(MarkdownReader::ReadMarkdownReplacement);
}

} // namespace duckdb
