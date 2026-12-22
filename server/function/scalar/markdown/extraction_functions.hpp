#pragma once

#include "server/database/engine.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

/**
 * @brief Markdown extraction scalar functions for extracting structured data from Markdown
 *
 * This class registers:
 * - md_extract_code_blocks, md_extract_links, md_extract_images
 * - md_extract_wikilinks, md_extract_tags
 * - md_extract_table_rows, md_extract_tables_json
 * - md_extract_sections
 */
class MarkdownExtractionFunctions {
public:
	/**
	 * @brief Register all Markdown extraction functions with DuckDB
	 *
	 * @param loader The extension loader to register the functions with
	 */
	static void Register(BuiltinFunctions &loader);
};

} // namespace duckdb
