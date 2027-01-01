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

#pragma once

#include "server/function/builtin/loader.hpp"

namespace duckdb {

/**
 * @brief Markdown scalar functions for converting and validating Markdown
 * content
 *
 * This class provides scalar functions for:
 * - Converting Markdown to HTML (md_to_html)
 * - Converting Markdown to plain text (md_to_text)
 * - Converting values to Markdown (value_to_md)
 * - Validating Markdown syntax (md_valid)
 * - Extracting metadata (md_extract_metadata)
 * - Calculating statistics (md_stats)
 */
class MarkdownFunctions {
 public:
  /**
   * @brief Register all Markdown scalar functions with DuckDB
   *
   * @param loader The extension loader to register the functions with
   */
  static void Register(BuiltinFunctions& loader);

 private:
  static void RegisterValidationFunction(BuiltinFunctions& loader);
  static void RegisterConversionFunctions(BuiltinFunctions& loader);
  static void RegisterMarkdownTypeFunctions(BuiltinFunctions& loader);
  static void RegisterStatsFunctions(BuiltinFunctions& loader);
  static void RegisterMetadataFunctions(BuiltinFunctions& loader);
};

}  // namespace duckdb
