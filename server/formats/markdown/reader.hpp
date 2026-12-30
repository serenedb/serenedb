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

#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/markdown/document.hpp"
#include "server/formats/rows/ranges.hpp"
#include "server/function/builtin/loader.hpp"

namespace duckdb {

/**
 * @brief Markdown Reader class for handling Markdown files in DuckDB
 *
 * This class provides functions to read Markdown files into DuckDB tables. It
 * supports:
 * - Single files, file lists, glob patterns, and directory paths
 * - Section-based reading for document analysis
 * - Metadata and content extraction
 * - Full-text search optimization
 */
class MarkdownReader {
 public:
  // Structure to hold Markdown read options
  struct MarkdownReadOptions {
    bool extract_metadata = true;   // Whether to extract frontmatter metadata
    bool normalize_content = true;  // Whether to normalize Markdown content
    bool include_stats = false;     // Whether to calculate document statistics
    bool ignore_errors = false;

    // Column inclusion options
    bool include_filepath = false;  // Whether to include file_path column
    bool content_as_varchar =
      false;  // Whether content should be varchar instead of markdown

    // Optional add-on extractors enabled via the `extract_extensions` named
    // param. When set, the reader appends LIST<STRUCT> columns populated from
    // each row's content. These cover the Obsidian/wiki superset that cmark-gfm
    // cannot parse -- opt-in (linear scan). Implementations use
    // markdown_utils::ExtractWikilinks / ExtractTags (the same primitives
    // behind md_extract_wikilinks / md_extract_tags).
    bool extract_wikilinks =
      false;  // Adds `wikilinks` column ([[X]], ![[X]], #h, ^b, |alias)
    bool extract_tags = false;  // Adds `tags` column (#tag, #nested/tag)

    // Section reader specific
    bool include_content = true;  // Whether to include section content
    bool include_empty_sections =
      true;                 // Whether to include sections without content
    int32_t min_level = 1;  // Minimum heading level
    int32_t max_level = 6;  // Maximum heading level
    int32_t max_depth = 6;  // Maximum depth to include (relative to min_level)
    // Content mode options (Issue #8)
    std::string content_mode = "minimal";  // "minimal", "full", or "smart"
    idx_t max_content_length = 0;  // For smart mode (0 = auto, uses 2000 chars)
    std::string section_filter = "";  // Fragment filter (#section-id)
  };

  /**
   * @brief Register the Markdown reader functions with DuckDB
   *
   * Registers the read_markdown and read_markdown_sections table functions
   *
   * @param loader The extension loader to register the functions with
   */
  static void RegisterFunction(BuiltinFunctions& loader);

  /**
   * @brief Get file paths from various input types (single file, list, glob,
   * directory)
   *
   * @param context Client context for file operations
   * @param path_value The input value containing file path(s)
   * @param ignore_errors Whether to ignore missing files
   * @return vector<OpenFileInfo> The resolved files, with what a listing knew
   * of each
   */
  static irs::TrackedVector<OpenFileInfo> GetFiles(ClientContext& context,
                                                   const Value& path_value,
                                                   bool ignore_errors);

  /**
   * @brief Get files from glob pattern with cross-filesystem support
   *
   * @param context Client context for file operations
   * @param pattern Glob pattern to match
   * @return vector<OpenFileInfo> The files matching the pattern
   */
  static irs::TrackedVector<OpenFileInfo> GetGlobFiles(
    ClientContext& context, const std::string& pattern);

  struct MarkdownText {
    std::shared_ptr<RowBuffer> owner;
    std::string_view text;
  };

  /**
   * @brief Read a Markdown file and parse it
   *
   * @param context Client context for file operations
   * @param file The Markdown file
   * @param options Markdown read options
   * @return MarkdownText The file content and the buffer that holds it
   */
  static MarkdownText ReadMarkdownFile(ClientContext& context,
                                       const OpenFileInfo& file,
                                       const MarkdownReadOptions& options);

  /**
   * @brief Process a Markdown document into sections
   *
   * @param content The Markdown content
   * @param options Read options
   * @param include_content Whether to render the content of each section
   * @return vector<markdown_utils::MarkdownSection> Parsed sections
   */
  static irs::TrackedVector<markdown_utils::MarkdownSection> ProcessSections(
    std::string_view content, const MarkdownReadOptions& options,
    bool include_content);
};

}  // namespace duckdb
