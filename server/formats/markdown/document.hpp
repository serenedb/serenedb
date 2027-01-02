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

#include <absl/base/attributes.h>
#include <absl/container/btree_map.h>

#include <array>
#include <span>
#include <string>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"

struct cmark_syntax_extension;

namespace duckdb {

class ByteSet;

namespace markdown_utils {

//===--------------------------------------------------------------------===//
// Markdown Flavor Settings
//===--------------------------------------------------------------------===//

enum class MarkdownFlavor {
  GFM,            // GitHub Flavored Markdown (default)
  COMMONMARK,     // Standard CommonMark
  MULTIMARKDOWN,  // Extended features
};

//===--------------------------------------------------------------------===//
// Section Structure
//===--------------------------------------------------------------------===//

struct MarkdownSection {
  std::string id;  // Stable section identifier
  std::string
    section_path;  // Full hierarchical path (e.g., "parent/child/grandchild")
  int level;       // Heading level (1-6)
  std::string title;         // Heading text
  std::string_view content;  // Section content (including subsections)
  std::shared_ptr<const std::string> owned_content;

  void OwnContent(std::string text) {
    owned_content = std::make_shared<const std::string>(std::move(text));
    content = *owned_content;
  }
  std::string parent_id;  // Parent section ID (empty for top-level)
  idx_t position;         // Position within parent
  idx_t start_line;       // Starting line number
  idx_t end_line;         // Ending line number
};

struct MarkdownMetadata {
  std::string title;
  std::string description;
  std::vector<std::string> tags;
  std::string date;
  absl::btree_map<std::string, std::string> custom_fields;
};

struct MarkdownStats {
  idx_t word_count;
  idx_t char_count;
  idx_t line_count;
  idx_t heading_count;
  idx_t code_block_count;
  idx_t link_count;
  double reading_time_minutes;  // Estimated reading time
};

//===--------------------------------------------------------------------===//
// Core Conversion Functions
//===--------------------------------------------------------------------===//

// Convert Markdown to HTML
std::string MarkdownToHTML(std::string_view markdown_str,
                           MarkdownFlavor flavor = MarkdownFlavor::GFM);

// Convert Markdown to plain text (for FTS)
std::string MarkdownToText(std::string_view markdown_str);

// Extract frontmatter metadata
MarkdownMetadata ExtractMetadata(std::string_view markdown_str);

// Extract raw frontmatter YAML content (without --- delimiters)
// Returns empty string if no frontmatter found
std::string_view ExtractRawFrontmatter(
  std::string_view markdown_str ABSL_ATTRIBUTE_LIFETIME_BOUND);

// Strip frontmatter from markdown content, returning only the body
// This is needed because cmark-gfm doesn't understand YAML frontmatter
std::string_view StripFrontmatter(std::string_view markdown_str);

// Calculate document statistics.
//
// `exact` selects how the three *structural* counts -- heading_count,
// code_block_count and link_count -- are obtained (#21):
//
//   false (default): the historical line/character scanners. Kept bit-for-bit
//     so md_stats(doc) never changes under existing callers. They count '```'
//     fences in pairs and match a literal "[text](target)" anywhere in the
//     document, so they see links inside code, count images as links, and miss
//     reference links, autolinks, setext headings, indented code and ~~~
//     fences.
//
//   true: counted from cmark's AST, so they agree with what this extension's
//     own extraction functions already report -- link_count equals
//     len(md_extract_links(doc)) and code_block_count equals
//     len(md_extract_code_blocks(doc)).
//
// word_count, char_count, line_count and reading_time_minutes are textual
// measures with no AST counterpart and are identical under both.
MarkdownStats CalculateStats(std::string_view markdown_str, bool exact = false);

//===--------------------------------------------------------------------===//
// Section Parsing
//===--------------------------------------------------------------------===//

// Content mode for section extraction
// - "minimal": Content between heading and NEXT heading (any level)
// - "full": Content until next same-or-higher level heading (includes
// subsections)
// - "smart": Adaptive - include small subsections, summarize large ones

void CheckContentMode(std::string_view content_mode);

// Parse document into sections
irs::TrackedVector<MarkdownSection> ParseSections(
  std::string_view markdown_str, int32_t min_level = 1, int32_t max_level = 6,
  bool include_content = true, std::string_view content_mode = "minimal",
  idx_t max_content_length = 0);

using SectionIdCounts = irs::TrackedFlatHashMap<std::string, int32_t>;

// The GitHub anchor of a heading: its slug, suffixed -1, -2, ... when an
// earlier heading of the same document already took it
std::string GenerateSectionId(std::string_view heading_text,
                              SectionIdCounts& id_counts);

// Extract specific section by ID
// include_subsections: true = 'full' mode, false = 'minimal' mode
std::string ExtractSection(std::string_view markdown_str,
                           std::string_view section_id,
                           bool include_subsections = false);

//===--------------------------------------------------------------------===//
// Block-Level Document Representation
//===--------------------------------------------------------------------===//

struct MarkdownBlock {
  // 'block' or 'inline' (structured inline children). These are the only two
  // this reader produces; the vocabulary's third kind, 'value', carries
  // document metadata and has no emission path here. Not a definition of the
  // valid set -- a writer that treats "not inline" as "block" renders metadata
  // as body prose, which is what that reading cost this extension.
  std::string kind = "block";
  std::string block_type;  // heading, paragraph, code, blockquote, list, table,
                           // image, hr, html, raw, frontmatter
  std::string
    content;  // Primary content ("" for containers with structured children)
  int32_t level;         // Heading level (1-6), nesting depth, or 0
  int32_t block_order;   // Optional ordering for table storage
  std::string encoding;  // text, json, yaml, base64
  absl::btree_map<std::string, std::string>
    attributes;  // language, id, class, etc.
};

// Parse document into blocks (block-level AST). Formatted paragraphs/headings
// emit their rich text as kind='inline' child blocks
// (bold/italic/code/link/text at level+1); a block whose inline content is a
// single plain-text run keeps that text in `content` (per the md_blocks spec's
// content rules).
irs::TrackedVector<MarkdownBlock> ParseBlocks(std::string_view markdown_str,
                                              bool with_frontmatter = true);

//===--------------------------------------------------------------------===//
// Content Extraction
//===--------------------------------------------------------------------===//

struct CodeBlock {
  std::string language;
  std::string code;
  idx_t line_number;
  std::string info_string;  // Full info string after language
};

struct MarkdownLink {
  std::string text;
  std::string url;
  std::string title;
  bool is_reference;
  idx_t line_number;
};

struct MarkdownImage {
  std::string alt_text;
  std::string url;
  std::string title;
  idx_t line_number;
};

// Obsidian / wiki-style inline elements (not part of CommonMark, so cmark-gfm
// does not see them -- extracted with a line-by-line regex pass, like the
// reference-link scan).
struct MarkdownWikilink {
  std::string target;  // [[target]] -- the page/note name (before #, ^, |)
  std::string alias;   // [[target|alias]] -- display text, "" if none
  std::string anchor;  // [[target#heading]] -> "#heading", [[target^block]] ->
                       // "^block", "" if none
  bool is_embed;       // ![[...]] transclusion
  idx_t line_number;
};

struct MarkdownTag {
  std::string tag;  // #tag / #nested/tag -- without the leading '#'
  idx_t line_number;
};

struct MarkdownTable {
  std::vector<std::string> headers;  // Table headers
  std::vector<std::string>
    alignments;  // Column alignments (none, left, right, center)
  irs::TrackedVector<std::vector<std::string>> rows;  // Table data rows
  idx_t line_number;
  idx_t num_columns;
  idx_t num_rows;
};

// Extract code blocks
irs::TrackedVector<CodeBlock> ExtractCodeBlocks(
  std::string_view markdown_str, const std::string& language_filter = "");

// Extract sections using cmark-gfm AST (replacement for regex-based
// ParseSections)
irs::TrackedVector<MarkdownSection> ExtractSections(
  std::string_view markdown_str, int32_t min_level = 1, int32_t max_level = 6,
  bool include_content = true, std::string_view content_mode = "minimal",
  idx_t max_content_length = 0);

// Extract links
irs::TrackedVector<MarkdownLink> ExtractLinks(std::string_view markdown_str);

// Extract images
irs::TrackedVector<MarkdownImage> ExtractImages(std::string_view markdown_str);

// Extract Obsidian/wiki-style links: [[target]], [[target|alias]],
// [[target#heading]],
// [[target^block]], and embeds ![[...]]. Linear scan, line-by-line (no
// std::regex).
irs::TrackedVector<MarkdownWikilink> ExtractWikilinks(
  std::string_view markdown_str);

// Extract inline #tags (including #nested/tags), skipping fenced code blocks
// and inline code.
irs::TrackedVector<MarkdownTag> ExtractTags(std::string_view markdown_str);

// Extract tables
irs::TrackedVector<MarkdownTable> ExtractTables(std::string_view markdown_str);

//===--------------------------------------------------------------------===//
// Utility Functions
//===--------------------------------------------------------------------===//

inline bool NextLine(std::string_view text, size_t& position,
                     std::string_view& line) {
  if (position >= text.size()) {
    return false;
  }
  const size_t end = FindSpecial(text, position, MatchAny('\n', '\r'));
  line = text.substr(position, end - position);
  position = end + (text.substr(end).starts_with("\r\n") ? 2 : 1);
  return true;
}

// Generate breadcrumb path for a section (returns "Title1 > Title2 > Title3"
// format) Parameters: markdown_content - the markdown document
//             section_id - the target section ID (lowercase)
//             separator - the separator between titles (default " > ")
std::string GenerateBreadcrumb(std::string_view markdown_content,
                               std::string_view section_id,
                               std::string_view separator = " > ");

// Normalize Markdown content
std::string NormalizeMarkdown(std::string_view markdown_str);

bool NeedsMarkdownEscape(std::string_view text, bool line_start);
bool IsPlainMarkdown(std::string_view text, bool line_start);
std::string EscapeMarkdownText(std::string_view text, bool line_start);
std::string EscapeMarkdownLabel(std::string_view text);
void AppendLink(std::string& out, std::string_view label,
                std::string_view address, std::string_view title);
void AppendImage(std::string& out, std::string_view label,
                 std::string_view address, std::string_view title);
void AppendCodeSpan(std::string& out, std::string_view code);
void AppendCodeBlock(std::string& out, std::string_view info,
                     std::string_view code);
void AppendHeading(std::string& out, idx_t level, std::string_view content);

const ByteSet& TableCellSpecials();
idx_t TableCellSize(std::string_view value, const ByteSet& specials);
char* WriteTableCell(char* out, std::string_view value,
                     const ByteSet& specials);
void AppendTableRow(std::string& out, std::span<const std::string> cells,
                    const ByteSet& specials);
void AppendTableSeparator(std::string& out, idx_t columns,
                          std::span<const std::string> alignments);
std::string TableToMarkdown(
  const std::vector<std::string>& headers,
  const irs::TrackedVector<std::vector<std::string>>& rows,
  const std::vector<std::string>& alignments);

constexpr std::string_view kTableMarkdown = "markdown";
constexpr std::string_view kTableAlignment = "alignment";

void RestoreTableFormatting(std::string_view markdown,
                            std::vector<std::string>& headers,
                            irs::TrackedVector<std::vector<std::string>>& rows,
                            std::vector<std::string>& alignments);

struct CmarkExtensions {
  std::array<cmark_syntax_extension*, 5> gfm;
  std::array<cmark_syntax_extension*, 1> table;
};

const CmarkExtensions& GetCmarkExtensions();

}  // namespace markdown_utils
}  // namespace duckdb
