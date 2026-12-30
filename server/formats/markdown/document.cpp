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

#include "server/formats/markdown/document.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/spaces.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"
#include "server/function/scalar/markdown/block_vocabulary.hpp"

// Include actual Markdown parser headers
#include <cmark-gfm-core-extensions.h>
#include <cmark-gfm-extension_api.h>
#include <cmark-gfm.h>

namespace duckdb {

using Vocab = MdBlockVocabulary;

namespace markdown_utils {

class CmarkArena {
 public:
  struct Mark {
    size_t chunk = 0;
    size_t used = 0;
  };

  static CmarkArena& Get() {
    thread_local CmarkArena arena;
    return arena;
  }

  ~CmarkArena() {
    for (auto& chunk : chunks) {
      Chunks().free(chunk.data);
    }
  }

  Mark Open() {
    depth++;
    return chunks.empty() ? Mark() : Mark{current, chunks[current].used};
  }

  void Close(const Mark& mark) {
    current = mark.chunk;
    for (size_t i = current; i < chunks.size(); i++) {
      chunks[i].used = i == current ? mark.used : 0;
    }
    if (--depth == 0) {
      while (retained > RETAINED_BYTES && chunks.size() > 1) {
        retained -= chunks.back().size;
        Chunks().free(chunks.back().data);
        chunks.pop_back();
      }
    }
  }

  void* Allocate(size_t size) {
    const size_t total = Aligned(HEADER + size);
    if (chunks.empty() || chunks[current].size - chunks[current].used < total) {
      NextChunk(total);
    }
    auto& chunk = chunks[current];
    auto block = chunk.data + chunk.used;
    chunk.used += total;
    memcpy(block, &size, HEADER);
    return block + HEADER;
  }

  void* Reallocate(void* ptr, size_t size) {
    if (!ptr) {
      return Allocate(size);
    }
    auto block = static_cast<uint8_t*>(ptr) - HEADER;
    size_t old_size;
    memcpy(&old_size, block, HEADER);
    auto& chunk = chunks[current];
    const size_t old_total = Aligned(HEADER + old_size);
    const size_t total = Aligned(HEADER + size);
    if (block >= chunk.data && block + old_total == chunk.data + chunk.used &&
        chunk.size - chunk.used + old_total >= total) {
      chunk.used = chunk.used - old_total + total;
      memcpy(block, &size, HEADER);
      return ptr;
    }
    auto result = Allocate(size);
    memcpy(result, ptr, std::min(old_size, size));
    return result;
  }

  void Release(void* ptr) {
    if (!ptr || chunks.empty()) {
      return;
    }
    auto block = static_cast<uint8_t*>(ptr) - HEADER;
    size_t size;
    memcpy(&size, block, HEADER);
    auto& chunk = chunks[current];
    if (block >= chunk.data &&
        block + Aligned(HEADER + size) == chunk.data + chunk.used) {
      chunk.used = static_cast<size_t>(block - chunk.data);
    }
  }

  static cmark_mem* Mem() {
    static cmark_mem mem{Calloc, Realloc, Free};
    return &mem;
  }

 private:
  struct Chunk {
    uint8_t* data;
    size_t size;
    size_t used;
  };

  static constexpr size_t HEADER = sizeof(size_t);
  static constexpr size_t FIRST_CHUNK_BYTES = 256 << 10;
  static constexpr size_t MAX_CHUNK_BYTES = 64 << 20;
  static constexpr size_t RETAINED_BYTES = 4 << 20;

  static size_t Aligned(size_t size) {
    return (size + HEADER - 1) & ~(HEADER - 1);
  }

  static cmark_mem& Chunks() { return *cmark_get_default_mem_allocator(); }

  void NextChunk(size_t total) {
    const size_t next = chunks.empty() ? 0 : current + 1;
    if (next < chunks.size() && chunks[next].size >= total) {
      current = next;
      chunks[current].used = 0;
      return;
    }
    const size_t grown = chunks.empty()
                           ? FIRST_CHUNK_BYTES
                           : std::min(chunks.back().size * 2, MAX_CHUNK_BYTES);
    const size_t size = std::max(total, grown);
    Chunk chunk{static_cast<uint8_t*>(Chunks().calloc(1, size)), size, 0};
    retained += size;
    if (next < chunks.size()) {
      retained -= chunks[next].size;
      Chunks().free(chunks[next].data);
      chunks[next] = chunk;
    } else {
      chunks.push_back(chunk);
    }
    current = next;
  }

  static void* Calloc(size_t count, size_t size) {
    const size_t bytes = count * size;
    auto result = Get().Allocate(bytes);
    memset(result, 0, bytes);
    return result;
  }

  static void* Realloc(void* ptr, size_t size) {
    return Get().Reallocate(ptr, size);
  }

  static void Free(void* ptr) { Get().Release(ptr); }

  std::vector<Chunk> chunks;
  size_t current = 0;
  size_t depth = 0;
  size_t retained = 0;
};

class CmarkArenaScope {
 public:
  CmarkArenaScope() : arena(CmarkArena::Get()), mark(arena.Open()) {}
  ~CmarkArenaScope() { arena.Close(mark); }
  CmarkArenaScope(const CmarkArenaScope&) = delete;
  CmarkArenaScope& operator=(const CmarkArenaScope&) = delete;

  cmark_mem* Mem() const { return CmarkArena::Mem(); }

 private:
  CmarkArena& arena;
  const CmarkArena::Mark mark;
};

struct CmarkTextFree {
  void operator()(char* text) const { CmarkArena::Mem()->free(text); }
};

using CmarkText = std::unique_ptr<char, CmarkTextFree>;

//===--------------------------------------------------------------------===//
// Linear (non-backtracking) scanners
//
// These replace hand-rolled std::regex patterns that ran over untrusted,
// potentially large input. libstdc++'s std::regex recurses while matching
// greedy quantifiers, so a long run with no terminator (e.g. an unclosed
// frontmatter block, a giant table line, or a long unterminated "[") could
// overflow the stack and SIGSEGV the whole DuckDB process. A stack overflow
// is not a catchable C++ exception, so the scalar functions' try/catch did
// not help. Every scanner below runs in O(n) with bounded stack usage.
//===--------------------------------------------------------------------===//

// Result of locating a leading frontmatter block.
struct FrontmatterMatch {
  bool found = false;
  char delimiter = '-';    // '-' for YAML (---), '+' for TOML (+++)
  size_t body_start = 0;   // offset of first byte of the frontmatter body
  size_t body_len = 0;     // length of the body (delimiters excluded)
  size_t after_close = 0;  // offset just past the closing delimiter
};

// A leading UTF-8 BOM (EF BB BF) is an encoding marker, not content. cmark
// skips it, so every cmark-backed extractor here was always immune; the linear
// scanners in this file have to skip it explicitly or they disagree with cmark
// on the very same document -- a BOM-prefixed post silently got no frontmatter
// and no tags (#21): StringUtil::ByteOrderMarkSize.

static bool IsCodeFenceLine(std::string_view line) {
  size_t p = 0;
  while (p < line.size() && (line[p] == ' ' || line[p] == '\t')) {
    p++;
  }
  return line.compare(p, 3, "```") == 0 || line.compare(p, 3, "~~~") == 0;
}

// True when s[line, line_end) is a frontmatter fence line: exactly three of the
// delimiter character, then nothing but spaces or tabs. `line_end` excludes the
// line's own '\n' and any '\r' before it.
//
// BOTH ends of the block go through this one predicate, which is the point.
// They used to be written separately and disagreed in both directions (#21):
//
//   The CLOSE was a three-character prefix compare on the bytes after a '\n',
//   with nothing checked after it, so any line merely BEGINNING with the fence
//   closed the block. `----` -- a four-dash rule, or the setext underline that
//   makes the line above it an <h2> -- closed a `---` block, and because the
//   scan then resumed three bytes in, the surplus '-' was spliced onto the
//   front of the body, where cmark read it as a list bullet and manufactured an
//   empty list and list_item out of nothing.
//
//   The OPEN demanded a bare fence and rejected a trailing space, which Jekyll
//   (`\A---\s*\n`), gray-matter and python-frontmatter all accept. An invisible
//   space after the opening `---` therefore turned the whole block into body
//   content: `--- \ntitle: x\n---` came back as a thematic break followed by a
//   setext heading whose text is "title: x". The metadata was not merely
//   unparsed, it was silently reclassified as prose.
//
// Exactly three is deliberate, and follows Jekyll, whose
// `\A(---\s*\n.*?\n?)^((---|\.\.\.)\s*$\n?)`m rejects a four-dash line at BOTH
// ends. The other readers were MEASURED rather than assumed (2026-09-07) and
// they do not agree with each other, so "what everyone does" was not available
// as a rule: gray-matter rejects `----` at the open with an explicit guard but
// closes on a bare `str.indexOf('\n---')`, so there `----` DOES close a block
// and leaves the surplus '-' at the head of the content -- precisely the bug
// fixed here. python-frontmatter's boundary is `^-{3,}\s*$`, which takes `----`
// at both ends. Strict-three is the only one of the three that cannot silently
// mangle a body, and it is what duckdb_yaml's read_yaml_frontmatter enforces,
// so the two extensions answer the same about the same file.
static bool IsFenceRun(std::string_view s, size_t line, size_t line_end,
                       char d) {
  if (line_end - line < 3 || s[line] != d || s[line + 1] != d ||
      s[line + 2] != d) {
    return false;
  }
  size_t q = line + 3;
  while (q < line_end && (s[q] == ' ' || s[q] == '\t')) {
    q++;
  }
  return q == line_end;
}

// `...` is YAML's document-END marker. Jekyll closes a `---` block on it
// (`(---|\.\.\.)` above) and so does duckdb_yaml's ExtractFrontmatter, which
// has accepted it all along. This reader did not, so a file closed that way was
// frontmatter to one extension and prose to the other -- and the README points
// users at both over the same file (`read_yaml_frontmatter`, and
// `yaml(md_extract_frontmatter(content))` for the in-process seam). It never
// OPENS a block, and it has no meaning in a `+++` TOML block, hence the flag
// and the `d == '-'` guard.
static bool IsFrontmatterFenceLine(std::string_view s, size_t line,
                                   size_t line_end, char d,
                                   bool allow_document_end) {
  return IsFenceRun(s, line, line_end, d) ||
         (allow_document_end && d == '-' && IsFenceRun(s, line, line_end, '.'));
}

// Linear replacement for R"(^(---|\+\+\+)[
// \t]*\r?\n([\s\S]*?)\r?\n?(\1|\.\.\.)[ \t]*$)", with the `...` alternative
// live only for the `---` dialect. Requires the document to open with a fence
// line, then finds the earliest following fence line. Returns the body between
// them. O(n), no recursion.
//
// `+++` is TOML frontmatter, which Hugo emits by default. It was not recognised
// until 2026-09-01, and the failure was not a missing feature -- it was silent
// CORRUPTION. Unrecognised, the fence fell through to cmark as ordinary prose,
// where softbreak-renders-as-space is correct, so a round-trip flattened
//     +++\ntitle = "x"\ntags = ["a"]\n+++
// into one line. TOML is line-oriented, so the result is no longer parseable by
// anything: the fields are not merely misfiled, they are unrecoverable.
static FrontmatterMatch FindFrontmatterDelimited(std::string_view s, char d) {
  FrontmatterMatch m;
  m.delimiter = d;

  // Opening fence: an optional BOM, then a line that is exactly the fence.
  const size_t b = StringUtil::ByteOrderMarkSize(s);
  const size_t open_eol = s.find('\n', b);
  if (open_eol == std::string::npos) {
    return m;  // a single unterminated line cannot open a block
  }
  size_t open_end = open_eol;
  if (open_end > b && s[open_end - 1] == '\r') {
    open_end--;
  }
  if (!IsFrontmatterFenceLine(s, b, open_end, d,
                              /*allow_document_end=*/false)) {
    return m;
  }
  const size_t body_start = open_eol + 1;

  // Closing fence: the first following line that is exactly the fence. The scan
  // steps line by line from body_start, so the FIRST body line is itself a
  // candidate -- and that is what makes an EMPTY block match.
  //
  // The previous scan looked for a '\n' immediately followed by the fence,
  // starting at body_start. For `---\n---` the '\n' that precedes the closing
  // fence IS the one that terminated the OPENING fence, one byte before
  // body_start, so it was never examined and the block was reported as absent.
  // Jekyll requires exactly that block at the head of a file for the file to be
  // processed at all, and Hugo's `+++\n+++` has the same shape. Reported
  // absent, both fences fell through to cmark: `---\n---` became two thematic
  // breaks and
  // `+++\n+++` became a paragraph of literal plus signs, so the fences leaked
  // into the document body and no metadata block was ever emitted (#21).
  size_t line = body_start;
  while (line <= s.size()) {
    const size_t eol = s.find('\n', line);
    const size_t line_end = (eol == std::string::npos) ? s.size() : eol;
    size_t content_end = line_end;
    if (content_end > line && s[content_end - 1] == '\r') {
      content_end--;
    }
    if (IsFrontmatterFenceLine(s, line, content_end, d,
                               /*allow_document_end=*/true)) {
      // The body ends before the newline separating it from this fence line.
      // When the fence IS the first body line the body is empty, and the two
      // offsets coincide -- do not step back past body_start.
      size_t body_end = line;
      if (body_end > body_start) {
        body_end--;  // the '\n' that ended the last body line
        if (body_end > body_start && s[body_end - 1] == '\r') {
          body_end--;
        }
      }
      m.found = true;
      m.body_start = body_start;
      m.body_len = body_end - body_start;
      // Past the whole closing fence LINE, trailing whitespace included, so a
      // fence written `--- ` does not leave that space behind as the body's
      // first line.
      m.after_close = line_end;
      return m;
    }
    if (eol == std::string::npos) {
      break;
    }
    line = eol + 1;
  }
  return m;
}

// YAML first: `---` is by far the common case, and a document cannot open with
// both fences, so the order is a cost question rather than a precedence one.
static FrontmatterMatch FindFrontmatter(std::string_view s) {
  auto m = FindFrontmatterDelimited(s, '-');
  if (m.found) {
    return m;
  }
  return FindFrontmatterDelimited(s, '+');
}

// NOTE: the hand-rolled pipe-table line scanner that used to live here
// (IsPipeTableLine / IsSeparatorLine / SplitTableCells) was retired in favour
// of cmark-gfm's table extension -- see ExtractTables below (#21).

// cmark-gfm's core-extension registration is NOT thread-safe: it allocates node
// flag bits from a global counter, and two threads entering it at once fail
// with "flag initialization error in cmark_register_node_flag". It was called
// on every parse, from three sites, unguarded -- and DuckDB parallelises across
// rows, so a query parsing several documents raced. Measured at 4 failures in
// 12 runs of a nine-row query: intermittent, so it passed every single-document
// test forever.
//
// Registering exactly once, before any parse can proceed, is what cmark-gfm's
// own documentation requires. A static's initialization also gives the memory
// barrier, so a thread that observes registration as done observes the
// registrations too. Every user of the extensions, in this extension or outside
// it, looks them up here, so this is the only registration.
const CmarkExtensions& GetCmarkExtensions() {
  static const CmarkExtensions extensions = [] {
    cmark_gfm_core_extensions_ensure_registered();
    const auto table = cmark_find_syntax_extension("table");
    return CmarkExtensions{{table, cmark_find_syntax_extension("strikethrough"),
                            cmark_find_syntax_extension("autolink"),
                            cmark_find_syntax_extension("tagfilter"),
                            cmark_find_syntax_extension("tasklist")},
                           {table}};
  }();
  return extensions;
}

static cmark_node* ParseCmark(
  const CmarkArenaScope& arena, std::string_view text,
  int options = CMARK_OPT_DEFAULT,
  std::span<cmark_syntax_extension* const> extensions = {}) {
  cmark_parser* parser = cmark_parser_new_with_mem(options, arena.Mem());
  for (const auto extension : extensions) {
    if (extension) {
      cmark_parser_attach_syntax_extension(parser, extension);
    }
  }
  cmark_parser_feed(parser, text.data(), text.size());
  return cmark_parser_finish(parser);
}

//===--------------------------------------------------------------------===//
// Core Conversion Functions
//===--------------------------------------------------------------------===//

std::string MarkdownToHTML(std::string_view markdown_str,
                           MarkdownFlavor flavor) {
  if (markdown_str.empty()) {
    return "";
  }

  // Same defect as MarkdownToText (#56), with a worse consequence: in HTML the
  // fences do not vanish, they render. The block came out as `<hr />` plus an
  // `<h2>` holding the metadata -- so this did not merely leak text, it
  // FABRICATED A HEADING out of document metadata, and a heading is structure.
  // Fed back through html_to_md_blocks that heading returns as a block,
  // promoting kind='value' metadata into kind='block' content. No mainstream
  // renderer does this: Jekyll and Hugo consume the block, GitHub renders it
  // as a table; none of them underline it into a heading.
  const std::string_view content = StripFrontmatter(markdown_str);
  if (content.empty()) {
    return "";
  }

  const bool gfm = flavor == MarkdownFlavor::GFM;
  const int options =
    gfm ? CMARK_OPT_DEFAULT | CMARK_OPT_GITHUB_PRE_LANG : CMARK_OPT_DEFAULT;
  const CmarkArenaScope arena;
  cmark_node* doc =
    gfm ? ParseCmark(arena, content, options, GetCmarkExtensions().gfm)
        : ParseCmark(arena, content, options);
  const CmarkText html{cmark_render_html(doc, options, nullptr)};

  // cmark can return NULL on allocation failure; guard against constructing
  // a std::string from a NULL pointer (undefined behaviour).
  std::string result(html ? html.get() : "");

  return result;
}

std::string MarkdownToText(std::string_view markdown_str) {
  if (markdown_str.empty()) {
    return "";
  }

  // Strip frontmatter before parsing. cmark has never heard of frontmatter, so
  // it reads the block as CommonMark -- thematic break, paragraph, setext
  // underline -- and rendering to plain text then drops the fences and KEEPS
  // the keys, reintroducing document metadata as body prose (#56). Sharing
  // StripFrontmatter is the point: this function now agrees with
  // ExtractMetadata, read_markdown and sections about what a block is, rather
  // than holding the only dissenting opinion in the extension.
  const std::string_view content = StripFrontmatter(markdown_str);
  if (content.empty()) {
    return "";
  }

  const CmarkArenaScope arena;
  cmark_node* doc = ParseCmark(arena, content);

  // Render as plain text
  const CmarkText text{cmark_render_plaintext(doc, CMARK_OPT_DEFAULT, 0)};

  // Guard against a NULL return (see MarkdownToHTML).
  std::string result(text ? text.get() : "");

  return result;
}

MarkdownMetadata ExtractMetadata(std::string_view markdown_str) {
  MarkdownMetadata metadata;

  // Locate a leading YAML-style frontmatter block with a linear scanner
  // (see FindFrontmatter) instead of a backtracking std::regex.
  auto fm = FindFrontmatter(markdown_str);
  if (fm.found) {
    const std::string_view fm_content =
      markdown_str.substr(fm.body_start, fm.body_len);

    // Line-split key/value, NOT a parser -- see README. The separator follows
    // the fence: YAML writes `key: value`, TOML writes `key = value`. Splitting
    // TOML on ':' matched nothing and returned an empty map, which reads as
    // "this document has no metadata" rather than "this reader does not split
    // this dialect".
    const char separator = (fm.delimiter == '+') ? '=' : ':';
    std::string_view line;
    size_t line_position = 0;
    while (NextLine(fm_content, line_position, line)) {
      auto colon_pos = line.find(separator);
      if (colon_pos != std::string_view::npos) {
        std::string key(line.substr(0, colon_pos));
        std::string value(line.substr(colon_pos + 1));
        absl::StripAsciiWhitespace(&key);
        absl::StripAsciiWhitespace(&value);

        // Remove surrounding quotes if present (guard against empty value)
        if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
          value = value.substr(1, value.length() - 2);
        }

        // Store all fields in custom_fields map
        // No special handling - let users access any field uniformly
        metadata.custom_fields[key] = value;
      }
    }
  }

  return metadata;
}

std::string_view ExtractRawFrontmatter(std::string_view markdown_str) {
  // Linear scan (see FindFrontmatter) instead of a backtracking std::regex.
  auto fm = FindFrontmatter(markdown_str);
  if (fm.found) {
    return markdown_str.substr(fm.body_start, fm.body_len);
  }
  return {};
}

std::string_view StripFrontmatter(std::string_view markdown_str) {
  // Linear scan (see FindFrontmatter) instead of a backtracking std::regex.
  // Faithful to R"(^---\r?\n[\s\S]*?\r?\n---\r?\n*)": strip through the closing
  // "---" plus a single optional '\r' and any following '\n' characters.
  auto fm = FindFrontmatter(markdown_str);
  if (!fm.found) {
    return markdown_str;  // no frontmatter at start, return original
  }
  size_t end = fm.after_close;
  if (end < markdown_str.size() && markdown_str[end] == '\r') {
    end++;
  }
  while (end < markdown_str.size() && markdown_str[end] == '\n') {
    end++;
  }
  return markdown_str.substr(end);
}

// Frontmatter removed, line numbering preserved.
//
// Plain StripFrontmatter renumbers the body from 1, so a link on line 8 of the
// real file comes back reported at line 3 and the caller cannot find it again.
// Adding the removed region's newline count keeps every line_number pointing at
// the original document. Byte offsets still move; nothing downstream reports
// those.
//
// md_stats deliberately uses the PLAIN form instead: its line_count is a
// measurement OF the body, and the offset would re-inflate the very count #58
// fixes.
class BodyKeepingLines {
 public:
  explicit BodyKeepingLines(std::string_view markdown_str)
    : text(StripFrontmatter(markdown_str)),
      line_offset(static_cast<idx_t>(absl::c_count(
        markdown_str.substr(0, markdown_str.size() - text.size()), '\n'))) {}

  std::string_view View() const { return text; }
  idx_t LineOffset() const { return line_offset; }

 private:
  std::string_view text;
  idx_t line_offset;
};

//! Calls visit for every node of a document, a parent before its children
template<typename F>
static void ForEachNode(cmark_node* root, F visit) {
  cmark_iter* iter = cmark_iter_new(root);
  for (auto event = cmark_iter_next(iter); event != CMARK_EVENT_DONE;
       event = cmark_iter_next(iter)) {
    if (event == CMARK_EVENT_ENTER) {
      visit(cmark_iter_get_node(iter));
    }
  }
}

//! The same for what follows the frontmatter, with the line of every node in
//! the whole document
template<typename F>
static void ForEachBodyNode(
  const BodyKeepingLines& body, F visit,
  std::span<cmark_syntax_extension* const> extensions = {}) {
  if (body.View().empty()) {
    return;
  }
  const CmarkArenaScope arena;
  ForEachNode(ParseCmark(arena, body.View(), CMARK_OPT_DEFAULT, extensions),
              [&](cmark_node* node) {
                visit(node,
                      static_cast<idx_t>(cmark_node_get_start_line(node)) +
                        body.LineOffset());
              });
}

// Structural counts taken from cmark's AST, for CalculateStats(...,
// exact=true). Parsed with CMARK_OPT_DEFAULT and no extensions registered,
// which is exactly what ExtractLinks and ExtractCodeBlocks do -- that is the
// point: in exact mode md_stats must agree with md_extract_links /
// md_extract_code_blocks rather than give a second opinion on the same
// document.
static void CountStructuralNodes(std::string_view markdown_str,
                                 MarkdownStats& stats) {
  stats.heading_count = 0;
  stats.code_block_count = 0;
  stats.link_count = 0;
  if (markdown_str.empty()) {
    return;
  }

  const CmarkArenaScope arena;
  ForEachNode(ParseCmark(arena, markdown_str), [&](cmark_node* node) {
    switch (cmark_node_get_type(node)) {
      case CMARK_NODE_HEADING:
        stats.heading_count++;
        break;
      case CMARK_NODE_CODE_BLOCK:
        stats.code_block_count++;
        break;
      case CMARK_NODE_LINK:
        // Deliberately not CMARK_NODE_IMAGE: an image is not a link. The
        // scanner counting them was one of the divergences in #21.
        stats.link_count++;
        break;
      default:
        break;
    }
  });
}

MarkdownStats CalculateStats(std::string_view markdown_str_in, bool exact) {
  MarkdownStats stats = {};

  // Skip a leading BOM before counting anything: it is an encoding marker,
  // not a character of the document, and cmark does not see it either (#21).
  const std::string_view after_bom =
    markdown_str_in.substr(StringUtil::ByteOrderMarkSize(markdown_str_in));

  // #58: frontmatter is document METADATA, not body prose. Counting it made
  // word_count/char_count/line_count -- and reading_time_minutes, derived from
  // word_count -- wrong by the size of the metadata block. The PLAIN strip is
  // correct here: these are measurements of the body, so the padded variant
  // would re-inflate line_count. One point covers everything below, including
  // CountStructuralNodes (its only caller), which keeps md_stats(doc, true)
  // agreeing with md_extract_links / md_extract_code_blocks.
  const std::string_view markdown_str = StripFrontmatter(after_bom);

  // Word count (approximate)
  idx_t words = 0;
  bool in_word = false;
  for (const char c : markdown_str) {
    const bool is_space = c == ' ' || (c >= '\t' && c <= '\r');
    words += !is_space && !in_word;
    in_word = !is_space;
  }
  stats.word_count = words;

  stats.char_count =
    simdutf::count_utf8(markdown_str.data(), markdown_str.size());
  stats.line_count =
    markdown_str.ends_with('\n') || markdown_str.ends_with('\r') ? 1 : 0;
  size_t line_position = 0;
  std::string_view line;
  while (NextLine(markdown_str, line_position, line)) {
    stats.line_count++;
  }

  // Exact mode: the three structural counts come from cmark's AST instead of
  // the scanners below. Everything above (word/char/line) is textual and the
  // same either way; reading_time_minutes is derived from word_count at the
  // end, so it is unaffected too.
  if (exact) {
    CountStructuralNodes(markdown_str, stats);
    stats.reading_time_minutes = static_cast<double>(stats.word_count) / 200.0;
    return stats;
  }

  // Count headings (#17: this previously returned 0 unless the document
  // *opened* with a heading -- a single-pass `^#{1,6}` only anchors at string
  // start). Scan line-by-line, skipping fenced code blocks. Regex-free,
  // matching this file's linear-scanning convention (#22, ReDoS hardening).
  stats.heading_count = 0;
  {
    bool in_fence = false;
    size_t position = 0;
    std::string_view heading_line;
    while (NextLine(markdown_str, position, heading_line)) {
      if (IsCodeFenceLine(heading_line)) {
        in_fence = !in_fence;
        continue;
      }
      if (in_fence) {
        continue;
      }
      // Heading line: 1-6 '#' at column 0 then a space or tab.
      size_t h = 0;
      while (h < heading_line.size() && heading_line[h] == '#') {
        h++;
      }
      if (h >= 1 && h <= 6 && h < heading_line.size() &&
          (heading_line[h] == ' ' || heading_line[h] == '\t')) {
        stats.heading_count++;
      }
    }
  }

  // Count code fences ("```"); pairs of fences == code blocks.
  {
    idx_t fence_count = 0;
    size_t pos = 0;
    while ((pos = markdown_str.find("```", pos)) != std::string_view::npos) {
      fence_count++;
      pos += 3;
    }
    stats.code_block_count = fence_count / 2;  // Opening and closing
  }

  // Count inline links. Linear replacement for R"(\[([^\]]+)\]\([^)]+\))":
  // non-overlapping "[" non-"]"+ "]" "(" non-")"+ ")".
  stats.link_count = 0;
  {
    const std::string_view s = markdown_str;
    size_t i = 0;
    size_t n = s.size();
    while (i < n) {
      if (s[i] != '[') {
        i++;
        continue;
      }
      size_t j = i + 1;
      while (j < n && s[j] != ']') {
        j++;
      }
      if (j >= n || j == i + 1) {  // no closing ']' or empty label
        i++;
        continue;
      }
      if (j + 1 >= n || s[j + 1] != '(') {
        i++;
        continue;
      }
      size_t k = j + 2;
      while (k < n && s[k] != ')') {
        k++;
      }
      if (k >= n || k == j + 2) {  // no closing ')' or empty target
        i++;
        continue;
      }
      stats.link_count++;
      i = k + 1;  // non-overlapping: resume past the match
    }
  }

  // Estimate reading time (200 words per minute average)
  stats.reading_time_minutes = static_cast<double>(stats.word_count) / 200.0;

  return stats;
}

//===--------------------------------------------------------------------===//
// Section Parsing
//===--------------------------------------------------------------------===//

static std::string SectionSlug(std::string_view heading_text) {
  std::string id = absl::AsciiStrToLower(heading_text);

  // Linear replacement for the three std::regex passes that previously ran
  // on (untrusted, possibly large) heading text:
  //   1. R"([^a-z0-9\-_])" -> "-"   (replace disallowed chars with '-')
  //   2. R"(-+)"           -> "-"   (collapse consecutive hyphens)
  //   3. R"(^-+|-+$)"      -> ""    (trim leading/trailing hyphens)
  {
    std::string out;
    out.reserve(id.size());
    bool prev_dash = false;
    for (char c : id) {
      bool keep = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                  c == '-' || c == '_';
      char oc = keep ? c : '-';
      if (oc == '-') {
        if (!prev_dash) {
          out += '-';
        }
        prev_dash = true;
      } else {
        out += oc;
        prev_dash = false;
      }
    }
    size_t b = out.find_first_not_of('-');
    if (b == std::string::npos) {
      id.clear();
    } else {
      size_t e = out.find_last_not_of('-');
      id = out.substr(b, e - b + 1);
    }
  }

  return id;
}

std::string GenerateSectionId(std::string_view heading_text,
                              SectionIdCounts& id_counts) {
  auto id = SectionSlug(heading_text);
  const auto it = id_counts.find(id);
  if (it != id_counts.end()) {
    const auto slug = absl::StrCat(id, "-");
    auto& suffix = it->second;
    do {
      id = absl::StrCat(slug, ++suffix);
    } while (id_counts.count(id));
  }
  id_counts.emplace(id, 0);
  return id;
}

void CheckContentMode(std::string_view content_mode) {
  if (content_mode != "minimal" && content_mode != "full" &&
      content_mode != "smart") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("content_mode must be 'minimal', 'full', or 'smart', got: ",
              content_mode));
  }
}

std::vector<MarkdownSection> ParseSections(std::string_view markdown_str,
                                           int32_t min_level, int32_t max_level,
                                           bool include_content,
                                           std::string_view content_mode,
                                           idx_t max_content_length) {
  // Use the new cmark-based ExtractSections function instead of regex parsing
  return ExtractSections(markdown_str, min_level, max_level, include_content,
                         content_mode, max_content_length);
}

std::string ExtractSection(std::string_view markdown_str,
                           std::string_view section_id,
                           bool include_subsections) {
  // Parse sections with content using appropriate mode
  const std::string_view mode = include_subsections ? "full" : "minimal";
  auto sections = ParseSections(markdown_str, 1, 6, true, mode, 0);

  for (const auto& section : sections) {
    if (section.id == section_id) {
      return std::string(section.content);
    }
  }

  return "";  // Section not found
}

//===--------------------------------------------------------------------===//
// Content Extraction
//===--------------------------------------------------------------------===//

static std::string_view FenceLanguage(std::string_view info) {
  return info.substr(0, info.find(' '));
}

std::vector<CodeBlock> ExtractCodeBlocks(std::string_view markdown_str,
                                         const std::string& language_filter) {
  std::vector<CodeBlock> code_blocks;
  ForEachBodyNode(BodyKeepingLines(markdown_str), [&](cmark_node* node,
                                                      idx_t line) {
    if (cmark_node_get_type(node) != CMARK_NODE_CODE_BLOCK) {
      return;
    }
    const auto info = absl::NullSafeStringView(cmark_node_get_fence_info(node));
    const auto language = FenceLanguage(info);
    if (language_filter.empty() ||
        absl::EqualsIgnoreCase(language, language_filter)) {
      code_blocks.push_back({
        .language = std::string(language),
        .code =
          std::string(absl::NullSafeStringView(cmark_node_get_literal(node))),
        .line_number = line,
        .info_string = std::string(info),
      });
    }
  });
  return code_blocks;
}

static std::string RenderNodeContent(cmark_node* node);

static std::vector<size_t> LineStarts(std::string_view text) {
  std::vector<size_t> starts{0};
  for (size_t i = 0; i < text.size(); i++) {
    if (text[i] == '\n' ||
        (text[i] == '\r' && (i + 1 == text.size() || text[i + 1] != '\n'))) {
      starts.push_back(i + 1);
    }
  }
  return starts;
}

static std::string_view SourceSpan(std::string_view text,
                                   std::span<const size_t> line_starts,
                                   cmark_node* first, cmark_node* last) {
  const auto begin_line = static_cast<size_t>(cmark_node_get_start_line(first));
  const auto end_line = static_cast<size_t>(cmark_node_get_end_line(last));
  if (begin_line == 0 || begin_line > line_starts.size() ||
      end_line < begin_line) {
    return std::string_view();
  }
  const size_t begin = line_starts[begin_line - 1];
  const size_t end =
    end_line < line_starts.size() ? line_starts[end_line] : text.size();
  return text.substr(begin, end - begin);
}

std::vector<MarkdownSection> ExtractSections(std::string_view markdown_str,
                                             int32_t min_level,
                                             int32_t max_level,
                                             bool include_content,
                                             std::string_view content_mode,
                                             idx_t max_content_length) {
  CheckContentMode(content_mode);
  std::vector<MarkdownSection> sections;
  SectionIdCounts id_counts;
  const bool minimal = content_mode == "minimal";
  const bool smart = content_mode == "smart";

  if (markdown_str.empty()) {
    return sections;
  }

  // Strip frontmatter before parsing - cmark-gfm interprets --- as setext
  // heading
  const BodyKeepingLines body(markdown_str);
  const std::string_view content = body.View();
  const auto frontmatter_lines = body.LineOffset();

  // Default max_content_length for smart mode
  idx_t effective_max_length =
    max_content_length > 0 ? max_content_length : 2000;

  const CmarkArenaScope arena;
  cmark_node* doc = ParseCmark(arena, content);
  if (!doc) {
    THROW_SQL_ERROR(ERR_MSG("Failed to parse markdown document"));
  }

  const std::vector<size_t> line_starts =
    include_content ? LineStarts(content) : std::vector<size_t>();
  std::vector<cmark_node*> heading_nodes;
  std::vector<int32_t> heading_levels;  // Track levels for all headings

  // First pass: collect all heading nodes (including those outside min/max
  // range for reference)
  cmark_node* node = cmark_node_first_child(doc);
  while (node) {
    cmark_node* child = nullptr;
    if (cmark_node_get_type(node) == CMARK_NODE_HEADING) {
      heading_nodes.push_back(node);
      heading_levels.push_back(cmark_node_get_heading_level(node));
    } else {
      child = cmark_node_first_child(node);
      if (child && (cmark_node_get_type(child) & CMARK_NODE_TYPE_MASK) !=
                     CMARK_NODE_TYPE_BLOCK) {
        child = nullptr;
      }
    }
    if (child) {
      node = child;
      continue;
    }
    while (node != doc && !cmark_node_next(node)) {
      node = cmark_node_parent(node);
    }
    node = node == doc ? nullptr : cmark_node_next(node);
  }
  std::vector<std::string> heading_titles;
  std::vector<std::string> heading_ids;
  heading_titles.reserve(heading_nodes.size());
  heading_ids.reserve(heading_nodes.size());
  for (const auto heading : heading_nodes) {
    heading_titles.push_back(RenderNodeContent(heading));
    heading_ids.push_back(GenerateSectionId(heading_titles.back(), id_counts));
  }
  std::vector<size_t> open_sections;

  // Second pass: process headings and extract content
  for (size_t i = 0; i < heading_nodes.size(); ++i) {
    cmark_node* heading = heading_nodes[i];
    int32_t level = heading_levels[i];

    // Skip headings outside the requested range
    if (level < min_level || level > max_level) {
      continue;
    }

    MarkdownSection section;

    // Get heading properties
    section.level = level;
    section.start_line = cmark_node_get_start_line(heading);
    section.end_line = cmark_node_get_end_line(heading);

    section.title = std::move(heading_titles[i]);
    section.id = std::move(heading_ids[i]);

    // Find parent section and build section path
    while (!open_sections.empty() &&
           sections[open_sections.back()].level >= section.level) {
      open_sections.pop_back();
    }
    section.parent_id = "";
    section.section_path = section.id;
    if (!open_sections.empty()) {
      const auto& parent = sections[open_sections.back()];
      section.parent_id = parent.id;
      section.section_path = absl::StrCat(parent.section_path, "/", section.id);
    }

    // Find the stopping point based on content_mode (needed for end_line and
    // content extraction)
    cmark_node* stop_node = nullptr;
    idx_t stop_line = 0;

    for (size_t j = i + 1; j < heading_nodes.size(); ++j) {
      int32_t next_level = heading_levels[j];

      if (minimal) {
        // Stop at ANY next heading
        stop_node = heading_nodes[j];
        stop_line = cmark_node_get_start_line(stop_node) - 1;
        break;
      } else {
        // "full" or "smart": stop at same-or-higher level heading
        if (next_level <= section.level) {
          stop_node = heading_nodes[j];
          stop_line = cmark_node_get_start_line(stop_node) - 1;
          break;
        }
      }
    }

    // Update end_line based on stop point or document end for last section
    if (stop_line > 0) {
      section.end_line = stop_line;
    } else {
      // No next heading found -- extend to end of document
      idx_t doc_end = cmark_node_get_end_line(doc);
      section.end_line = std::max(section.end_line, doc_end);
    }

    if (include_content) {
      cmark_node* first = cmark_node_next(heading);
      cmark_node* last = nullptr;
      cmark_node* last_immediate = nullptr;
      bool found_subsection = false;
      for (cmark_node* current = first; current;
           current = cmark_node_next(current)) {
        if (cmark_node_get_type(current) == CMARK_NODE_HEADING) {
          const int32_t current_level = cmark_node_get_heading_level(current);
          if (minimal || current_level <= section.level) {
            break;
          }
          if (smart && !found_subsection) {
            last_immediate = last;
            found_subsection = true;
          }
        }
        if (current == stop_node) {
          break;
        }
        last = current;
      }
      const std::string_view content_text =
        last ? SourceSpan(content, line_starts, first, last)
             : std::string_view();

      // Apply smart mode truncation if needed
      if (smart && content_text.length() > effective_max_length) {
        // Build smart content with subsection references
        std::string smart_content;
        const std::string_view immediate_content =
          last_immediate
            ? SourceSpan(content, line_starts, first, last_immediate)
            : std::string_view();

        if (!immediate_content.empty()) {
          smart_content = immediate_content;
        } else {
          // Truncate at max_length with indicator
          auto cut = effective_max_length;
          while (cut > 0 &&
                 irs::utf8_utils::IsContinuation(content_text[cut])) {
            cut--;
          }
          auto truncated = content_text.substr(0, cut);
          // Find last complete word/line
          size_t last_newline = truncated.rfind('\n');
          if (last_newline != std::string_view::npos &&
              last_newline > effective_max_length / 2) {
            truncated = truncated.substr(0, last_newline);
          }
          smart_content = truncated;
        }

        // Add subsection references
        for (size_t j = i + 1; j < heading_nodes.size(); ++j) {
          int32_t sub_level = heading_levels[j];
          if (sub_level <= section.level) {
            break;  // Reached end of subsections
          }
          if (sub_level == section.level + 1) {
            absl::StrAppend(&smart_content, "\n... (see #", heading_ids[j],
                            ")\n");
          }
        }

        section.OwnContent(std::move(smart_content));
      } else {
        section.content = content_text;
      }
    }

    section.start_line += frontmatter_lines;
    section.end_line += frontmatter_lines;
    sections.push_back(std::move(section));
    open_sections.push_back(sections.size() - 1);
  }

  return sections;
}

//===--------------------------------------------------------------------===//
// Block-Level Document Parsing
//===--------------------------------------------------------------------===//

// Helper to render a node's content as plain text
static std::string RenderNodeContent(cmark_node* node) {
  const CmarkText text{cmark_render_plaintext(node, CMARK_OPT_DEFAULT, 0)};
  if (!text) {
    return "";
  }
  std::string result(text.get());
  result.erase(result.find_last_not_of("\r\n") + 1);
  return result;
}

// Maximum inline-nesting depth walked by GetInlineText. Far above any
// legitimate document; guards against unbounded recursion (stack overflow) on
// adversarially deep nesting.
static constexpr int MAX_INLINE_DEPTH = 1000;

namespace {

bool IsAutolink(std::string_view address) {
  const auto scheme = address.substr(0, address.find(':'));
  return scheme.size() > 1 && scheme.size() <= 32 &&
         scheme.size() < address.size() &&
         absl::ascii_isalpha(scheme.front()) &&
         absl::c_all_of(
           scheme,
           [](char c) {
             return absl::ascii_isalnum(c) || c == '+' || c == '.' || c == '-';
           }) &&
         absl::c_none_of(
           address,
           [](char c) {
             return absl::ascii_isspace(c) || absl::ascii_iscntrl(c) ||
                    c == '<' || c == '>';
           });
}

bool IsLineBreak(cmark_node* node) {
  if (cmark_node_get_type(node) != CMARK_NODE_HTML_INLINE) {
    return cmark_node_get_type(node) == CMARK_NODE_LINEBREAK;
  }
  const std::string_view tag = cmark_node_get_literal(node);
  return absl::EqualsIgnoreCase(tag, "<br>") ||
         absl::EqualsIgnoreCase(tag, "<br/>") ||
         absl::EqualsIgnoreCase(tag, "<br />");
}

enum class InlineText : uint8_t {
  Plain,
  WithLinks,
  LinkLabel,
};

// Flatten a node's inline children to a string.
//
// Formatting that carries no information beyond its text -- emphasis, strong,
// code spans, strikethrough -- is dropped, so `**bold**` becomes `bold`. Nodes
// that carry a URL are NOT dropped: a link or an image is written back out in
// markdown form, because the URL cannot be recovered from the text and losing
// it silently is a data loss, not a formatting choice (#21). A cell holding
// `[DuckDB](https://duckdb.org)` therefore still yields
// `[DuckDB](https://duckdb.org)`, byte for byte what v1.5.2 produced from the
// raw source.
//
// Autolinks: cmark represents `<https://x>` as a link whose text equals its
// URL, which is indistinguishable from an explicitly written
// `[https://x](https://x)`. That shape is emitted as `<https://x>` -- lossless
// either way, and the form the source is usually written in.
std::string GetInlineText(cmark_node* node, InlineText form, int depth = 0) {
  if (depth > MAX_INLINE_DEPTH) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Markdown inline nesting exceeds maximum supported depth (",
              MAX_INLINE_DEPTH, ")"));
  }
  std::string result;
  cmark_node* child = cmark_node_first_child(node);
  while (child) {
    cmark_node_type type = cmark_node_get_type(child);
    if (type == CMARK_NODE_TEXT || type == CMARK_NODE_CODE) {
      const char* literal = cmark_node_get_literal(child);
      if (literal) {
        result += form == InlineText::LinkLabel ? EscapeMarkdownLabel(literal)
                                                : literal;
      }
    } else if (type == CMARK_NODE_SOFTBREAK) {
      result += ' ';
    } else if (IsLineBreak(child)) {
      result += '\n';
    } else if (form != InlineText::Plain &&
               (type == CMARK_NODE_LINK || type == CMARK_NODE_IMAGE)) {
      const char* url_c = cmark_node_get_url(child);
      const char* title_c = cmark_node_get_title(child);
      const std::string_view url = url_c ? url_c : "";
      const std::string_view title = title_c ? title_c : "";
      const std::string label =
        GetInlineText(child, InlineText::LinkLabel, depth + 1);
      if (type == CMARK_NODE_IMAGE) {
        AppendImage(result, label, url, title);
      } else {
        AppendLink(result, label, url, title);
      }
    } else {
      // Emphasis, strong, strikethrough, and anything else whose text is
      // its whole content: recurse and keep only the text.
      result += GetInlineText(child, form, depth + 1);
    }
    child = cmark_node_next(child);
  }
  return result;
}

std::string CellText(cmark_node* cell) {
  return GetInlineText(cell, InlineText::WithLinks);
}

MarkdownTable ReadGfmTable(
  cmark_node* node,
  absl::FunctionRef<std::string(cmark_node*)> read_cell = CellText) {
  MarkdownTable table;
  table.line_number = 0;
  table.num_columns =
    static_cast<idx_t>(cmark_gfm_extensions_get_table_columns(node));

  table.alignments.assign(table.num_columns, "none");
  uint8_t* align = cmark_gfm_extensions_get_table_alignments(node);
  if (align) {
    for (idx_t c = 0; c < table.num_columns; c++) {
      switch (align[c]) {
        case 'c':
          table.alignments[c] = "center";
          break;
        case 'r':
          table.alignments[c] = "right";
          break;
        case 'l':
          table.alignments[c] = "left";
          break;
        default:
          break;
      }
    }
  }

  for (cmark_node* row = cmark_node_first_child(node); row;
       row = cmark_node_next(row)) {
    // cmark-gfm reports the header row as "table_header" in some
    // builds and as "table_row" with the is_header flag in others.
    const char* row_type = cmark_node_get_type_string(row);
    if (!row_type || (strcmp(row_type, "table_row") != 0 &&
                      strcmp(row_type, "table_header") != 0)) {
      continue;
    }
    const bool is_header =
      cmark_gfm_extensions_get_table_row_is_header(row) != 0 ||
      strcmp(row_type, "table_header") == 0;

    std::vector<std::string> cells;
    for (cmark_node* cell = cmark_node_first_child(row); cell;
         cell = cmark_node_next(cell)) {
      const char* cell_type = cmark_node_get_type_string(cell);
      if (!cell_type || strcmp(cell_type, "table_cell") != 0) {
        continue;
      }
      cells.push_back(read_cell(cell));
    }
    // cmark already normalises a row to the table's column count, but a
    // short row is padded here as well so the invariant holds for any
    // input.
    while (cells.size() < table.num_columns) {
      cells.emplace_back("");
    }

    if (is_header && table.headers.empty()) {
      table.headers = std::move(cells);
    } else {
      table.rows.push_back(std::move(cells));
    }
  }

  // A GFM table always has a header row; fall back to the column count if
  // cmark ever reports one without.
  if (table.headers.empty()) {
    table.headers.assign(table.num_columns, "");
  }
  table.num_rows = table.rows.size();
  return table;
}

constexpr std::string_view kBlanks = " \t";

const ByteSet kLineEnds("\r\n");
const ByteSet kAddressSpecials = [] {
  ByteSet specials(" ()<>\\&\x7F");
  specials.AddRange('\0', '\x1F');
  return specials;
}();
const ByteSet kBrackets("[]");
const ByteSet kCodeSpanSpecials("` \r\n");
const ByteSet kHeadingSpecials("#\r\n");
const ByteSet kLineStartMarkup(" \t0123456789#-=+|:[>~");
const ByteSet kTextMarkup("\\`*_[]<&\r\n");
const ByteSet kAddressMarkup("\\&\r\n");
const ByteSet kEnclosedAddressMarkup("\\&<>\r\n");
const ByteSet kTitleMarkup("\\&\"\r\n");

bool IsBalanced(std::string_view text, char open, char close) {
  int64_t depth = 0;
  for (const char c : text) {
    depth += int64_t(c == open) - int64_t(c == close);
    if (depth < 0) {
      return false;
    }
  }
  return depth == 0;
}

bool IsEntity(std::string_view text, idx_t at) {
  const auto name = text.substr(at + 1);
  const auto end = absl::c_find_if_not(
    name, [](char c) { return absl::ascii_isalnum(c) || c == '#'; });
  return end != name.end() && *end == ';';
}

bool IsTextMarkup(std::string_view text, idx_t at, bool brackets) {
  const char next = at + 1 < text.size() ? text[at + 1] : '\0';
  switch (text[at]) {
    case '_':
      return at == 0 || !absl::ascii_isalnum(text[at - 1]) ||
             !absl::ascii_isalnum(next);
    case '<':
      return absl::ascii_isalpha(next) || next == '/' || next == '!' ||
             next == '?';
    case '&':
      return IsEntity(text, at);
    case '[':
    case ']':
      return brackets;
    default:
      return true;
  }
}

idx_t FindBlockMarker(std::string_view text) {
  const auto line = text.substr(0, text.find_first_of("\r\n"));
  const auto word = line.substr(0, line.find_first_of(kBlanks));
  const auto digits =
    std::min(word.find_first_not_of("0123456789"), word.size());
  const auto after_digits = word.substr(digits);
  if (digits > 0 && digits < 10 &&
      (after_digits == "." || after_digits == ")")) {
    return digits;
  }
  const bool is_heading =
    word.size() <= 6 && word.find_first_not_of('#') == std::string_view::npos;
  const bool is_rule =
    line.find_first_not_of("-=+|: \t") == std::string_view::npos;
  const bool is_definition =
    word.starts_with('[') && !word.starts_with("[^") && line.contains("]:");
  const bool is_marker = is_heading || is_rule || is_definition ||
                         word == "-" || word == "+" || word.starts_with('>') ||
                         word.starts_with("~~~");
  return is_marker && !word.empty() ? 0 : std::string_view::npos;
}

idx_t WriteLineStart(char*& out, std::string_view text) {
  const auto indent =
    text.substr(0, std::min(text.find_first_not_of(kBlanks), text.size()));
  const bool is_code = indent.size() > 3 || indent.contains('\t');
  out = absl::c_copy(is_code ? std::string_view(" ") : indent, out);
  const auto line = text.substr(indent.size());
  const auto marker = FindBlockMarker(line);
  if (marker == std::string_view::npos) {
    return indent.size();
  }
  out = absl::c_copy(line.substr(0, marker), out);
  *out++ = '\\';
  *out++ = line[marker];
  return indent.size() + marker + 1;
}

idx_t JoinLines(std::string_view text, idx_t at, const char* begin, char*& out,
                char separator) {
  while (out != begin && absl::ascii_isblank(out[-1])) {
    out--;
  }
  *out++ = separator;
  return std::min(text.find_first_not_of(" \t\r\n", at), text.size());
}

void AppendEscaped(std::string& out, std::string_view text,
                   const ByteSet& markup) {
  static constexpr std::string_view kAmpersand = "&amp;";
  if (!markup.In(text)) {
    out += text;
    return;
  }
  const auto at = out.size();
  out.resize_and_overwrite(
    at + kAmpersand.size() * text.size(), [&](char* data, size_t) {
      const char* end =
        RewriteSpecials(data + at, text, markup, [&](char*& cursor, idx_t i) {
          if (text[i] == '\r' || text[i] == '\n') {
            return JoinLines(text, i, data + at, cursor, ' ');
          }
          if (text[i] == '&') {
            cursor = absl::c_copy(
              IsEntity(text, i) ? kAmpersand : text.substr(i, 1), cursor);
          } else {
            *cursor++ = '\\';
            *cursor++ = text[i];
          }
          return i + 1;
        });
      return static_cast<size_t>(end - data);
    });
}

std::string MarkdownFence(std::string_view code, char mark, idx_t shortest) {
  if (!code.contains(mark)) {
    return std::string(shortest, mark);
  }
  idx_t longest_run = 0;
  idx_t run = 0;
  for (const char c : code) {
    run = c == mark ? run + 1 : 0;
    longest_run = std::max(longest_run, run);
  }
  return std::string(std::max(shortest, longest_run + 1), mark);
}

void AppendLabelAndTarget(std::string& out, std::string_view label,
                          std::string_view address, std::string_view title) {
  if (title.empty() && !kAddressSpecials.In(address)) {
    absl::StrAppend(&out, "[", label, "](", address, ")");
    return;
  }
  const bool enclosed =
    address.starts_with('<') || (address.empty() && !title.empty()) ||
    !IsBalanced(address, '(', ')') || absl::c_any_of(address, [](char c) {
      return absl::ascii_isspace(c) || absl::ascii_iscntrl(c);
    });
  absl::StrAppend(&out, "[", label, enclosed ? "](<" : "](");
  AppendEscaped(out, address,
                enclosed ? kEnclosedAddressMarkup : kAddressMarkup);
  if (enclosed) {
    out += '>';
  }
  if (!title.empty()) {
    out += " \"";
    AppendEscaped(out, title, kTitleMarkup);
    out += '"';
  }
  out += ')';
}

}  // namespace

void AppendLink(std::string& out, std::string_view label,
                std::string_view address, std::string_view title) {
  if (title.empty() && label.size() >= address.size() && IsAutolink(address) &&
      label == EscapeMarkdownLabel(address)) {
    absl::StrAppend(&out, "<", address, ">");
    return;
  }
  AppendLabelAndTarget(out, label, address, title);
}

void AppendImage(std::string& out, std::string_view label,
                 std::string_view address, std::string_view title) {
  out += '!';
  AppendLabelAndTarget(out, label, address, title);
}

void AppendCodeSpan(std::string& out, std::string_view code) {
  if (!kCodeSpanSpecials.In(code)) {
    absl::StrAppend(&out, "`", code, "`");
    return;
  }
  const auto fence = MarkdownFence(code, '`', 1);
  const bool is_blank = code.find_first_not_of(' ') == std::string_view::npos;
  const bool padded = fence.size() > 1 ||
                      (!is_blank && code.front() == ' ' && code.back() == ' ');
  const std::string_view padding = padded ? " " : "";
  absl::StrAppend(&out, fence, padding);
  AppendEscaped(out, code, kLineEnds);
  absl::StrAppend(&out, padding, fence);
}

void AppendCodeBlock(std::string& out, std::string_view info,
                     std::string_view code) {
  const bool tildes = info.contains('`');
  const auto fence = MarkdownFence(code, tildes ? '~' : '`', 3);
  absl::StrAppend(&out, fence, tildes ? " " : "");
  AppendEscaped(out, info, kAddressMarkup);
  absl::StrAppend(&out, "\n", code, code.empty() ? "" : "\n", fence, "\n\n");
}

void AppendHeading(std::string& out, idx_t level, std::string_view content) {
  content = absl::StripTrailingAsciiWhitespace(content);
  const auto marks = std::string_view("######").substr(0, level);
  if (!kHeadingSpecials.In(content)) {
    absl::StrAppend(&out, marks, " ", content, "\n\n");
    return;
  }
  absl::StrAppend(&out, marks, " ");
  AppendEscaped(out, content, kLineEnds);
  const auto text_end = out.find_last_not_of('#');
  if (text_end + 1 < out.size() && absl::ascii_isblank(out[text_end])) {
    out.insert(out.size() - 1, 1, '\\');
  }
  out += "\n\n";
}

// True if `container`'s inline content is a single plain-text run (or empty),
// in which case `text` holds it and no structured decomposition is needed.
// Whether a text run holds a character that would be re-parsed as markup.
//
// cmark DECODES backslash escapes, so `\#` reaches us as a text node holding
// `#` and the escape is unrecoverable from the node alone. The writer can
// re-escape an inline TEXT element, but not a block's `content`: after
// absorption that field holds RENDERED MARKDOWN -- the writer assembles child
// output into it -- so escaping there would destroy the writer's own markup.
//
// So the choice is the READER's. A run with nothing significant in it goes in
// `content`, which is compact and what most prose is. A run carrying a special
// goes to an inline child instead, where the writer will escape it correctly.
// Same information either way; only the representation differs.
bool NeedsMarkdownEscape(std::string_view text, bool line_start) {
  return text.starts_with('#') || text.starts_with('>') ||
         (!IsPlainMarkdown(text, line_start) &&
          (kBrackets.In(text) || EscapeMarkdownText(text, line_start) != text));
}

bool IsPlainMarkdown(std::string_view text, bool line_start) {
  return !kTextMarkup.In(text) &&
         !(line_start && kLineStartMarkup.In(text.substr(0, 1)));
}

namespace {

bool IsLinkedDomain(std::string_view text) {
  const auto end = absl::c_find_if(text, [](char c) {
    return absl::ascii_isspace(c) ||
           (absl::ascii_ispunct(c) && c != '-' && c != '_' && c != '.');
  });
  auto domain = text.substr(0, end - text.begin());
  if (domain.empty() || absl::ascii_ispunct(domain.front())) {
    return false;
  }
  if (absl::c_count(domain, '.') > 10) {
    return true;
  }
  const auto host = domain.rfind('.', domain.rfind('.') - 1);
  return !domain.substr(host < domain.size() ? host : 0).contains('_');
}

class BareLinks {
 public:
  BareLinks(std::string_view text, bool reads_brackets)
    : _text{text}, _reads_brackets{reads_brackets} {}

  bool Contains(idx_t at) {
    if (at >= _word_end) {
      ReadWordAround(at);
    }
    return _link <= at;
  }

 private:
  static bool EndsWord(char c) { return absl::ascii_isspace(c) || c == '<'; }

  void ReadWordAround(idx_t at) {
    _link = std::string_view::npos;
    auto from = at;
    while (from > _word_end && !EndsWord(_text[from - 1])) {
      --from;
    }
    _word_end = at + 1;
    if (EndsWord(_text[at])) {
      return;
    }
    while (_word_end < _text.size() && !EndsWord(_text[_word_end])) {
      ++_word_end;
    }
    const auto word = _text.substr(0, _word_end);
    while (true) {
      const auto www = word.find("www.", from);
      const auto colon = word.find("://", from);
      const auto found = std::min(www, colon);
      if (found == std::string_view::npos) {
        return;
      }
      auto link = found;
      auto domain = found;
      bool starts = false;
      if (found == www) {
        starts = found == 0 || absl::ascii_isspace(word[found - 1]) ||
                 absl::StrContains("*_~(", word[found - 1]);
      } else {
        while (link > from && absl::ascii_isalpha(word[link - 1])) {
          --link;
        }
        const auto scheme = word.substr(link, colon - link);
        starts = absl::EqualsIgnoreCase(scheme, "https") ||
                 absl::EqualsIgnoreCase(scheme, "http") ||
                 absl::EqualsIgnoreCase(scheme, "ftp");
        domain += 3;
      }
      if (starts && IsLinkedDomain(word.substr(domain)) &&
          !IsInBrackets(link)) {
        _link = link;
        return;
      }
      from = found + 3;
    }
  }

  bool IsInBrackets(idx_t at) {
    if (!_reads_brackets) {
      return false;
    }
    for (; _counted < at; ++_counted) {
      if (_text[_counted] == '[') {
        ++_open;
      } else if (_text[_counted] == ']' && _open != 0) {
        --_open;
      }
    }
    return _open != 0;
  }

  const std::string_view _text;
  const bool _reads_brackets;
  idx_t _link = std::string_view::npos;
  idx_t _word_end = 0;
  idx_t _counted = 0;
  idx_t _open = 0;
};

std::string EscapeMarkdown(std::string_view text, bool line_start,
                           bool finds_links) {
  if (IsPlainMarkdown(text, line_start)) {
    return std::string(text);
  }
  const bool brackets =
    kBrackets.In(text) && (!IsBalanced(text, '[', ']') || text.contains("]("));
  std::string out;
  out.resize_and_overwrite(2 * text.size(), [&](char* data, size_t) {
    char* begin = data;
    if (line_start) {
      text.remove_prefix(WriteLineStart(begin, text));
    }
    BareLinks links{text, !brackets};
    const char* end =
      RewriteSpecials(begin, text, kTextMarkup, [&](char*& cursor, idx_t at) {
        if (text[at] == '\r' || text[at] == '\n') {
          const auto next = JoinLines(text, at, data, cursor, '\n');
          return next + WriteLineStart(cursor, text.substr(next));
        }
        if (IsTextMarkup(text, at, brackets) &&
            !(finds_links && links.Contains(at))) {
          *cursor++ = '\\';
        }
        *cursor++ = text[at];
        return at + 1;
      });
    return static_cast<size_t>(end - data);
  });
  return out;
}

}  // namespace

std::string EscapeMarkdownText(std::string_view text, bool line_start) {
  return EscapeMarkdown(text, line_start, true);
}

std::string EscapeMarkdownLabel(std::string_view text) {
  return EscapeMarkdown(text, false, false);
}

static constexpr std::string_view TABLE_LINE_BREAK = "<br>";

const ByteSet& TableCellSpecials() {
  static const ByteSet specials("|\n\r");
  return specials;
}

static idx_t TableCellSpecialEnd(std::string_view value, idx_t at) {
  return value[at] == '\r' && at + 1 < value.size() && value[at + 1] == '\n'
           ? at + 2
           : at + 1;
}

idx_t TableCellSize(std::string_view value, const ByteSet& specials) {
  idx_t size = value.size();
  ForEachSpecial(value, specials, [&](idx_t at) {
    const auto end = TableCellSpecialEnd(value, at);
    size = size - (end - at) + (value[at] == '|' ? 2 : TABLE_LINE_BREAK.size());
    return end;
  });
  return size;
}

char* WriteTableCell(char* out, std::string_view value,
                     const ByteSet& specials) {
  return RewriteSpecials(out, value, specials, [&](char*& cursor, idx_t at) {
    if (value[at] == '|') {
      cursor[0] = '\\';
      cursor[1] = '|';
      cursor += 2;
    } else {
      memcpy(cursor, TABLE_LINE_BREAK.data(), TABLE_LINE_BREAK.size());
      cursor += TABLE_LINE_BREAK.size();
    }
    return TableCellSpecialEnd(value, at);
  });
}

void AppendTableRow(std::string& out, std::span<const std::string> cells,
                    const ByteSet& specials) {
  out += '|';
  for (const auto& cell : cells) {
    out += ' ';
    const auto at = out.size();
    const auto size = at + TableCellSize(cell, specials);
    out.resize_and_overwrite(size, [&](char* data, size_t) {
      WriteTableCell(data + at, cell, specials);
      return size;
    });
    out += " |";
  }
  out += '\n';
}

void AppendTableSeparator(std::string& out, idx_t columns,
                          std::span<const std::string> alignments) {
  out += '|';
  for (idx_t i = 0; i < columns; i++) {
    const std::string_view alignment =
      i < alignments.size() ? std::string_view(alignments[i]) : "none";
    out += alignment == "right"    ? "---:|"
           : alignment == "center" ? ":---:|"
           : alignment == "left"   ? ":---|"
                                   : "---|";
  }
  out += '\n';
}

std::string TableToMarkdown(const std::vector<std::string>& headers,
                            const std::vector<std::vector<std::string>>& rows,
                            const std::vector<std::string>& alignments) {
  std::string out;
  const auto& specials = TableCellSpecials();
  AppendTableRow(out, headers, specials);
  AppendTableSeparator(out, headers.size(), alignments);
  for (const auto& row : rows) {
    AppendTableRow(out, row, specials);
  }
  return out;
}

// Returns true when the container's text can live in a `content` field rather
// than as an inline child. A run carrying a markdown special CANNOT: `content`
// is not escapable by the writer (after absorption it holds rendered markdown),
// so such a run is reported as NOT simple and routed to a child, where the
// writer escapes it. See NeedsMarkdownEscape.
static bool SingleTextChild(cmark_node* container, std::string& text,
                            bool line_start) {
  cmark_node* c = cmark_node_first_child(container);
  if (!c) {
    text.clear();
    return true;
  }
  if (cmark_node_next(c)) {
    return false;
  }
  if (cmark_node_get_type(c) != CMARK_NODE_TEXT) {
    return false;
  }
  const char* lit = cmark_node_get_literal(c);
  text = lit ? lit : "";
  if (NeedsMarkdownEscape(text, line_start)) {
    // Not "simple" for our purposes: it must go to an inline child so the
    // writer can escape it. The caller's else-branch already does exactly
    // that, so this needs no new code path.
    text.clear();
    return false;
  }
  return true;
}

// Walk `container`'s inline children, appending kind='inline' MarkdownBlocks
// (bold/italic/code/link/image/text) at `level`. Containers with formatting
// emit an empty-content element then their children at level+1; a leaf with a
// single text run carries that run in `content`.
static void WalkInlines(cmark_node* container, int level, int32_t& order,
                        std::vector<MarkdownBlock>& out, int depth = 0) {
  if (depth > MAX_INLINE_DEPTH) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Markdown inline nesting exceeds maximum supported depth (",
              MAX_INLINE_DEPTH, ")"));
  }
  for (cmark_node* c = cmark_node_first_child(container); c;
       c = cmark_node_next(c)) {
    cmark_node_type t = cmark_node_get_type(c);
    MarkdownBlock ib;
    ib.kind = "inline";
    ib.level = level;
    ib.encoding = "text";
    ib.block_order = order++;
    const char* lit = cmark_node_get_literal(c);

    switch (t) {
      case CMARK_NODE_TEXT:
        ib.block_type = "text";
        ib.content = lit ? lit : "";
        out.push_back(ib);
        break;
      case CMARK_NODE_CODE:
        ib.block_type = "code";
        ib.content = lit ? lit : "";
        out.push_back(ib);
        break;
      case CMARK_NODE_SOFTBREAK:
        ib.block_type = "text";
        ib.content = " ";
        out.push_back(ib);
        break;
      case CMARK_NODE_LINEBREAK:
        ib.block_type = "linebreak";
        ib.content = "";
        out.push_back(ib);
        break;
      case CMARK_NODE_STRONG:
      case CMARK_NODE_EMPH: {
        ib.block_type = (t == CMARK_NODE_STRONG) ? "bold" : "italic";
        std::string simple;
        if (SingleTextChild(c, simple, /*line_start=*/false)) {
          ib.content = simple;
          out.push_back(ib);
        } else {
          ib.content = "";
          out.push_back(ib);
          WalkInlines(c, level + 1, order, out, depth + 1);
        }
        break;
      }
      case CMARK_NODE_LINK:
      case CMARK_NODE_IMAGE: {
        bool is_image = (t == CMARK_NODE_IMAGE);
        ib.block_type = is_image ? "image" : "link";
        const char* url = cmark_node_get_url(c);
        if (url && strlen(url) > 0) {
          ib.attributes[is_image ? "src" : "href"] = url;
        }
        const char* title = cmark_node_get_title(c);
        if (title && strlen(title) > 0) {
          ib.attributes["title"] = title;
        }
        if (is_image) {
          // image label is alt text; keep it in content, no children walked
          ib.content = GetInlineText(c, InlineText::Plain);
          out.push_back(ib);
        } else {
          std::string simple;
          if (SingleTextChild(c, simple, /*line_start=*/false)) {
            ib.content = simple;
            out.push_back(ib);
          } else {
            ib.content = "";
            out.push_back(ib);
            WalkInlines(c, level + 1, order, out, depth + 1);
          }
        }
        break;
      }
      case CMARK_NODE_HTML_INLINE: {
        // Raw inline HTML carries its content in the node's LITERAL, not in
        // child text nodes -- so the default arm's GetInlineText() returned
        // EMPTY and the markup was silently dropped:
        //
        //   a <span>b</span> c   ->   a b c
        //   a <br/> c            ->   a  c
        //   a <!-- note --> c    ->   a  c
        //
        // `raw` is the declared inline type for it, and the writer already
        // emits an inline raw's content verbatim, so only the reader was
        // losing it.
        ib.block_type = Vocab::INLINE_RAW;
        const char* lit = cmark_node_get_literal(c);
        ib.content = lit ? lit : "";
        out.push_back(ib);
        break;
      }
      default:
        // Unknown inline node: fall back to its flattened text.
        ib.block_type = "text";
        ib.content = GetInlineText(c, InlineText::Plain);
        out.push_back(ib);
        break;
    }
  }
}

// A list, emitted STRUCTURALLY: list -> list_item -> the item's own blocks.
//
// This replaced a JSON array of item strings, which was not merely a shape the
// vocabulary dislikes -- it DESTROYED content. The old code carried the comment
// "Nested list - skip for now, just get first text", and it meant exactly that:
//
//   - outer            ->   content ["outer", "second"]
//     - inner one           inner one and inner two GONE
//     - inner two
//   - second
//
// and because each item was flattened with GetInlineText, `**bold**` came back
// as bold, `code` lost its backticks, and a second paragraph in an item
// vanished. Every check missed it because every list any of them tested was
// FLAT and one paragraph deep.
//
// Levels descend one at a time, which the conformance rules require: list at L,
// list_item at L+1, the item's paragraph at L+2, that paragraph's inlines at
// L+3. A nested list is just a block child of its item, so it recurses at L+2.
// Matches MAX_INLINE_DEPTH rather than the writer's absorption guard: this
// file's convention is a limit high enough that pathological-but-real input
// parses, with a clear error past it -- 1000 blockquotes and 200 nested
// emphasis are pinned as NOT throwing. A lower limit here would have turned a
// 500-deep list from a silent truncation into a hard error, trading one wrong
// answer for another.
static constexpr int MAX_LIST_NESTING = 1000;

static void EmitBlockChildren(cmark_node* container, int level, int32_t& order,
                              std::vector<MarkdownBlock>& out,
                              SectionIdCounts& id_counts, int depth,
                              bool tight_runs = false);

static void ReadCodeBlock(cmark_node* node, MarkdownBlock& block) {
  block.block_type = Vocab::TYPE_CODE;
  const char* literal = cmark_node_get_literal(node);
  block.content = literal ? literal : "";
  if (block.content.ends_with('\n')) {
    block.content.pop_back();
  }
  const char* info = cmark_node_get_fence_info(node);
  if (info && *info) {
    const std::string_view info_str(info);
    const auto language = FenceLanguage(info_str);
    block.attributes["language"] = language;
    if (language.size() != info_str.size()) {
      block.attributes["info_string"] = info_str;
    }
  }
}

static void EmitListStructural(cmark_node* list_node, int level, int32_t& order,
                               std::vector<MarkdownBlock>& out,
                               SectionIdCounts& id_counts, int depth) {
  if (depth > MAX_LIST_NESTING) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Markdown list nesting exceeds maximum supported depth (",
              MAX_LIST_NESTING, ")"));
  }

  const bool is_ordered =
    cmark_node_get_list_type(list_node) == CMARK_ORDERED_LIST;

  MarkdownBlock lb;
  lb.block_type = Vocab::TYPE_LIST;
  lb.level = level;
  lb.encoding = Vocab::ENCODING_TEXT;
  lb.content = "";
  lb.block_order = order++;
  lb.attributes[Vocab::ATTR_LIST_TYPE] =
    is_ordered ? Vocab::LIST_TYPE_ORDERED : Vocab::LIST_TYPE_BULLET;
  lb.attributes[Vocab::ATTR_ORDERED_LEGACY] = is_ordered ? "true" : "false";
  if (is_ordered) {
    lb.attributes["start"] = absl::StrCat(cmark_node_get_list_start(list_node));
  }
  out.push_back(std::move(lb));

  // TIGHTNESS IS A PROPERTY OF THE LIST, not of an item -- cmark carries it on
  // the list node, beside the list type read above. This reader never asked for
  // it, which is the whole of #60: with no way to distinguish a Plain from a
  // Para, every run was labelled `paragraph` and `- a\n- b` came back identical
  // to `- a\n\n- b`.
  const bool is_tight = cmark_node_get_list_tight(list_node) != 0;

  for (cmark_node* item = cmark_node_first_child(list_node); item;
       item = cmark_node_next(item)) {
    if (cmark_node_get_type(item) != CMARK_NODE_ITEM) {
      continue;
    }
    MarkdownBlock ib;
    ib.block_type = Vocab::TYPE_LIST_ITEM;
    ib.level = level + 1;
    ib.encoding = Vocab::ENCODING_TEXT;
    ib.content = "";
    ib.block_order = order++;

    // 6.0's content rule: a container with a SINGLE TEXT child holds it in its
    // own content, so `<li>alpha</li>` is list_item(content='alpha') and not
    // list_item > plain('alpha'). It applies only to a TIGHT item -- a Para is
    // a BLOCK child and is never folded, which is the half the blockquote path
    // got wrong by applying this one level too deep.
    //
    // FOLDING ALONE IS NOT SUFFICIENT and that is why `plain` still has to
    // exist as a block: `- a\n  - b` is tight, and its item has TWO children (a
    // run and a sublist), so the container cannot hold the run. A reader that
    // only folded would collapse a nested tight list back onto loose -- the
    // same defect in a narrower case, and worse for looking fixed.
    cmark_node* only = cmark_node_first_child(item);
    const bool lone_para = only && !cmark_node_next(only) &&
                           cmark_node_get_type(only) == CMARK_NODE_PARAGRAPH;
    std::string folded;
    if (is_tight && lone_para &&
        SingleTextChild(only, folded, /*line_start=*/true)) {
      ib.content = folded;
      out.push_back(ib);
      continue;
    }

    // A `plain` MUST NOT BE THE ONLY CHILD of a content-empty container. That
    // is upstream's advisory rule, and it is universal -- figure, section, div,
    // blockquote, caption and list_item alike -- "decided by what sits BESIDE
    // the run, never by which element_type is above it".
    //
    // So a tight item whose single run cannot be folded (its inlines are not
    // one text child, e.g. `- **bold** text`) attaches those inlines DIRECTLY
    // to the item. Emitting `plain` here instead would satisfy the block-shape
    // tests and fail the conformance corpus, which is how this was caught: the
    // cmark HTML says what the BLOCKS are and says nothing about where a run
    // with no block sibling belongs.
    //
    // `plain` survives exactly where 6.0 says it is required -- beside block
    // siblings, as in `- a\n  - b`, where the item holds a run AND a sublist.
    if (is_tight && lone_para) {
      out.push_back(ib);
      WalkInlines(only, ib.level + 1, order, out);
      continue;
    }
    out.push_back(ib);

    EmitBlockChildren(item, level + 2, order, out, id_counts, depth + 1,
                      is_tight);
  }
}

namespace {

MarkdownTable ReadFormattedTable(cmark_node* node) {
  JSONTreeParser parser;
  return ReadGfmTable(node, [&](cmark_node* cell) {
    std::string text;
    if (SingleTextChild(cell, text, /*line_start=*/false)) {
      return text;
    }
    std::vector<MarkdownBlock> inlines;
    int32_t order = 0;
    WalkInlines(cell, 1, order, inlines);
    return RenderInlinesToMarkdown(parser, inlines);
  });
}

}  // namespace

void RestoreTableFormatting(std::string_view markdown,
                            std::vector<std::string>& headers,
                            std::vector<std::vector<std::string>>& rows,
                            std::vector<std::string>& alignments) {
  if (markdown.empty()) {
    return;
  }
  const CmarkArenaScope arena;
  cmark_node* node = cmark_node_first_child(
    ParseCmark(arena, markdown, CMARK_OPT_DEFAULT, GetCmarkExtensions().table));
  if (!node || std::string_view(cmark_node_get_type_string(node)) != "table") {
    return;
  }
  const auto texts = ReadGfmTable(node);
  const auto formatted = ReadFormattedTable(node);
  irs::containers::FlatHashMap<std::string_view, std::string_view>
    formatted_by_text;
  const auto remember = [&](const std::vector<std::string>& row_texts,
                            const std::vector<std::string>& row) {
    for (idx_t i = 0; i < row_texts.size(); i++) {
      formatted_by_text.try_emplace(row_texts[i], row[i]);
    }
  };
  const auto restore = [&](std::vector<std::string>& row) {
    if (formatted_by_text.empty()) {
      remember(texts.headers, formatted.headers);
      for (idx_t i = 0; i < texts.rows.size(); i++) {
        remember(texts.rows[i], formatted.rows[i]);
      }
    }
    for (auto& cell : row) {
      if (const auto it = formatted_by_text.find(cell);
          it != formatted_by_text.end()) {
        cell = it->second;
      }
    }
  };
  if (headers == texts.headers) {
    headers = formatted.headers;
    alignments = formatted.alignments;
  } else {
    restore(headers);
  }
  for (idx_t i = 0; i < rows.size(); i++) {
    if (i < texts.rows.size() && rows[i] == texts.rows[i]) {
      rows[i] = formatted.rows[i];
    } else {
      restore(rows[i]);
    }
  }
}

static std::string TableJson(const MarkdownTable& table) {
  JSONStringWriter json(JSONWriteFlags::ALLOW_INVALID_UNICODE);
  json.StartObject();
  json.Key("headers");
  json.StartArray();
  for (const auto& header : table.headers) {
    json.String(header);
  }
  json.EndArray();
  json.Key("rows");
  json.StartArray();
  for (const auto& row : table.rows) {
    json.StartArray();
    for (const auto& cell : row) {
      json.String(cell);
    }
    json.EndArray();
  }
  json.EndArray();
  json.EndObject();
  return json.ToString();
}

static void EmitBlock(cmark_node* c, int level, int32_t& order,
                      std::vector<MarkdownBlock>& out,
                      SectionIdCounts& id_counts, int depth, bool tight_runs) {
  const cmark_node_type t = cmark_node_get_type(c);
  if (t == CMARK_NODE_LIST) {
    EmitListStructural(c, level, order, out, id_counts, depth + 1);
    return;
  }
  if (t == CMARK_NODE_BLOCK_QUOTE) {
    MarkdownBlock qb;
    qb.block_type = Vocab::TYPE_BLOCKQUOTE;
    qb.level = level;
    qb.encoding = Vocab::ENCODING_TEXT;
    qb.block_order = order++;
    out.push_back(std::move(qb));
    EmitBlockChildren(c, level + 1, order, out, id_counts, depth + 1);
    return;
  }

  MarkdownBlock b;
  b.level = level;
  b.encoding = Vocab::ENCODING_TEXT;
  b.block_order = order++;
  bool walk = false;
  switch (t) {
    case CMARK_NODE_HEADING: {
      b.block_type = Vocab::TYPE_HEADING;
      b.content = GetInlineText(c, InlineText::WithLinks);
      std::string simple;
      walk = !SingleTextChild(c, simple, /*line_start=*/false);
      b.attributes[Vocab::ATTR_HEADING_LEVEL] =
        absl::StrCat(cmark_node_get_heading_level(c));
      b.attributes["id"] = GenerateSectionId(RenderNodeContent(c), id_counts);
      break;
    }
    case CMARK_NODE_PARAGRAPH:
      b.block_type = tight_runs ? Vocab::TYPE_PLAIN : Vocab::TYPE_PARAGRAPH;
      walk = !SingleTextChild(c, b.content, /*line_start=*/true);
      break;
    case CMARK_NODE_CODE_BLOCK:
      ReadCodeBlock(c, b);
      break;
    case CMARK_NODE_THEMATIC_BREAK:
      b.block_type = Vocab::TYPE_HR;
      break;
    case CMARK_NODE_HTML_BLOCK: {
      b.block_type = "html";
      const char* literal = cmark_node_get_literal(c);
      b.content = literal ? literal : "";
      b.content.erase(b.content.find_last_not_of('\n') + 1);
      break;
    }
    default: {
      const char* type_string = cmark_node_get_type_string(c);
      if (type_string && strcmp(type_string, "table") == 0) {
        bool has_markup = false;
        const auto table = ReadGfmTable(c, [&](cmark_node* cell) {
          std::string text;
          if (!SingleTextChild(cell, text, /*line_start=*/false)) {
            has_markup = true;
            text = CellText(cell);
          }
          return text;
        });
        b.block_type = Vocab::TYPE_TABLE;
        b.encoding = Vocab::ENCODING_JSON;
        b.content = TableJson(table);
        if (has_markup) {
          const auto formatted = ReadFormattedTable(c);
          if (formatted.headers != table.headers ||
              formatted.rows != table.rows) {
            b.attributes[std::string(kTableMarkdown)] = TableToMarkdown(
              formatted.headers, formatted.rows, formatted.alignments);
            break;
          }
        }
        const bool is_aligned = absl::c_any_of(
          table.alignments,
          [](std::string_view alignment) { return alignment != "none"; });
        if (is_aligned) {
          b.attributes[std::string(kTableAlignment)] =
            absl::StrJoin(table.alignments, ",");
        }
        break;
      }
      b.block_type = Vocab::TYPE_RAW;
      const CmarkText md{cmark_render_commonmark(c, CMARK_OPT_DEFAULT, 0)};
      if (md) {
        b.content = md.get();
      }
      if (type_string) {
        b.attributes["original_type"] = type_string;
      }
      break;
    }
  }
  out.push_back(std::move(b));
  if (walk) {
    WalkInlines(c, level + 1, order, out);
  }
}

static void EmitBlockChildren(cmark_node* container, int level, int32_t& order,
                              std::vector<MarkdownBlock>& out,
                              SectionIdCounts& id_counts, int depth,
                              bool tight_runs) {
  if (depth > MAX_LIST_NESTING) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Markdown block nesting exceeds maximum supported depth (",
              MAX_LIST_NESTING, ")"));
  }
  for (cmark_node* c = cmark_node_first_child(container); c;
       c = cmark_node_next(c)) {
    EmitBlock(c, level, order, out, id_counts, depth, tight_runs);
  }
}

std::vector<MarkdownBlock> ParseBlocks(std::string_view markdown_str,
                                       bool with_frontmatter) {
  std::vector<MarkdownBlock> blocks;

  if (markdown_str.empty()) {
    return blocks;
  }

  // 0, not 1. The recovery contract is normative: "element_order is dense from
  // 0 over the list a reader EMITS, synthetic markers included" (see
  // md_block_vocabulary.hpp) and docs/doc_block_spec.md calls the column
  // 0-indexed. This initializer is the only origin -- every ++ below and the
  // counters threaded into EmitBlockChildren and EmitListStructural derive from
  // it -- so it was the whole of the bug (#59).
  //
  // No validator could have caught this and none ever will: Block Validation
  // rule 3 says "element_order is non-negative integer", which 1 satisfies.
  // "Dense from 0" is a property of the LIST, and every validation predicate in
  // the spec is about a single md_block. webbed and panduck's native readers
  // already emitted 0, so this reader was the outlier.
  int32_t block_order = 0;

  // Check for frontmatter first. The MATCH is used rather than the extracted
  // string because the fence determines the encoding: `---` is YAML, `+++` is
  // TOML. Reporting TOML as 'yaml' would be a worse failure than the flattening
  // this replaced -- it would hand a consumer bytes that parse cleanly as the
  // wrong format rather than failing loudly.
  auto fm_match = FindFrontmatter(markdown_str);
  std::string frontmatter(
    fm_match.found ? markdown_str.substr(fm_match.body_start, fm_match.body_len)
                   : std::string_view());
  if (with_frontmatter && !frontmatter.empty()) {
    // LEVEL 1, ruled by md_block_utils at 2771e9e (they coordinate the spec;
    // Teague routed the question there). `level` is depth, and 1 means NOT
    // NESTED -- it is not a claim of depth inside something. A frontmatter blob
    // sits at the top level of its document exactly as the first paragraph
    // does, so 1 is what it shares with every other top-level element. There is
    // nothing shallower than the top, so 0 has no referent, and the validator
    // rejects it.
    //
    // This was held open as a breaking change to documented public API. That
    // turned out to be wrong, and it is worth recording why so it is not
    // re-litigated. MEASURED 2026-09-01, all three supposed dependents:
    //
    //   read_markdown_sections   level 0-6 is heading RANK, a DIFFERENT column
    //                            on a different function -- unaffected, still 0
    //   COPY document mode       "level = 0 as frontmatter" is that mode's own
    //                            convention over (level, title, content)
    //   md_block writer        keys on element_type, not level: `metadata`
    //                            renders as frontmatter at 0 and at 1 alike
    //
    // So nothing documented reads this column's 0. The block reader's `level`
    // was ALREADY pure depth -- every top-level element carries 1 and heading
    // rank lives in attributes['heading_level'] -- and frontmatter was the one
    // row that disagreed with its own column.
    MarkdownBlock fm_block;
    // `metadata` + role='frontmatter', declared in spec 6.2. `frontmatter` was
    // never a vocabulary type -- one type plus a role attribute is the spec's
    // own stated principle, "rather than minting a type per variant", and it
    // keeps what the old name carried: the TYPE says which of the two metadata
    // homes this is (a verbatim blob, not the kind='value' tree), the ROLE says
    // which source construct it came from.
    fm_block.block_type = Vocab::TYPE_METADATA;
    fm_block.attributes[Vocab::ATTR_ROLE] = Vocab::ROLE_FRONTMATTER;
    fm_block.content = frontmatter;
    fm_block.level = 1;
    fm_block.encoding =
      fm_match.delimiter == '+' ? Vocab::ENCODING_TOML : Vocab::ENCODING_YAML;
    // EMITTED FIRST, because that is where it WAS. Metadata keeps its source
    // position (ruled 2026-09-02, 203b484):
    //
    //   positioned at the top     -> first, role='frontmatter'   <- this reader
    //   positioned at the bottom  -> last,  role='tailmatter'
    //   no position in the source -> last,  role='document'
    //
    // Tailmatter is the FALLBACK, not the convention: it is where metadata goes
    // when the source gave it none -- pandoc's `meta`, an EPUB's OPF, a docx
    // core.xml, which are properties OF a file rather than blocks IN it. A
    // reader that matched a literal `---` at byte 0 knows exactly where the
    // block was and says so. Front matter is called front matter because of
    // where it is.
    //
    // The cost is real and was accepted rather than hidden: a document gaining
    // frontmatter shifts every body element_order, so a structural diff reports
    // the body as moved. Appending everything would avoid that, and it is not
    // worth discarding the source's own structure to make a diff tidier.
    fm_block.block_order = block_order++;
    blocks.push_back(fm_block);
  }

  // Strip frontmatter before parsing with cmark
  const std::string_view body = StripFrontmatter(markdown_str);

  const CmarkArenaScope arena;
  cmark_node* doc =
    ParseCmark(arena, body, CMARK_OPT_DEFAULT, GetCmarkExtensions().table);

  if (!doc) {
    return blocks;
  }

  SectionIdCounts id_counts;
  for (cmark_node* child = cmark_node_first_child(doc); child;
       child = cmark_node_next(child)) {
    EmitBlock(child, 1, block_order, blocks, id_counts, 0, false);
  }

  return blocks;
}

std::vector<MarkdownLink> ExtractLinks(std::string_view markdown_str_in) {
  std::vector<MarkdownLink> links;

  if (markdown_str_in.empty()) {
    return links;
  }
  // #58: frontmatter is document metadata, not body content. KeepLines offsets
  // line_number by the removed region's lines so it still points at the
  // original document rather than at the body's own numbering.
  const BodyKeepingLines body(markdown_str_in);
  const std::string_view markdown_str = body.View();

  // Pre-scan for reference link definitions to detect reference-style links.
  // Reference definitions look like: [id]: url "optional title".
  // Linear per-line parser replacing R"(^\s*\[([^\]]+)\]:\s+<?([^\s>]+)>?)"
  // (a single unterminated "[" line could otherwise overflow the stack).
  irs::containers::FlatHashSet<std::string> reference_urls;
  std::string_view line;
  size_t line_position = 0;
  while (NextLine(markdown_str, line_position, line)) {
    size_t i = 0;
    size_t n = line.size();
    // ^\s*
    i = irs::SkipSpaces(line, i);
    if (i >= n || line[i] != '[') {
      continue;
    }
    i++;  // past '['
    size_t label_start = i;
    while (i < n && line[i] != ']') {
      i++;
    }
    if (i >= n || i == label_start) {  // no closing ']' or empty label
      continue;
    }
    i++;  // past ']'
    if (i >= n || line[i] != ':') {
      continue;
    }
    i++;  // past ':'
    // \s+
    size_t ws_start = i;
    i = irs::SkipSpaces(line, i);
    if (i == ws_start) {  // need at least one whitespace
      continue;
    }
    // optional '<'
    if (i < n && line[i] == '<') {
      i++;
    }
    // ([^\s>]+)
    size_t url_start = i;
    while (i < n && !absl::ascii_isspace(line[i]) && line[i] != '>') {
      i++;
    }
    if (i == url_start) {  // empty URL
      continue;
    }
    reference_urls.emplace(line.substr(url_start, i - url_start));
  }

  ForEachBodyNode(body, [&](cmark_node* node, idx_t line_number) {
    if (cmark_node_get_type(node) == CMARK_NODE_LINK) {
      const auto url = absl::NullSafeStringView(cmark_node_get_url(node));
      links.push_back({
        .text = GetInlineText(node, InlineText::Plain),
        .url = std::string(url),
        .title =
          std::string(absl::NullSafeStringView(cmark_node_get_title(node))),
        .is_reference = reference_urls.contains(url),
        .line_number = line_number,
      });
    }
  });
  return links;
}

std::vector<MarkdownImage> ExtractImages(std::string_view markdown_str) {
  std::vector<MarkdownImage> images;
  ForEachBodyNode(BodyKeepingLines(markdown_str), [&](cmark_node* node,
                                                      idx_t line) {
    if (cmark_node_get_type(node) == CMARK_NODE_IMAGE) {
      images.push_back({
        .alt_text = GetInlineText(node, InlineText::Plain),
        .url = std::string(absl::NullSafeStringView(cmark_node_get_url(node))),
        .title =
          std::string(absl::NullSafeStringView(cmark_node_get_title(node))),
        .line_number = line,
      });
    }
  });
  return images;
}

std::vector<MarkdownTable> ExtractTables(std::string_view markdown_str) {
  std::vector<MarkdownTable> tables;
  // Tables come from cmark-gfm's GFM table extension -- the same parser
  // ParseBlocks uses (#21). There used to be a second, hand-rolled pipe-table
  // scanner here whose own comment called itself a fallback, so the same
  // document could yield different tables depending on which function you
  // called: it found "tables" inside fenced code blocks, missed tables inside
  // blockquotes and list items, missed tables written without leading pipes,
  // split cells on escaped `\|`, and accepted header/delimiter rows whose cell
  // counts disagreed (not a GFM table). One parser now serves both.
  const auto visit = [&](cmark_node* node, idx_t line) {
    if (absl::NullSafeStringView(cmark_node_get_type_string(node)) != "table") {
      return;
    }
    // Exact except when the table interrupts a paragraph, where cmark reports
    // the paragraph's first line instead of the header row's (#21 item 4).
    // Not fixable cleanly: the table_header child carries the same wrong
    // start_line, the interrupting paragraph node's own line numbers come back
    // as 0, and deriving the header line from the first body row is a
    // heuristic with no answer for a header-only table. Pinned in
    // tests/sqllogic/any/duck/markdown/markdown_tables_edge_cases.test.
    tables.emplace_back(ReadGfmTable(node)).line_number = line;
  };
  ForEachBodyNode(BodyKeepingLines(markdown_str), visit,
                  GetCmarkExtensions().table);
  return tables;
}

//===--------------------------------------------------------------------===//
// Utility Functions
//===--------------------------------------------------------------------===//

std::string GenerateBreadcrumb(std::string_view markdown_content,
                               std::string_view section_id,
                               std::string_view separator) {
  // Parse sections from markdown
  auto sections = ExtractSections(markdown_content, 1, 6, false);

  if (sections.empty()) {
    return "";
  }

  // Build a map of section_id -> section for quick lookup
  irs::containers::FlatHashMap<std::string_view, const MarkdownSection*>
    section_map;
  for (const auto& section : sections) {
    section_map[section.id] = &section;
  }

  // Find the target section
  auto it = section_map.find(section_id);
  if (it == section_map.end()) {
    return "";  // Section not found
  }

  // Walk up the parent chain to collect titles
  std::vector<std::string_view> titles;
  const MarkdownSection* current = it->second;

  while (current) {
    titles.push_back(current->title);
    if (current->parent_id.empty()) {
      break;
    }
    auto parent_it = section_map.find(current->parent_id);
    current = (parent_it != section_map.end()) ? parent_it->second : nullptr;
  }

  return absl::StrJoin(titles.rbegin(), titles.rend(), separator);
}

std::string NormalizeMarkdown(std::string_view markdown_str) {
  std::string normalized;
  normalized.reserve(markdown_str.size());
  size_t begin = 0;
  for (auto end = markdown_str.find('\r'); end != std::string_view::npos;
       end = markdown_str.find('\r', begin)) {
    absl::StrAppend(&normalized, markdown_str.substr(begin, end - begin), "\n");
    begin = end + 1;
    if (begin < markdown_str.size() && markdown_str[begin] == '\n') {
      begin++;
    }
  }
  normalized.append(markdown_str.substr(begin));
  return normalized;
}

std::vector<MarkdownWikilink> ExtractWikilinks(
  std::string_view markdown_str_in) {
  std::vector<MarkdownWikilink> wikilinks;
  if (markdown_str_in.empty()) {
    return wikilinks;
  }
  // #58: frontmatter is document metadata, not body content. KeepLines offsets
  // line_number by the removed region's lines so it still points at the
  // original document rather than at the body's own numbering.
  const BodyKeepingLines body(markdown_str_in);
  const std::string_view markdown_str = body.View();

  // [[target]], [[target|alias]], [[target#heading]], [[target^block]],
  // ![[embed]]. Linear scan (no std::regex -- see #22 ReDoS hardening). Per
  // "[[": read the target
  // (>=1 char, none of ] | # ^), an optional #/^ anchor (>=1 char, none of ]
  // |), an optional |alias (up to ]), then require a closing "]]". cmark-gfm
  // does not parse wiki links, so this is a lightweight standalone pass.
  // Equivalent to the previous regex
  // (!?)\[\[([^\]\|#\^]+)((?:#|\^)[^\]\|]+)?(?:\|([^\]]*))?\]\].
  std::string_view line;
  size_t line_position = 0;
  idx_t line_number = body.LineOffset();
  while (NextLine(markdown_str, line_position, line)) {
    line_number++;
    const size_t len = line.size();
    size_t i = 0;
    while (i + 1 < len) {
      if (!(line[i] == '[' && line[i + 1] == '[')) {
        i++;
        continue;
      }
      const size_t open = i;
      size_t j = open + 2;
      // target: >= 1 char, none of ] | # ^
      const size_t target_start = j;
      while (j < len && line[j] != ']' && line[j] != '|' && line[j] != '#' &&
             line[j] != '^') {
        j++;
      }
      // First terminator after "[[". If this "[[" fails to form a link, every
      // "[[" starting inside [open, target_stop) hits the same terminator and
      // fails identically, so we can resume here -- keeping the scan O(n) (no
      // re-scanning the target on adversarial '[' runs). target_stop >= open+2,
      // so i always advances.
      const size_t target_stop = j;
      bool matched = false;
      if (j > target_start) {
        const std::string_view target =
          line.substr(target_start, j - target_start);
        std::string_view anchor;
        bool valid = true;
        // optional anchor: (# or ^) then >= 1 char, none of ] |
        if (j < len && (line[j] == '#' || line[j] == '^')) {
          const size_t anchor_start = j;
          j++;  // consume # or ^
          const size_t body_start = j;
          while (j < len && line[j] != ']' && line[j] != '|') {
            j++;
          }
          if (j == body_start) {
            valid =
              false;  // '#'/'^' with no body: the regex fails to match here
          } else {
            anchor = line.substr(anchor_start, j - anchor_start);
          }
        }
        // optional alias: | then any chars up to ]
        std::string_view alias;
        if (valid && j < len && line[j] == '|') {
          j++;
          const size_t alias_start = j;
          while (j < len && line[j] != ']') {
            j++;
          }
          alias = line.substr(alias_start, j - alias_start);
        }
        // require closing ]]
        if (valid && j + 1 < len && line[j] == ']' && line[j + 1] == ']') {
          MarkdownWikilink wl;
          wl.is_embed = (open > 0 && line[open - 1] == '!');
          wl.target = target;
          absl::StripAsciiWhitespace(&wl.target);
          wl.anchor = anchor;
          wl.alias = alias;
          absl::StripAsciiWhitespace(&wl.alias);
          wl.line_number = line_number;
          wikilinks.push_back(std::move(wl));
          i = j + 2;  // continue after the closing ]]
          matched = true;
        }
      }
      if (!matched) {
        i =
          target_stop;  // skip the scanned target region (see target_stop note)
      }
    }
  }
  return wikilinks;
}

static size_t EndOfRun(std::string_view text, size_t tick) {
  return std::min(text.find_first_not_of('`', tick), text.size());
}

static size_t EndOfNextRun(std::string_view text, size_t at, size_t length) {
  for (at = text.find('`', at); at != std::string_view::npos;
       at = text.find('`', at)) {
    const auto end = EndOfRun(text, at);
    if (end - at == length) {
      return end;
    }
    at = end;
  }
  return std::string_view::npos;
}

static bool IsEscaped(std::string_view before) {
  return (before.size() - before.find_last_not_of('\\') - 1) % 2 != 0;
}

static size_t TagCharacterSize(std::string_view text, bool first) {
  const auto c = static_cast<unsigned char>(text.front());
  if (c < 0x80) {
    return absl::ascii_isalpha(c) || c == '_' ||
           (!first && (absl::ascii_isdigit(c) || c == '/' || c == '-'));
  }
  const auto* begin = reinterpret_cast<const irs::byte_type*>(text.data());
  const auto* at = begin;
  const char category = irs::utf8_utils::CharPrimaryCategory(
    irs::utf8_utils::ToChar32(at, begin + text.size()));
  const bool in_tag =
    category == 'L' || (!first && (category == 'M' || category == 'N'));
  return in_tag ? static_cast<size_t>(at - begin) : 0;
}

static size_t TagLength(std::string_view text) {
  size_t length = 0;
  while (length < text.size()) {
    const auto size = TagCharacterSize(text.substr(length), length == 0);
    if (size == 0) {
      break;
    }
    length += size;
  }
  return length;
}

static bool StartsTag(std::string_view text) {
  return !text.empty() && TagCharacterSize(text, true) != 0;
}

static size_t FindTag(std::string_view text, size_t at = 0) {
  at = text.find('#', at);
  while (at != std::string_view::npos && !StartsTag(text.substr(at + 1))) {
    at = text.find('#', at + 1);
  }
  return at;
}

static size_t FindLastTag(std::string_view text) {
  auto at = text.rfind('#');
  while (at != std::string_view::npos && !StartsTag(text.substr(at + 1))) {
    at = text.substr(0, at).rfind('#');
  }
  return at;
}

static bool IsBlank(std::string_view line) {
  return line.find_first_not_of(" \t") == std::string_view::npos;
}

struct LineRange {
  idx_t begin;
  idx_t end;
};

enum class LineKind : uint8_t {
  Text,
  Code,
  MayBeCode,
  NeedsParser,
};

static std::string_view FenceRun(std::string_view text) {
  if (!text.starts_with('`') && !text.starts_with('~')) {
    return {};
  }
  return text.substr(0, text.find_first_not_of(text[0]));
}

static std::string_view BlockMargin(std::string_view line) {
  return line.substr(0, line.find_first_not_of(" \t>-+*.)0123456789"));
}

class CodeLineScan {
 public:
  CodeLineScan() = default;
  CodeLineScan(bool in_list, bool in_html, bool lost)
    : html{in_html ? Html::Open : Html::None}, in_list{in_list}, lost{lost} {}

  bool InList() const { return in_list; }
  bool InHtml() const { return html == Html::Open; }
  bool IsLost() const { return lost; }

  LineKind Next(std::string_view line) {
    if (lost) {
      return LineKind::NeedsParser;
    }
    const bool blank = IsBlank(line);
    if (!fence.empty()) {
      return blank ? LineKind::Code : InFence(line);
    }
    if (blank) {
      paragraph = Paragraph::Closed;
      html = html == Html::UntilBlankLine ? Html::None : html;
      return LineKind::Text;
    }
    return OutOfFence(line);
  }

 private:
  enum class Paragraph : uint8_t {
    Closed,
    Open,
    Unknown,
  };
  enum class Html : uint8_t {
    None,
    UntilBlankLine,
    Open,
  };

  static constexpr size_t CMARK_LONGEST_FENCE = 255;
  static constexpr size_t LARGEST_FENCE_INDENT = 3;

  LineKind Lose() {
    lost = true;
    return LineKind::NeedsParser;
  }

  LineKind InFence(std::string_view line) {
    const auto indent = line.find_first_not_of(' ');
    if (indent < fence_indent || (fence_indent > 0 && line[indent] == '\t')) {
      return Lose();
    }
    const auto run = FenceRun(line.substr(indent));
    if (run.starts_with(fence) &&
        line.find_first_not_of(" \t", indent + run.size()) ==
          std::string_view::npos) {
      if (indent <= LARGEST_FENCE_INDENT || indent == fence_indent) {
        fence = {};
        paragraph = Paragraph::Closed;
      } else if (indent <= fence_indent + LARGEST_FENCE_INDENT) {
        return Lose();
      }
    }
    return LineKind::Code;
  }

  LineKind OutOfFence(std::string_view line) {
    if (absl::ascii_isalpha(static_cast<unsigned char>(line.front()))) {
      in_list = in_list && paragraph != Paragraph::Closed;
      paragraph = html == Html::None ? Paragraph::Open : Paragraph::Unknown;
      return LineKind::Text;
    }
    const auto margin = BlockMargin(line);
    const auto text = line.substr(margin.size());
    const auto indentation = margin.substr(0, margin.find_first_not_of(" \t"));
    const auto markers = margin.substr(indentation.size());
    const bool deep = HasCodeIndent(indentation);
    if (deep && !in_list && paragraph == Paragraph::Closed &&
        html == Html::None) {
      return LineKind::Code;
    }
    in_list =
      !markers.empty() ||
      (in_list && (!indentation.empty() || paragraph != Paragraph::Closed));
    const auto run = FenceRun(text);
    if (run.size() >= 3 && (run[0] == '~' || run.size() > text.rfind('`'))) {
      if (!markers.empty() || indentation.contains('\t') ||
          html != Html::None ||
          (indentation.size() > LARGEST_FENCE_INDENT &&
           paragraph != Paragraph::Closed)) {
        return Lose();
      }
      fence = run.substr(0, CMARK_LONGEST_FENCE);
      fence_indent = indentation.size();
      return LineKind::Code;
    }
    if (text.starts_with('<')) {
      html = html == Html::Open || !EndsAtBlankLine(text)
               ? Html::Open
               : Html::UntilBlankLine;
    }
    const bool may_be_code =
      HasCodeIndent(markers) || (deep && paragraph != Paragraph::Open);
    paragraph = !may_be_code && html == Html::None && StartsParagraph(text)
                  ? Paragraph::Open
                  : Paragraph::Unknown;
    return may_be_code ? LineKind::MayBeCode : LineKind::Text;
  }

  static bool HasCodeIndent(std::string_view margin) {
    return margin.contains('\t') || margin.contains("    ");
  }

  static bool EndsAtBlankLine(std::string_view html_start) {
    return !html_start.starts_with("<!") && !html_start.starts_with("<?") &&
           absl::c_none_of(std::array{"<pre", "<script", "<style", "<textarea"},
                           [&](const char* tag) {
                             return absl::StartsWithIgnoreCase(html_start, tag);
                           });
  }

  static bool StartsParagraph(std::string_view text) {
    if (text.starts_with('#')) {
      return text.size() > 1 && absl::ascii_isalpha(text[1]);
    }
    return !text.empty() && text[0] != '=' && text[0] != '_';
  }

  std::string_view fence;
  size_t fence_indent = 0;
  Paragraph paragraph = Paragraph::Closed;
  Html html = Html::None;
  bool in_list = false;
  bool lost = false;
};

class CodeBlocks {
 public:
  explicit CodeBlocks(std::string_view markdown) : _markdown{markdown} {}

  bool Contain(idx_t line, std::string_view text) {
    if (!_blocks) {
      _blocks = Parse(_markdown);
    }
    const auto behind = absl::c_upper_bound(
      *_blocks, line,
      [](idx_t line, const LineRange& block) { return line < block.begin; });
    if (behind == _blocks->begin()) {
      return false;
    }
    const auto end = std::prev(behind)->end;
    return line < end || (line == end && IsFence(text));
  }

 private:
  static bool IsFence(std::string_view line) {
    const auto text = line.substr(BlockMargin(line).size());
    const auto run = FenceRun(text);
    return run.size() >= 3 && IsBlank(text.substr(run.size()));
  }

  static std::vector<LineRange> Parse(std::string_view markdown);

  std::string_view _markdown;
  std::optional<std::vector<LineRange>> _blocks;
};

std::vector<LineRange> CodeBlocks::Parse(std::string_view markdown) {
  std::vector<LineRange> blocks;
  const CmarkArenaScope arena;
  ForEachNode(ParseCmark(arena, markdown), [&](cmark_node* node) {
    if (cmark_node_get_type(node) != CMARK_NODE_CODE_BLOCK) {
      return;
    }
    const auto begin = NumericCast<idx_t>(cmark_node_get_start_line(node));
    int length;
    int offset;
    char character;
    auto end =
      begin +
      (cmark_node_get_fenced(node, &length, &offset, &character) ? 1 : 0);
    const char* literal = cmark_node_get_literal(node);
    std::string_view line;
    for (size_t position = 0; literal && NextLine(literal, position, line);) {
      end++;
    }
    blocks.push_back({begin, end});
  });
  return blocks;
}

class BlockStarts {
 public:
  bool Next(std::string_view line, bool in_list) {
    if (line.empty()) {
      _quotes = 0;
      _ended = true;
      return true;
    }
    if (absl::ascii_isalpha(static_cast<unsigned char>(line.front()))) {
      _quotes = _ended ? 0 : _quotes;
      return std::exchange(_ended, false);
    }
    size_t quotes = 0;
    auto begin = line.find_first_not_of(" \t");
    while (begin < line.size() && line[begin] == '>') {
      quotes++;
      begin = line.find_first_not_of(" \t", begin + 1);
    }
    const auto text = line.substr(std::min(begin, line.size()));
    const bool alone = StandsAlone(text);
    const auto mark = ItemMark(text);
    const bool is_item = mark > 0 && (in_list || EndsParagraph(text, mark));
    const bool starts = _ended || alone || quotes > _quotes || is_item;
    _ended = alone;
    if (starts) {
      _quotes = quotes;
    }
    return starts;
  }

  void End() { _ended = true; }

 private:
  static constexpr size_t LONGEST_HEADING_MARK = 6;
  static constexpr size_t LONGEST_ITEM_NUMBER = 9;

  static bool EndsMark(std::string_view text, size_t mark) {
    return text.size() == mark || text[mark] == ' ' || text[mark] == '\t';
  }

  static bool StandsAlone(std::string_view text) {
    if (text.starts_with('|') ||
        text.find_first_not_of("-=*_ \t") == std::string_view::npos) {
      return true;
    }
    const auto mark = std::min(text.find_first_not_of('#'), text.size());
    return mark > 0 && mark <= LONGEST_HEADING_MARK && EndsMark(text, mark);
  }

  static bool EndsParagraph(std::string_view text, size_t mark) {
    return (mark == 1 || text.substr(0, mark - 1) == "1") &&
           !IsBlank(text.substr(mark));
  }

  static size_t ItemMark(std::string_view text) {
    size_t mark = 0;
    if (text.starts_with('-') || text.starts_with('+') ||
        text.starts_with('*')) {
      mark = 1;
    } else if (const auto digits = text.find_first_not_of("0123456789");
               digits > 0 && digits <= LONGEST_ITEM_NUMBER &&
               (text[digits] == '.' || text[digits] == ')')) {
      mark = digits + 1;
    }
    return mark > 0 && EndsMark(text, mark) ? mark : 0;
  }

  size_t _quotes = 0;
  bool _ended = true;
};

struct LinesSinceBlank {
  size_t begin = 0;
  idx_t number = 0;
  bool in_list = false;
  bool in_html = false;
  bool lost = false;
};

struct LaterTicks {
  size_t paragraph_end = 0;
  irs::containers::FlatHashMap<size_t, size_t> last_of_length;
};

static LaterTicks TicksBehind(std::string_view text, idx_t line_number,
                              LinesSinceBlank lines, CodeBlocks& code_blocks) {
  LaterTicks later{.paragraph_end = text.size()};
  CodeLineScan scan{lines.in_list, lines.in_html, lines.lost};
  BlockStarts starts;
  std::string_view line;
  for (auto begin = lines.begin; NextLine(text, lines.begin, line);
       begin = lines.begin) {
    ++lines.number;
    const bool in_list = scan.InList();
    const auto kind = scan.Next(line);
    const bool is_code =
      kind == LineKind::Code ||
      ((kind == LineKind::NeedsParser ||
        (kind == LineKind::MayBeCode &&
         line.find_first_of("#`") != std::string_view::npos)) &&
       code_blocks.Contain(lines.number, line));
    if (is_code) {
      starts.End();
    }
    const bool begins = is_code || starts.Next(line, in_list);
    if (lines.number <= line_number) {
      continue;
    }
    if (begins) {
      later.paragraph_end = begin;
      break;
    }
    for (auto tick = line.find('`'); tick < line.size();) {
      const auto end = EndOfRun(line, tick);
      later.last_of_length[end - tick] = begin + end;
      tick = line.find('`', end);
    }
  }
  return later;
}

std::vector<MarkdownTag> ExtractTags(std::string_view markdown_str_in) {
  std::vector<MarkdownTag> tags;
  if (!absl::StrContains(markdown_str_in, '#')) {
    return tags;
  }

  // A leading BOM is not whitespace, so without this the '#' of a first-line
  // tag looks preceded by a non-space character and the tag is missed (#21).
  // #58: frontmatter is document metadata, not body content. KeepLines keeps
  // line_number pointing at the original document. Applied before the BOM skip
  // so the two do not have to reason about each other's offsets.
  const BodyKeepingLines body(markdown_str_in);
  const std::string_view fm_stripped = body.View();
  const std::string_view markdown_str =
    fm_stripped.substr(StringUtil::ByteOrderMarkSize(fm_stripped));

  // Inline #tag / #nested/tag. v1 limitations (documented): tags inside link
  // URLs or wikilink targets are not suppressed; fenced code blocks and inline
  // code spans are. Linear scan (no std::regex -- see #22 ReDoS hardening). A
  // tag is '#' preceded by start-of-line or whitespace, then a letter/_ and tag
  // chars (allowing nested '/'), excluding pure-numeric (#123) to avoid
  // issue/anchor false positives.
  auto end = FindLastTag(markdown_str);
  if (end == std::string_view::npos) {
    return tags;
  }
  std::string_view line;
  while (NextLine(markdown_str, end, line) && !IsBlank(line)) {
  }
  const auto text = markdown_str.substr(0, end);
  CodeLineScan scan;
  CodeBlocks code_blocks{text};
  LinesSinceBlank lines;
  LaterTicks later;
  idx_t line_number = 0;
  size_t next_tag = FindTag(text);
  size_t next_tick = text.find('`');
  size_t span_end = 0;
  size_t position = 0;
  for (size_t begin = 0; NextLine(text, position, line); begin = position) {
    ++line_number;
    auto kind = scan.Next(line);
    if (line.empty()) {
      lines = {.begin = position,
               .number = line_number,
               .in_list = scan.InList(),
               .in_html = scan.InHtml(),
               .lost = scan.IsLost()};
      continue;
    }
    const auto line_end = begin + line.size();
    const auto outside = std::max(begin, span_end);
    if (kind == LineKind::Code || outside >= line_end) {
      continue;
    }
    if (next_tag < outside) {
      next_tag = FindTag(text, outside);
    }
    if (next_tick < outside) {
      next_tick = text.find('`', outside);
    }
    const auto in_code_block = [&] {
      if (kind != LineKind::Text && kind != LineKind::Code) {
        kind = code_blocks.Contain(line_number, line) ? LineKind::Code
                                                      : LineKind::Text;
      }
      return kind == LineKind::Code;
    };
    while (std::min(next_tag, next_tick) < line_end) {
      if (next_tag < next_tick) {
        if (in_code_block()) {
          break;
        }
        // '#' must be at start-of-line or preceded by whitespace.
        const bool starts_tag =
          next_tag == begin || next_tag == span_end ||
          absl::ascii_isspace(static_cast<unsigned char>(text[next_tag - 1]));
        const auto length =
          starts_tag ? TagLength(text.substr(0, line_end).substr(next_tag + 1))
                     : 0;
        if (starts_tag) {
          tags.push_back({.tag = std::string{text.substr(next_tag + 1, length)},
                          .line_number = body.LineOffset() + line_number});
        }
        next_tag = FindTag(text, next_tag + 1 + length);
        continue;
      }
      const auto run_end = EndOfRun(text, next_tick);
      const auto before = std::max(begin, span_end);
      const auto length =
        run_end - next_tick -
        (IsEscaped(text.substr(before, next_tick - before)) ? 1 : 0);
      auto close = std::string_view::npos;
      if (length > 0) {
        close = EndOfNextRun(text.substr(0, line_end), run_end, length);
      }
      if (length > 0 && close == std::string_view::npos) {
        if (in_code_block()) {
          break;
        }
        if (later.paragraph_end <= begin) {
          later = TicksBehind(text, line_number, lines, code_blocks);
        }
        const auto last = later.last_of_length.find(length);
        if (last != later.last_of_length.end() && last->second > run_end) {
          close = EndOfNextRun(text, run_end, length);
        }
      }
      if (close == std::string_view::npos) {
        next_tick = text.find('`', run_end);
        continue;
      }
      span_end = close;
      next_tick = text.find('`', close);
      if (next_tag < close) {
        next_tag = FindTag(text, close);
      }
    }
  }
  return tags;
}

}  // namespace markdown_utils
}  // namespace duckdb
