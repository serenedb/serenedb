////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

// SQL pretty-printer that uses the PEG tokenizer for lexical analysis.

#include "iresearch/parser/peg/sql_formatter.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include "iresearch/utils/utf8_grapheme.hpp"

namespace duckdb {

// ─────────────────────────────────────────────────────────────────────────────
// SQLFormatter class declaration
// ─────────────────────────────────────────────────────────────────────────────

class OpaqueTexts {
 public:
  static constexpr char kText = '\x01';
  static constexpr char kLines = '\x02';
  static constexpr char kLineComment = '\x03';

  void Append(std::string& out, std::string text) {
    const auto first_line = std::string_view{text}.substr(0, text.find('\n'));
    const char marker = text.starts_with("--")            ? kLineComment
                        : first_line.size() < text.size() ? kLines
                                                          : kText;
    const auto width = irs::utf8_utils::RenderWidth(first_line);
    const auto marker_width =
      irs::utf8_utils::RenderWidth(std::string_view{&marker, 1});
    const auto filler = width - std::min(width, marker_width);
    out += marker;
    out.append(filler, '_');
    _texts.push_back({std::move(text), filler});
  }

  std::string Restore(std::string_view formatted) const {
    std::string result;
    auto next = _texts.begin();
    for (idx_t k = 0; k < formatted.size(); k++) {
      if (formatted[k] < kText || formatted[k] > kLineComment) {
        result += formatted[k];
        continue;
      }
      result += next->text;
      k += next->filler;
      ++next;
    }
    return result;
  }

 private:
  struct Text {
    std::string text;
    size_t filler;
  };

  std::vector<Text> _texts;
};

static bool IsOpaque(const MatcherToken& token) {
  return token.type == TokenType::STRING_LITERAL ||
         absl::c_any_of(token.text, [](char c) {
           return c == '\'' || c == '"' || c == '`' || absl::ascii_isspace(c) ||
                  absl::ascii_iscntrl(c);
         });
}

static bool IsStarExcept(const std::vector<MatcherToken>& tokens, idx_t i) {
  return i > 0 && i + 2 < tokens.size() && tokens[i - 1].text == "*" &&
         absl::EqualsIgnoreCase(tokens[i].text, "EXCEPT") &&
         tokens[i + 1].text == "(" &&
         tokens[i + 2].type == TokenType::IDENTIFIER;
}

static bool HoldsLineComment(std::string_view line) {
  return line.contains(OpaqueTexts::kLineComment);
}

static bool HoldsLines(std::string_view line) {
  return line.contains(OpaqueTexts::kLines);
}

class SQLFormatter {
 public:
  explicit SQLFormatter(const FormatterConfig& config);
  std::string Format(const std::string& sql);

 private:
  const FormatterConfig& config;

  // Keyword classification helpers
  static bool IsClauseKeyword(std::string_view kw);
  static bool IsJoinModifier(std::string_view kw);
  static bool IsClauseKeywordLine(std::string_view trimmed);
  static bool ShouldUppercase(std::string_view kw);

  // Token lookahead helpers
  static std::string PeekKeyword(const std::vector<MatcherToken>& tokens,
                                 idx_t i, idx_t offset);
  static idx_t DetectCompoundClause(const std::vector<MatcherToken>& tokens,
                                    idx_t i, std::string& compound_text,
                                    std::string& original_text);

  // Line helpers (shared by Phases 2-5)
  static idx_t LeadingSpaces(std::string_view line);
  static std::string_view TrimLeft(
    std::string_view line ABSL_ATTRIBUTE_LIFETIME_BOUND);
  static std::vector<std::string> SplitLines(const std::string& formatted);
  static std::string JoinLines(const std::vector<std::string>& lines);

  // Phase 1: token-stream -> multiline string
  std::string ApplyCase(const std::string& upper_kw, std::string_view orig_kw,
                        bool is_structural = false) const;
  std::string FormatMultiline(const std::string& sql,
                              const std::vector<MatcherToken>& tokens,
                              OpaqueTexts& opaque) const;

  // Phase 2: inline short struct literals
  std::string InlineStructLiterals(const std::string& formatted) const;

  // Phase 3: inline short clauses
  std::string MergeShortClauses(const std::string& formatted) const;

  // Phase 4: lift first WHERE/HAVING predicate onto the keyword's line
  static bool IsConditionClauseLine(std::string_view trimmed);
  static bool StartsWithConjunction(std::string_view trimmed);
  std::string CollapseFirstCondition(const std::string& formatted) const;

  // Phase 5: expand CREATE TABLE column list to one column per line
  static void ForEachTopLevelPart(std::string_view s, auto&& on_part);
  static std::vector<std::string_view> SplitTopLevelCommas(
    std::string_view s ABSL_ATTRIBUTE_LIFETIME_BOUND);
  static idx_t FindMatchingClose(std::string_view s, idx_t open_pos);
  static idx_t MatchCreateTablePrefix(std::string_view trimmed);
  std::string ExpandTableDefinition(const std::string& formatted) const;

  // Phase 6: expand long CASE expressions to one WHEN/ELSE per line
  static bool MatchKeywordAt(const std::string& s, idx_t pos,
                             const char* keyword);
  static idx_t FindKeywordAny(const std::string& s, idx_t from_pos,
                              const char* keyword);
  static idx_t FindCaseEnd(const std::string& s, idx_t case_pos);
  static std::vector<std::string> SplitCaseBranches(const std::string& content);
  std::string ExpandCaseExpressions(const std::string& formatted) const;

  // Phase 7: expand long parenthesized comma-lists to one value per line
  static idx_t FindLongestParenList(std::string_view line, idx_t from_pos);
  std::string ExpandLongParenLists(const std::string& formatted) const;
};

// ─────────────────────────────────────────────────────────────────────────────
// Constructor and top-level Format
// ─────────────────────────────────────────────────────────────────────────────

SQLFormatter::SQLFormatter(const FormatterConfig& config) : config(config) {}

std::string SQLFormatter::Format(const std::string& sql) {
  std::vector<MatcherToken> tokens;
  HighlightTokenizerBehavior behavior(sql, tokens);
  CompiledGrammar::Base().GetTokenizer().TokenizeInput(behavior);
  if (!tokens.empty()) {
    auto back_type = tokens.back().type;
    if (back_type == TokenType::END_OF_INPUT ||
        back_type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
      tokens.pop_back();
    }
  }

  if (tokens.empty()) {
    return sql;
  }

  OpaqueTexts opaque;
  std::string multiline = FormatMultiline(sql, tokens, opaque);
  std::string struct_inlined = InlineStructLiterals(multiline);
  std::string merged = MergeShortClauses(struct_inlined);
  std::string collapsed = CollapseFirstCondition(merged);
  std::string expanded = ExpandTableDefinition(collapsed);
  std::string case_expanded = ExpandCaseExpressions(expanded);
  std::string result = ExpandLongParenLists(case_expanded);
  // Strip trailing whitespace/newlines from the final output.
  while (!result.empty() && (result.back() == '\n' || result.back() == '\r' ||
                             result.back() == ' ')) {
    result.pop_back();
  }
  return opaque.Restore(result);
}

// ─────────────────────────────────────────────────────────────────────────────
// Keyword classification helpers
// ─────────────────────────────────────────────────────────────────────────────

//! Returns true if kw (already uppercased) is a structural clause keyword that
//! starts a new line in the formatted output.
bool SQLFormatter::IsClauseKeyword(std::string_view kw) {
  static const case_insensitive_set_view_t clause_keywords = {
    "SELECT",  "FROM",    "WHERE",     "HAVING",    "LIMIT",  "OFFSET",
    "JOIN",    "UNION",   "INTERSECT", "EXCEPT",    "WITH",   "INSERT",
    "UPDATE",  "DELETE",  "SET",       "RETURNING", "VALUES", "CREATE",
    "DROP",    "ALTER",   "TRUNCATE",  "QUALIFY",   "PIVOT",  "UNPIVOT",
    "REFRESH", "INSTALL", "LOAD",      "ATTACH",    "DETACH", "CHECKPOINT",
    "FORCE",   "COPY"};
  return clause_keywords.contains(kw);
}

bool SQLFormatter::IsJoinModifier(std::string_view kw) {
  return kw == "INNER" || kw == "LEFT" || kw == "RIGHT" || kw == "FULL" ||
         kw == "CROSS" || kw == "NATURAL";
}

//! Complete set of clause keyword *strings* as they appear in the formatted
//! output (single words AND compound forms).  Used by the post-processing pass.
bool SQLFormatter::IsClauseKeywordLine(std::string_view trimmed) {
  static const case_insensitive_set_view_t all_clause_strings = {
    // Single-word clause starters
    "SELECT", "FROM", "WHERE", "HAVING", "LIMIT", "OFFSET", "JOIN", "UNION",
    "INTERSECT", "EXCEPT", "WITH", "INSERT", "UPDATE", "DELETE", "SET",
    "RETURNING", "VALUES", "CREATE", "DROP", "ALTER", "TRUNCATE", "QUALIFY",
    "PIVOT", "UNPIVOT", "REFRESH", "INSTALL", "LOAD", "ATTACH", "DETACH",
    "CHECKPOINT", "COPY", "FORCE",
    // Compound clause keywords
    "GROUP BY", "ORDER BY", "PARTITION BY", "UNION ALL", "UNION DISTINCT",
    "INTERSECT ALL", "INTERSECT DISTINCT", "EXCEPT ALL", "EXCEPT DISTINCT",
    "INNER JOIN", "CROSS JOIN", "NATURAL JOIN", "LEFT JOIN", "LEFT OUTER JOIN",
    "RIGHT JOIN", "RIGHT OUTER JOIN", "FULL JOIN", "FULL OUTER JOIN",
    "INSERT INTO", "DELETE FROM", "ON CONFLICT", "WITH RECURSIVE",
    "FORCE CHECKPOINT",
    // DDL compound keywords
    "CREATE TABLE", "CREATE VIEW", "CREATE INDEX", "CREATE UNIQUE INDEX",
    "CREATE SCHEMA", "CREATE SEQUENCE", "CREATE MACRO", "CREATE FUNCTION",
    "CREATE TYPE", "CREATE TEMP TABLE", "CREATE TEMP VIEW",
    "CREATE TEMPORARY TABLE", "CREATE TEMPORARY VIEW",
    "CREATE OR REPLACE TABLE", "CREATE OR REPLACE VIEW",
    "CREATE OR REPLACE INDEX", "CREATE OR REPLACE MACRO",
    "CREATE OR REPLACE FUNCTION", "CREATE OR REPLACE TYPE",
    "CREATE OR REPLACE TEMP TABLE", "CREATE OR REPLACE TEMP VIEW",
    "CREATE OR REPLACE TEMPORARY TABLE", "CREATE OR REPLACE TEMPORARY VIEW",
    "ALTER TABLE"};
  return all_clause_strings.contains(trimmed);
}

//! Structural keywords that are always uppercased.  Unreserved keywords used
//! as identifiers (e.g. "name", "value", "type") are excluded so their
//! original casing is preserved.
bool SQLFormatter::ShouldUppercase(std::string_view kw) {
  static const case_insensitive_set_view_t uppercase_set = {
    "SELECT",     "DISTINCT",     "FROM",      "WHERE",      "HAVING",
    "LIMIT",      "OFFSET",       "GROUP",     "BY",         "ORDER",
    "UNION",      "INTERSECT",    "EXCEPT",    "ALL",        "JOIN",
    "INNER",      "LEFT",         "RIGHT",     "FULL",       "OUTER",
    "CROSS",      "NATURAL",      "ON",        "USING",      "WITH",
    "RECURSIVE",  "INSERT",       "INTO",      "UPDATE",     "DELETE",
    "MERGE",      "MATCHED",      "SET",       "VALUES",     "RETURNING",
    "OVERRIDING", "CREATE",       "DROP",      "ALTER",      "TRUNCATE",
    "TABLE",      "VIEW",         "INDEX",     "SCHEMA",     "DATABASE",
    "SEQUENCE",   "MATERIALIZED", "TEMP",      "TEMPORARY",  "IF",
    "NOT",        "EXISTS",       "OR",        "REPLACE",    "UNIQUE",
    "PRIMARY",    "KEY",          "FOREIGN",   "REFERENCES", "DEFAULT",
    "CONSTRAINT", "CHECK",        "GENERATED", "ALWAYS",     "IDENTITY",
    "STORED",     "VIRTUAL",      "COLUMN",    "ADD",        "RENAME",
    "COPY",       "AND",          "OR",        "NOT",        "IS",
    "NULL",       "TRUE",         "FALSE",     "IN",         "LIKE",
    "ILIKE",      "GLOB",         "BETWEEN",   "SIMILAR",    "SOME",
    "ANY",        "EXISTS",       "OVERLAPS",  "CASE",       "WHEN",
    "THEN",       "ELSE",         "END",       "AS",         "ASC",
    "DESC",       "NULLS",        "FIRST",     "LAST",       "OVER",
    "PARTITION",  "ROWS",         "RANGE",     "GROUPS",     "UNBOUNDED",
    "PRECEDING",  "FOLLOWING",    "CURRENT",   "ROW",        "EXCLUDE",
    "TIES",       "OTHERS",       "CAST",      "TRY_CAST",   "QUALIFY",
    "PIVOT",      "UNPIVOT",      "IN",        "BEGIN",      "COMMIT",
    "ROLLBACK",   "TRANSACTION",  "SAVEPOINT", "RELEASE",    "EXPLAIN",
    "ANALYZE",    "DESCRIBE",     "SHOW",      "PRAGMA",     "ATTACH",
    "DETACH",     "CHECKPOINT",   "VACUUM",    "LOAD",       "INSTALL",
    "FORCE",      "POSITIONAL",   "ASOF",      "LATERAL",    "TABLESAMPLE",
    "REPEATABLE", "USING",        "SYSTEM",    "BERNOULLI",  "RESERVOIR",
    "NEAREST",    "APPROX",       "EXACT",     "DISTANCE",   "SIMILARITY"};
  return uppercase_set.contains(kw);
}

// ─────────────────────────────────────────────────────────────────────────────
// Token lookahead helpers
// ─────────────────────────────────────────────────────────────────────────────

std::string SQLFormatter::PeekKeyword(const std::vector<MatcherToken>& tokens,
                                      idx_t i, idx_t offset) {
  idx_t j = i + offset;
  if (j < tokens.size() && tokens[j].type == TokenType::KEYWORD) {
    return absl::AsciiStrToUpper(tokens[j].text);
  }
  return "";
}

//! Detect a compound clause keyword starting at tokens[i].
//! Returns the number of *additional* tokens consumed (caller advances by
//! 1+return). Returns static_cast<idx_t>(-1) if tokens[i] is NOT a clause
//! keyword. Fills compound_text with the uppercased keyword string (e.g. "GROUP
//! BY"). Fills original_text with the original token text joined by spaces
//! (e.g. "group by").
idx_t SQLFormatter::DetectCompoundClause(
  const std::vector<MatcherToken>& tokens, idx_t i, std::string& compound_text,
  std::string& original_text) {
  // clang-format off
	//! Fixed multi-word clause keyword patterns.
	static const std::vector<std::vector<const char *>> kFixedCompounds = {
	    // Two-word clauses
	    {"GROUP",     "BY"      },
	    {"ORDER",     "BY"      },
	    {"PARTITION", "BY"      },
	    {"ALTER",     "TABLE"   },
	    {"INSERT",    "INTO"    },
	    {"DELETE",    "FROM"    },
	    {"ON",        "CONFLICT"},
	    {"FORCE",     "CHECKPOINT"},
	    // Set operations with qualifier
	    {"UNION",     "ALL"     }, {"UNION",     "DISTINCT"},
	    {"INTERSECT", "ALL"     }, {"INTERSECT", "DISTINCT"},
	    {"EXCEPT",    "ALL"     }, {"EXCEPT",    "DISTINCT"},
	    // JOIN variants
	    {"INNER",   "JOIN"             },
	    {"CROSS",   "JOIN"             },
	    {"NATURAL", "JOIN"             },
	    {"LEFT",    "JOIN"             }, {"LEFT",  "OUTER", "JOIN"},
	    {"RIGHT",   "JOIN"             }, {"RIGHT", "OUTER", "JOIN"},
	    {"FULL",    "JOIN"             }, {"FULL",  "OUTER", "JOIN"},
	    // WITH RECURSIVE
	    {"WITH",    "RECURSIVE"        },
	    // Special CREATE form
	    {"CREATE",  "UNIQUE", "INDEX"  },
	};
	// CREATE [OR REPLACE] [TEMP | TEMPORARY] <object> -- generated from prefixes x objects.
	static const std::vector<std::vector<const char *>> kCreatePrefixes = {
	    {"CREATE"},
	    {"CREATE", "TEMP"},
	    {"CREATE", "TEMPORARY"},
	    {"CREATE", "OR", "REPLACE"},
	    {"CREATE", "OR", "REPLACE", "TEMP"},
	    {"CREATE", "OR", "REPLACE", "TEMPORARY"},
	};
	static const std::vector<const char *> kCreateObjects = {
	    "TABLE", "VIEW", "INDEX", "SCHEMA", "SEQUENCE", "MACRO", "FUNCTION", "TYPE",
	};
  // clang-format on
  static const std::vector<std::vector<const char*>> kCompoundKeywords = [&] {
    auto result = kFixedCompounds;
    for (const auto& prefix : kCreatePrefixes) {
      for (const char* obj : kCreateObjects) {
        auto entry = prefix;
        entry.push_back(obj);
        result.push_back(std::move(entry));
      }
    }
    return result;
  }();

  const std::string kw = absl::AsciiStrToUpper(tokens[i].text);

  // Find the longest compound keyword pattern whose first word matches kw.
  idx_t best_extra = static_cast<idx_t>(-1);
  const std::vector<const char*>* best_match = nullptr;

  for (const auto& entry : kCompoundKeywords) {
    if (kw != entry[0]) {
      continue;
    }
    bool matched = true;
    for (idx_t k = 1; k < entry.size(); k++) {
      if (PeekKeyword(tokens, i, k) != entry[k]) {
        matched = false;
        break;
      }
    }
    if (matched) {
      idx_t extra = static_cast<idx_t>(entry.size()) - 1;
      if (best_match == nullptr || extra > best_extra) {
        best_extra = extra;
        best_match = &entry;
      }
    }
  }

  if (best_match != nullptr) {
    compound_text = kw;
    original_text = tokens[i].text;
    for (idx_t k = 1; k <= best_extra; k++) {
      absl::StrAppend(&compound_text, " ", (*best_match)[k]);
      absl::StrAppend(&original_text, " ", tokens[i + k].text);
    }
    return best_extra;
  }

  // Single-word clause keyword or join modifier.
  if (IsClauseKeyword(kw) || IsJoinModifier(kw)) {
    compound_text = kw;
    original_text = tokens[i].text;
    return 0;
  }

  return static_cast<idx_t>(-1);
}

// ─────────────────────────────────────────────────────────────────────────────
// Line helpers (used by Phases 2-5)
// ─────────────────────────────────────────────────────────────────────────────

idx_t SQLFormatter::LeadingSpaces(std::string_view line) {
  idx_t n = 0;
  while (n < line.size() && line[n] == ' ') {
    n++;
  }
  return n;
}

std::string_view SQLFormatter::TrimLeft(std::string_view line) {
  return line.substr(LeadingSpaces(line));
}

std::vector<std::string> SQLFormatter::SplitLines(
  const std::string& formatted) {
  std::vector<std::string> lines;
  idx_t start = 0;
  for (idx_t k = 0; k <= formatted.size(); k++) {
    if (k == formatted.size() || formatted[k] == '\n') {
      lines.push_back(formatted.substr(start, k - start));
      start = k + 1;
    }
  }
  return lines;
}

std::string SQLFormatter::JoinLines(const std::vector<std::string>& lines) {
  return absl::StrJoin(lines, "\n");
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 1: token-stream -> multiline string
// ─────────────────────────────────────────────────────────────────────────────

//! Apply keyword_case to a keyword.  upper_kw is the uppercased form,
//! orig_kw is the original token text (or joined original tokens for
//! compounds). is_structural=true means the keyword is a clause/set-operator
//! keyword that is always uppercased in UPPER mode (bypasses the
//! ShouldUppercase whitelist check).
std::string SQLFormatter::ApplyCase(const std::string& upper_kw,
                                    std::string_view orig_kw,
                                    bool is_structural) const {
  switch (config.keyword_case) {
    case KeywordCase::UPPER:
      if (is_structural || ShouldUppercase(upper_kw)) {
        return upper_kw;
      }
      return std::string(orig_kw);
    case KeywordCase::LOWER:
      return absl::AsciiStrToLower(upper_kw);
    case KeywordCase::PRESERVE:
      return std::string(orig_kw);
    default:
      return upper_kw;
  }
}

std::string SQLFormatter::FormatMultiline(
  const std::string& sql, const std::vector<MatcherToken>& tokens,
  OpaqueTexts& opaque) const {
  std::string result;
  result.reserve(tokens.size() * 8);

  bool at_line_start = true;
  bool after_clause = false;
  bool prev_was_keyword = false;
  bool in_between =
    false;  // true after BETWEEN keyword, cleared after next AND
  std::string last_clause;  // uppercased text of the most recent clause keyword
  // Uppercase text of the most recent keyword token -- used to decide whether
  // to insert a space before '('.  Only operator/conditional keywords like IN,
  // EXISTS, NOT, SOME, ANY, ALL need a space; function-like or type keywords
  // (COALESCE, DECIMAL, VARCHAR, CAST, ...) should not get one.
  std::string prev_keyword;

  // Per-paren level state: tracks indentation and whether clauses were emitted
  // inside.
  struct ParenInfo {
    bool has_clauses;
    int32_t close_indent;  //! indent for the closing ')'
    int32_t
      inner_clause_indent;  //! indent for clause keywords inside this paren
  };
  std::vector<ParenInfo> paren_stack;

  const auto indent_size = static_cast<int32_t>(config.indent_size);

  auto write_indent = [&](int32_t n) {
    for (int32_t j = 0; j < n; j++) {
      result += ' ';
    }
    at_line_start = false;
  };
  auto write_newline = [&] {
    result += '\n';
    at_line_start = true;
  };
  idx_t i = 0;
  auto follows_dot = [&] { return i > 0 && tokens[i - 1].text == "."; };
  auto write_space = [&] {
    if (!at_line_start && !result.empty() && result.back() != ' ' &&
        result.back() != '(' && !follows_dot() && result.back() != '[' &&
        result.back() != ':') {
      result += ' ';
    }
  };
  auto clause_indent = [&]() -> int32_t {
    return paren_stack.empty() ? 0 : paren_stack.back().inner_clause_indent;
  };
  auto content_indent = [&]() -> int32_t {
    return clause_indent() + indent_size;
  };

  auto emit_clause = [&](const std::string& kw_text,
                         const std::string& upper_compound,
                         const std::string& upper_last_word) {
    if (!result.empty() && !at_line_start) {
      write_newline();
      write_indent(clause_indent());
    } else if (at_line_start && clause_indent() > 0) {
      write_indent(clause_indent());
    }
    result += kw_text;
    at_line_start = false;
    after_clause = true;
    prev_was_keyword = true;
    prev_keyword = upper_last_word;
    last_clause = upper_compound;
    if (!paren_stack.empty()) {
      paren_stack.back().has_clauses = true;
    }
  };

  const auto continues_string = [&](idx_t i) {
    if (i + 1 == tokens.size() || tokens[i].type != TokenType::STRING_LITERAL ||
        tokens[i + 1].type != TokenType::STRING_LITERAL) {
      return false;
    }
    const auto end = tokens[i].offset + tokens[i].text.size();
    return std::string_view{sql}
             .substr(end, tokens[i + 1].offset - end)
             .find('\n') != std::string_view::npos;
  };

  while (i < tokens.size()) {
    const auto& tok = tokens[i];

    if (tok.type == TokenType::TERMINATOR) {
      after_clause = false;
      prev_was_keyword = false;
      in_between = false;
      last_clause.clear();
      result += ';';
      at_line_start = false;
      // A semicolon ends a statement; the next statement starts on a new line.
      // Preserve blank lines from the original SQL between statements.
      if (i + 1 < tokens.size()) {
        write_newline();
        idx_t end_of_semi = tok.offset + tok.text.size();
        idx_t next_start = tokens[i + 1].offset;
        idx_t newline_count = 0;
        for (idx_t k = end_of_semi; k < next_start && k < sql.size(); k++) {
          if (sql[k] == '\n') {
            newline_count++;
          }
        }
        // Two or more newlines in the gap means there was a blank line.
        if (newline_count >= 2) {
          write_newline();
        }
      }
      i++;
      continue;
    }

    if (tok.type == TokenType::COMMENT) {
      // Strip trailing newline from comment text -- we manage newlines
      // ourselves.
      std::string_view comment_text = tok.text;
      while (!comment_text.empty() &&
             (comment_text.back() == '\n' || comment_text.back() == '\r')) {
        comment_text.remove_suffix(1);
      }
      bool is_block = comment_text.size() >= 2 && comment_text[0] == '/' &&
                      comment_text[1] == '*';
      bool is_line = comment_text.size() >= 2 && comment_text[0] == '-' &&
                     comment_text[1] == '-';
      // Block comments before the first statement go at column 0.
      if (is_block && result.empty()) {
        // no space prefix
      } else if (is_block && at_line_start) {
        write_indent(clause_indent());
      } else {
        write_space();
      }
      opaque.Append(result, std::string{comment_text});
      if (is_line || is_block) {
        write_newline();
      }
      after_clause = false;
      prev_was_keyword = false;
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == "(") {
      // Insert a space before '(' for most keywords (e.g. AS, IN, EXISTS,
      // OVER, FILTER, USING ...) but NOT for function-like keywords or type
      // names where no space is conventional (COALESCE, CAST, DECIMAL, ...).
      static const case_insensitive_set_view_t no_space_before_paren = {
        "COALESCE",      "NULLIF",    "CAST",        "TRY_CAST",
        "EXTRACT",       "OVERLAY",   "POSITION",    "SUBSTRING",
        "TRIM",          "GROUPING",  "GROUPING_ID", "TREAT",
        "XMLATTRIBUTES", "XMLCONCAT", "XMLELEMENT",  "XMLFOREST",
        "XMLNAMESPACES", "XMLPARSE",  "XMLPI",       "XMLROOT",
        "XMLSERIALIZE",  "XMLTABLE",  "XMLEXISTS",   "BIGINT",
        "BIT",           "BOOLEAN",   "CHAR",        "CHARACTER",
        "DEC",           "DECIMAL",   "FLOAT",       "INT",
        "INTEGER",       "INTERVAL",  "MAP",         "NATIONAL",
        "NCHAR",         "NUMERIC",   "PRECISION",   "REAL",
        "SMALLINT",      "STRUCT",    "TIME",        "TIMESTAMP",
        "TUPLE",         "VARCHAR",
      };
      if (prev_was_keyword && !no_space_before_paren.contains(prev_keyword) &&
          !at_line_start) {
        write_space();
      }
      after_clause = false;
      prev_was_keyword = false;
      result += '(';
      at_line_start = false;
      int32_t ci = content_indent();
      paren_stack.push_back({false, ci, ci + indent_size});
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == ")") {
      after_clause = false;
      prev_was_keyword = false;
      bool had_clauses = !paren_stack.empty() && paren_stack.back().has_clauses;
      int32_t close_ind =
        paren_stack.empty() ? 0 : paren_stack.back().close_indent;
      if (!paren_stack.empty()) {
        paren_stack.pop_back();
      }
      if (had_clauses && !at_line_start) {
        write_newline();
        write_indent(close_ind);
      }
      result += ')';
      at_line_start = false;
      i++;
      continue;
    }

    // { (struct literal) -- always multiline; phase 2 inlines short ones.
    if (tok.type == TokenType::OPERATOR && tok.text == "{") {
      prev_was_keyword = false;
      if (after_clause) {
        write_newline();
        write_indent(content_indent());
        after_clause = false;
      } else {
        write_space();
      }
      result += '{';
      at_line_start = false;
      int32_t ci = content_indent();
      paren_stack.push_back({true, ci, ci + indent_size});
      after_clause = true;
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == "}") {
      after_clause = false;
      prev_was_keyword = false;
      int32_t close_ind =
        paren_stack.empty() ? 0 : paren_stack.back().close_indent;
      if (!paren_stack.empty()) {
        paren_stack.pop_back();
      }
      if (!at_line_start) {
        write_newline();
        write_indent(close_ind);
      }
      result += '}';
      at_line_start = false;
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == "[") {
      after_clause = false;
      prev_was_keyword = false;
      if (!at_line_start && !result.empty() && result.back() != ' ' &&
          result.back() != '(' && result.back() != '[' && !follows_dot()) {
        result += ' ';
      }
      result += '[';
      at_line_start = false;
      // Brackets are array literals -- push a paren level to keep commas
      // inline.
      int32_t ci = content_indent();
      paren_stack.push_back({false, ci, ci + indent_size});
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == "]") {
      after_clause = false;
      prev_was_keyword = false;
      if (!paren_stack.empty()) {
        paren_stack.pop_back();
      }
      // Remove trailing space before ']' if present.
      if (!result.empty() && result.back() == ' ') {
        result.pop_back();
      }
      result += ']';
      at_line_start = false;
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == ",") {
      after_clause = false;
      prev_was_keyword = false;
      result += ',';
      at_line_start = false;
      if (paren_stack.empty() || paren_stack.back().has_clauses) {
        write_newline();
        write_indent(content_indent());
      } else {
        result += ' ';
      }
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == ".") {
      after_clause = false;
      prev_was_keyword = false;
      if (!result.empty() && result.back() == ' ') {
        result.pop_back();
      }
      result += '.';
      at_line_start = false;
      i++;
      continue;
    }

    // : (struct literal key-value separator) -- no space before, space after.
    if (tok.type == TokenType::OPERATOR && tok.text == ":") {
      after_clause = false;
      prev_was_keyword = false;
      if (!result.empty() && result.back() == ' ' && !result.ends_with(": ")) {
        result.pop_back();
      }
      result += ": ";
      at_line_start = false;
      i++;
      continue;
    }

    // :: (typecast) binds tightly -- no spaces around it.
    if (tok.type == TokenType::OPERATOR && tok.text == "::") {
      after_clause = false;
      prev_was_keyword = false;
      if (!result.empty() && result.back() == ' ') {
        result.pop_back();
      }
      result += "::";
      at_line_start = false;
      i++;
      continue;
    }

    if (tok.type == TokenType::OPERATOR && tok.text == "$" &&
        i + 1 < tokens.size() &&
        (tokens[i + 1].type == TokenType::IDENTIFIER ||
         tokens[i + 1].type == TokenType::KEYWORD ||
         tokens[i + 1].type == TokenType::NUMBER_LITERAL)) {
      if (after_clause) {
        write_newline();
        write_indent(content_indent());
        after_clause = false;
      } else {
        write_space();
      }
      absl::StrAppend(&result, "$", tokens[i + 1].text);
      at_line_start = false;
      prev_was_keyword = false;
      prev_keyword.clear();
      i += 2;
      continue;
    }

    if (tok.type == TokenType::KEYWORD) {
      std::string compound_text;
      std::string original_text;
      idx_t extra =
        DetectCompoundClause(tokens, i, compound_text, original_text);

      if (extra != static_cast<idx_t>(-1)) {
        // COPY tablename FROM -- FROM should not start a new clause line.
        if ((compound_text == "FROM" && last_clause == "COPY") ||
            IsStarExcept(tokens, i)) {
          // Fall through to the regular keyword path below.
        } else {
          auto sp = compound_text.rfind(' ');
          const std::string last_word = (sp == std::string::npos)
                                          ? compound_text
                                          : compound_text.substr(sp + 1);
          emit_clause(
            ApplyCase(compound_text, original_text, /*is_structural=*/true),
            compound_text, last_word);
          // WITH / WITH RECURSIVE: keep CTE name on the same line
          if (compound_text == "WITH" || compound_text == "WITH RECURSIVE") {
            after_clause = false;
          }
          i += 1 + extra;
          continue;
        }
      }

      const std::string upper = absl::AsciiStrToUpper(tok.text);

      if (upper == "BETWEEN") {
        in_between = true;
      }

      if (upper == "AND" || upper == "OR") {
        // AND after BETWEEN is part of the BETWEEN expression, not a
        // conjunction.
        if (upper == "AND" && in_between) {
          in_between = false;
          write_space();
          result += ApplyCase(upper, tok.text, /*is_structural=*/true);
          at_line_start = false;
          prev_was_keyword = true;
          prev_keyword = upper;
          i++;
          continue;
        }
        // AND/OR inside parentheses that have no clause keywords are part of
        // an expression (e.g. (a = 1 AND b = 2)), not structural conjunctions.
        bool inside_expression_parens =
          !paren_stack.empty() && !paren_stack.back().has_clauses;
        if (inside_expression_parens) {
          write_space();
          result += ApplyCase(upper, tok.text, /*is_structural=*/true);
          at_line_start = false;
          prev_was_keyword = true;
          prev_keyword = upper;
          i++;
          continue;
        }
        if (!at_line_start) {
          write_newline();
        }
        write_indent(content_indent());
        result += ApplyCase(upper, tok.text, /*is_structural=*/true);
        at_line_start = false;
        after_clause = false;
        prev_was_keyword = true;
        prev_keyword = upper;
        i++;
        continue;
      }

      if (after_clause) {
        write_newline();
        write_indent(content_indent());
        after_clause = false;
      } else if (!result.empty() && !follows_dot()) {
        write_space();
      }
      result += ApplyCase(upper, tok.text);
      at_line_start = false;
      prev_was_keyword = true;
      prev_keyword = upper;
      i++;
      continue;
    }

    if (after_clause) {
      write_newline();
      write_indent(content_indent());
      after_clause = false;
    } else if (!result.empty() && !follows_dot()) {
      write_space();
    }
    if (IsOpaque(tok)) {
      std::string text{tok.text};
      for (; continues_string(i); i++) {
        absl::StrAppend(&text, "\n", tokens[i + 1].text);
      }
      opaque.Append(result, std::move(text));
    } else {
      result += tok.text;
    }
    at_line_start = false;
    prev_was_keyword = false;
    prev_keyword.clear();
    i++;
  }

  return result;
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 2: inline short struct literals
// ─────────────────────────────────────────────────────────────────────────────

//! Walk through the formatted output and inline short struct literals.
//! A struct literal that was expanded to multiple lines ('{' on one line,
//! entries on subsequent lines, '}' on its own line) is collapsed back to
//! a single line when the result fits within inline_threshold.
std::string SQLFormatter::InlineStructLiterals(
  const std::string& formatted) const {
  if (config.inline_threshold == 0) {
    return formatted;
  }

  std::vector<std::string> lines = SplitLines(formatted);
  std::vector<std::string> out;
  out.reserve(lines.size());

  for (idx_t i = 0; i < lines.size();) {
    const std::string& line = lines[i];
    const auto trimmed = TrimLeft(line);

    // Look for lines whose trimmed content ends with '{'.
    if (!trimmed.empty() && trimmed.back() == '{') {
      // Find the closing '}' line.
      idx_t close_line = i + 1;
      bool found_close = false;
      while (close_line < lines.size()) {
        if (TrimLeft(lines[close_line]) == "}") {
          found_close = true;
          break;
        }
        close_line++;
      }
      const bool has_line_comment = std::any_of(
        lines.begin() + static_cast<int64_t>(i),
        lines.begin() + static_cast<int64_t>(close_line), HoldsLineComment);
      if (found_close && close_line > i + 1 && !has_line_comment) {
        // Build the flat content inside the braces.
        std::string flat;
        for (idx_t k = i + 1; k < close_line; k++) {
          absl::StrAppend(&flat, flat.empty() ? "" : " ", TrimLeft(lines[k]));
        }
        // Merge: line with '{' + space + flat content + space + '}'
        auto merged = absl::StrCat(line, " ", flat, " }");
        if (irs::utf8_utils::RenderWidth(merged) <= config.inline_threshold) {
          out.push_back(std::move(merged));
          i = close_line + 1;
          continue;
        }
      }
    }

    out.push_back(std::move(lines[i]));
    i++;
  }

  return JoinLines(out);
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3: inline short clauses
// ─────────────────────────────────────────────────────────────────────────────

//! Post-processing pass: walk through the already-formatted multiline output
//! and merge clause-keyword lines with their content when the combined line
//! fits within config.inline_threshold characters.
//!
//! A clause is only inlined when its content is "simple" -- that is, none of
//! the content lines is itself a clause keyword (which would indicate a nested
//! subquery structure that shouldn't be flattened).
std::string SQLFormatter::MergeShortClauses(
  const std::string& formatted) const {
  if (config.inline_threshold == 0) {
    return formatted;
  }

  std::vector<std::string> lines = SplitLines(formatted);
  std::vector<std::string> out;
  out.reserve(lines.size());

  for (idx_t i = 0; i < lines.size();) {
    const std::string& line = lines[i];
    const idx_t clause_ind = LeadingSpaces(line);
    const auto trimmed = TrimLeft(line);

    if (!trimmed.empty() && IsClauseKeywordLine(trimmed)) {
      const idx_t content_ind = clause_ind + config.indent_size;
      bool is_simple = true;
      idx_t j = i + 1;
      idx_t content_end = i + 1;

      while (j < lines.size()) {
        const std::string& cline = lines[j];
        const auto ctrimmed = TrimLeft(cline);
        if (ctrimmed.empty()) {
          break;
        }
        const idx_t cind = LeadingSpaces(cline);
        if (cind <= clause_ind) {
          break;
        }
        if (cind > content_ind) {
          is_simple = false;
          break;
        }
        if (IsClauseKeywordLine(ctrimmed)) {
          is_simple = false;
          break;
        }
        content_end = j + 1;
        if (HoldsLines(cline)) {
          break;
        }
        j++;
      }

      if (is_simple && content_end > i + 1) {
        // A line with a -- comment can only be the last content line
        // when inlining, because inlining would make the comment
        // swallow any text that follows it on the merged line.
        bool has_inner_comment = false;
        for (idx_t k = i + 1; k + 1 < content_end; k++) {
          if (HoldsLineComment(lines[k])) {
            has_inner_comment = true;
            break;
          }
        }
        if (!has_inner_comment) {
          std::string flat;
          for (idx_t k = i + 1; k < content_end; k++) {
            absl::StrAppend(&flat, flat.empty() ? "" : " ", TrimLeft(lines[k]));
          }
          auto merged =
            absl::StrCat(std::string(clause_ind, ' '), trimmed, " ", flat);
          // Always merge when there's only one content line -- splitting
          // doesn't save space, it just adds indentation overhead.
          bool single_content = (content_end == i + 2);
          if (single_content ||
              irs::utf8_utils::RenderWidth(merged) <= config.inline_threshold) {
            out.push_back(std::move(merged));
            i = content_end;
            continue;
          }
        }
      }

      // For CREATE/COPY clauses, always merge at least the first content
      // line so the name stays on the same line as the keyword.
      if (i + 1 < lines.size()) {
        if (absl::StartsWithIgnoreCase(trimmed, "CREATE") ||
            absl::EqualsIgnoreCase(trimmed, "COPY")) {
          const std::string& next = lines[i + 1];
          const idx_t next_ind = LeadingSpaces(next);
          if (next_ind > clause_ind) {
            out.push_back(absl::StrCat(std::string(clause_ind, ' '), trimmed,
                                       " ", TrimLeft(next)));
            i += 2;
            continue;
          }
        }
      }
    }

    out.push_back(std::move(lines[i]));
    i++;
  }

  return JoinLines(out);
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3: lift first WHERE/HAVING predicate onto the keyword's line
// ─────────────────────────────────────────────────────────────────────────────

//! True when trimmed is exactly a WHERE or HAVING keyword (any case).
bool SQLFormatter::IsConditionClauseLine(std::string_view trimmed) {
  return absl::EqualsIgnoreCase(trimmed, "WHERE") ||
         absl::EqualsIgnoreCase(trimmed, "HAVING");
}

//! True when trimmed content starts with an AND/OR conjunction keyword (any
//! case).
bool SQLFormatter::StartsWithConjunction(std::string_view trimmed) {
  return absl::StartsWithIgnoreCase(trimmed, "AND ") ||
         absl::StartsWithIgnoreCase(trimmed, "OR ");
}

//! Phase 3: for WHERE/HAVING clauses left multi-line by Phase 2, lift the first
//! predicate onto the keyword line and align subsequent AND/OR conjunctions at
//! clause_indent+2 (so their content starts at the same column as the WHERE
//! content).
//!
//! Only applies when config.inline_threshold > 0 and the lifted first line fits
//! within the threshold.  Clauses containing deeper-nested content (subqueries)
//! are left untouched.
std::string SQLFormatter::CollapseFirstCondition(
  const std::string& formatted) const {
  if (config.inline_threshold == 0) {
    return formatted;
  }

  std::vector<std::string> lines = SplitLines(formatted);
  std::vector<std::string> out;
  out.reserve(lines.size());

  for (idx_t i = 0; i < lines.size();) {
    const std::string& line = lines[i];
    const idx_t clause_ind = LeadingSpaces(line);
    const auto trimmed = TrimLeft(line);

    if (!IsConditionClauseLine(trimmed)) {
      out.push_back(std::move(lines[i]));
      i++;
      continue;
    }

    const idx_t content_ind = clause_ind + config.indent_size;

    bool is_simple = true;
    idx_t j = i + 1;
    while (j < lines.size()) {
      if (TrimLeft(lines[j]).empty()) {
        break;
      }
      const idx_t cind = LeadingSpaces(lines[j]);
      if (cind <= clause_ind) {
        break;
      }
      if (cind > content_ind) {
        is_simple = false;
        break;
      }
      j++;
    }

    const idx_t content_count = j - (i + 1);

    if (!is_simple || content_count == 0) {
      out.push_back(std::move(lines[i]));
      i++;
      continue;
    }

    auto merged_first = absl::StrCat(std::string(clause_ind, ' '), trimmed, " ",
                                     TrimLeft(lines[i + 1]));
    if (irs::utf8_utils::RenderWidth(merged_first) > config.inline_threshold) {
      out.push_back(std::move(lines[i]));
      i++;
      continue;
    }

    out.push_back(std::move(merged_first));

    for (idx_t k = i + 2; k < j; k++) {
      const auto ctrimmed = TrimLeft(lines[k]);
      if (StartsWithConjunction(ctrimmed)) {
        out.push_back(absl::StrCat(std::string(clause_ind + 2, ' '), ctrimmed));
      } else {
        out.push_back(std::move(lines[k]));
      }
    }

    i = j;
  }

  return JoinLines(out);
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 4: expand CREATE TABLE column list to one column per line
// ─────────────────────────────────────────────────────────────────────────────

//! Split s at top-level commas (depth-0, outside parens).
void SQLFormatter::ForEachTopLevelPart(std::string_view s, auto&& on_part) {
  const auto add_part = [&on_part](std::string_view part) {
    const auto first = part.find_first_not_of(' ');
    if (first != std::string_view::npos) {
      on_part(part.substr(first, part.find_last_not_of(' ') - first + 1));
    }
  };
  int32_t depth = 0;
  idx_t start = 0;
  for (idx_t k = 0; k < s.size(); k++) {
    const char c = s[k];
    if (c == '(') {
      depth++;
    } else if (c == ')') {
      depth--;
    } else if (c == ',' && depth == 0) {
      add_part(s.substr(start, k - start));
      start = k + 1;
    }
  }
  add_part(s.substr(start));
}

std::vector<std::string_view> SQLFormatter::SplitTopLevelCommas(
  std::string_view s) {
  std::vector<std::string_view> parts;
  ForEachTopLevelPart(
    s, [&parts](std::string_view part) { parts.push_back(part); });
  return parts;
}

//! Find the closing ')' that matches the '(' at open_pos in s.
//! Returns string::npos if not found.
idx_t SQLFormatter::FindMatchingClose(std::string_view s, idx_t open_pos) {
  int32_t depth = 0;
  for (idx_t k = open_pos; k < s.size(); k++) {
    const char c = s[k];
    if (c == '(') {
      depth++;
    } else if (c == ')') {
      depth--;
      if (depth == 0) {
        return k;
      }
    }
  }
  return std::string::npos;
}

idx_t SQLFormatter::MatchCreateTablePrefix(std::string_view trimmed) {
  static constexpr std::string_view prefixes[] = {
    "CREATE OR REPLACE TEMPORARY TABLE",
    "CREATE OR REPLACE TEMP TABLE",
    "CREATE OR REPLACE TABLE",
    "CREATE TEMPORARY TABLE",
    "CREATE TEMP TABLE",
    "CREATE TABLE",
  };
  for (const auto prefix : prefixes) {
    if (absl::StartsWithIgnoreCase(trimmed, prefix)) {
      const char next =
        (trimmed.size() == prefix.size()) ? '\0' : trimmed[prefix.size()];
      if (next == '\0' || next == ' ' || next == '(') {
        return prefix.size();
      }
    }
  }
  return 0;
}

//! Phase 4: expand CREATE TABLE column list so each column gets its own line.
//! Handles both the inlined form (CREATE TABLE t(a, b)) and the two-line form
//! (CREATE TABLE / <indent>tablename(a, b)) produced by earlier phases.
std::string SQLFormatter::ExpandTableDefinition(
  const std::string& formatted) const {
  std::vector<std::string> lines = SplitLines(formatted);
  std::vector<std::string> out;
  out.reserve(lines.size() + 16);

  for (idx_t i = 0; i < lines.size();) {
    const std::string& line = lines[i];
    const idx_t indent = LeadingSpaces(line);
    const auto trimmed = TrimLeft(line);
    const idx_t prefix_len = MatchCreateTablePrefix(trimmed);

    if (prefix_len == 0) {
      out.push_back(std::move(lines[i]));
      i++;
      continue;
    }

    // CREATE TABLE ... AS SELECT -- no column definition list to expand.
    // Check if " AS" appears as a word boundary after the prefix.
    {
      static constexpr std::string_view as_keyword = " AS";
      const auto after_prefix = trimmed.substr(prefix_len);
      const auto as_pos = static_cast<idx_t>(
        absl::c_search(
          after_prefix, as_keyword,
          [](char c, char upper) { return absl::ascii_toupper(c) == upper; }) -
        after_prefix.begin());
      if (as_pos != after_prefix.size()) {
        const idx_t end_pos = as_pos + as_keyword.size();
        if (end_pos == after_prefix.size() || after_prefix[end_pos] == ' ') {
          out.push_back(std::move(lines[i]));
          i++;
          continue;
        }
      }
    }

    const idx_t paren_pos = line.find('(', indent + prefix_len);

    std::string prefix_part;
    std::string_view col_list;
    std::string_view suffix;
    bool consumed_next = false;

    if (paren_pos != std::string::npos) {
      // Case B: CREATE TABLE ... tablename(cols) all on one line.
      const idx_t close_pos = FindMatchingClose(line, paren_pos);
      if (close_pos == std::string::npos) {
        out.push_back(std::move(lines[i]));
        i++;
        continue;
      }
      const std::string_view line_view = line;
      prefix_part = line_view.substr(0, paren_pos);
      col_list = line_view.substr(paren_pos + 1, close_pos - paren_pos - 1);
      suffix = line_view.substr(close_pos + 1);
    } else if (i + 1 < lines.size() && !HoldsLineComment(line)) {
      // Case A: keyword on line i, "tablename(cols)" on line i+1.
      const std::string& next_line = lines[i + 1];
      const idx_t next_paren = next_line.find('(');
      if (next_paren == std::string::npos) {
        out.push_back(std::move(lines[i]));
        i++;
        continue;
      }
      const idx_t close_pos = FindMatchingClose(next_line, next_paren);
      if (close_pos == std::string::npos) {
        out.push_back(std::move(lines[i]));
        i++;
        continue;
      }
      const std::string_view next_view = next_line;
      prefix_part = absl::StrCat(std::string(indent, ' '), trimmed, " ",
                                 TrimLeft(next_view.substr(0, next_paren)));
      col_list = next_view.substr(next_paren + 1, close_pos - next_paren - 1);
      suffix = next_view.substr(close_pos + 1);
      consumed_next = true;
    } else {
      out.push_back(std::move(lines[i]));
      i++;
      continue;
    }

    const auto cols = SplitTopLevelCommas(col_list);
    if (cols.size() <= 1) {
      out.push_back(absl::StrCat(prefix_part, "(", col_list, ")", suffix));
    } else {
      const std::string col_indent(indent + config.indent_size, ' ');
      prefix_part += "(";
      out.push_back(std::move(prefix_part));
      for (idx_t c = 0; c < cols.size(); c++) {
        out.push_back(
          absl::StrCat(col_indent, cols[c], c + 1 < cols.size() ? "," : ""));
      }
      out.push_back(absl::StrCat(std::string(indent, ' '), ")", suffix));
    }

    i += consumed_next ? 2 : 1;
  }

  return JoinLines(out);
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 5: expand long CASE expressions to one WHEN/ELSE per line
// ─────────────────────────────────────────────────────────────────────────────

//! Returns true if s[pos..pos+klen) matches keyword (case-insensitive) and
//! both preceding and following characters are non-identifier characters.
//! keyword must be an uppercase ASCII string.
bool SQLFormatter::MatchKeywordAt(const std::string& s, idx_t pos,
                                  const char* keyword) {
  const idx_t klen = strlen(keyword);
  if (pos + klen > s.size()) {
    return false;
  }
  for (idx_t k = 0; k < klen; k++) {
    if (toupper((unsigned char)s[pos + k]) != (unsigned char)keyword[k]) {
      return false;
    }
  }
  if (pos + klen < s.size() &&
      Tokenizer::CharacterIsIdentifierPart(s[pos + klen])) {
    return false;
  }
  return pos == 0 || !Tokenizer::CharacterIsIdentifierPart(s[pos - 1]);
}

//! Find the first occurrence of keyword in s starting at from_pos.
//! Does NOT skip paren-enclosed content so that CASE inside function
//! calls (e.g. sum(CASE...)) is found.
idx_t SQLFormatter::FindKeywordAny(const std::string& s, idx_t from_pos,
                                   const char* keyword) {
  for (idx_t k = from_pos; k < s.size(); k++) {
    if (MatchKeywordAt(s, k, keyword)) {
      return k;
    }
  }
  return std::string::npos;
}

//! Find the END keyword that closes the CASE at case_pos, tracking nested
//! CASE...END pairs.  Returns string::npos if no matching END is found.
idx_t SQLFormatter::FindCaseEnd(const std::string& s, idx_t case_pos) {
  int32_t depth = 0;
  idx_t k = case_pos;
  while (k < s.size()) {
    if (MatchKeywordAt(s, k, "CASE")) {
      depth++;
      k += 4;
      continue;
    }
    if (MatchKeywordAt(s, k, "END")) {
      depth--;
      if (depth == 0) {
        return k;
      }
      k += 3;
      continue;
    }
    k++;
  }
  return std::string::npos;
}

//! Split the text between CASE and END (exclusive, after removing leading/
//! trailing whitespace) into branches at top-level WHEN/ELSE keywords.
//! "Top-level" means paren_depth == 0 and case_depth == 0.
std::vector<std::string> SQLFormatter::SplitCaseBranches(
  const std::string& content) {
  std::vector<std::string> branches;
  int32_t paren_depth = 0;
  int32_t case_depth = 0;

  idx_t start = 0;
  while (start < content.size() && content[start] == ' ') {
    start++;
  }
  idx_t k = start;

  while (k < content.size()) {
    const char c = content[k];
    if (c == '(') {
      paren_depth++;
      k++;
      continue;
    }
    if (c == ')') {
      paren_depth--;
      k++;
      continue;
    }
    if (paren_depth == 0) {
      if (MatchKeywordAt(content, k, "CASE")) {
        case_depth++;
        k += 4;
        continue;
      }
      if (MatchKeywordAt(content, k, "END")) {
        case_depth--;
        k += 3;
        continue;
      }
      if (case_depth == 0 && (MatchKeywordAt(content, k, "WHEN") ||
                              MatchKeywordAt(content, k, "ELSE"))) {
        if (k > start) {
          idx_t e = k;
          while (e > start && content[e - 1] == ' ') {
            e--;
          }
          if (e > start) {
            branches.push_back(content.substr(start, e - start));
          }
        }
        start = k;
      }
    }
    k++;
  }
  {
    idx_t e = content.size();
    while (e > start && content[e - 1] == ' ') {
      e--;
    }
    if (e > start) {
      branches.push_back(content.substr(start, e - start));
    }
  }
  return branches;
}

//! Phase 5: for each output line that exceeds inline_threshold and contains a
//! CASE...END expression, expand the CASE block so each WHEN/ELSE branch is on
//! its own indented line.  Iterates until no further expansion is needed.
std::string SQLFormatter::ExpandCaseExpressions(
  const std::string& formatted) const {
  if (config.inline_threshold == 0) {
    return formatted;
  }

  std::vector<std::string> lines = SplitLines(formatted);

  bool changed = true;
  while (changed) {
    changed = false;
    std::vector<std::string> out;
    out.reserve(lines.size());

    for (idx_t i = 0; i < lines.size(); i++) {
      const std::string& line = lines[i];

      if (irs::utf8_utils::RenderWidth(line) <= config.inline_threshold) {
        out.push_back(std::move(lines[i]));
        continue;
      }

      const idx_t line_indent = LeadingSpaces(line);

      const idx_t case_pos = FindKeywordAny(line, 0, "CASE");
      if (case_pos == std::string::npos) {
        out.push_back(std::move(lines[i]));
        continue;
      }

      const idx_t end_pos = FindCaseEnd(line, case_pos);
      if (end_pos == std::string::npos) {
        out.push_back(std::move(lines[i]));
        continue;
      }

      const std::string between =
        line.substr(case_pos + 4, end_pos - case_pos - 4);
      const std::vector<std::string> branches = SplitCaseBranches(between);

      if (branches.size() < 2) {
        out.push_back(std::move(lines[i]));
        continue;
      }

      changed = true;

      // Check if CASE immediately follows '(' -- if so, break after '('
      // and indent CASE inside the function call.
      const std::string_view line_view = line;
      const auto prefix = line_view.substr(0, case_pos);
      // Strip trailing spaces from prefix to find preceding char.
      idx_t prefix_end = prefix.size();
      while (prefix_end > 0 && prefix[prefix_end - 1] == ' ') {
        prefix_end--;
      }
      bool case_after_paren = (prefix_end > 0 && prefix[prefix_end - 1] == '(');

      if (case_after_paren) {
        // Break after '(' and put CASE on its own indented line.
        const idx_t case_indent = line_indent + config.indent_size;
        const std::string case_ind(case_indent, ' ');
        const std::string branch_ind(case_indent + config.indent_size, ' ');

        out.emplace_back(prefix.substr(0, prefix_end));
        out.push_back(absl::StrCat(case_ind, "CASE"));

        for (const std::string& branch : branches) {
          out.push_back(absl::StrCat(branch_ind, branch));
        }

        out.push_back(absl::StrCat(case_ind, line_view.substr(end_pos)));
      } else {
        // CASE is not after '(' -- expand in place using CASE position.
        const std::string branch_indent(case_pos + config.indent_size, ' ');

        out.push_back(line.substr(0, case_pos + 4));

        for (const std::string& branch : branches) {
          out.push_back(absl::StrCat(branch_indent, branch));
        }

        out.push_back(
          absl::StrCat(std::string(case_pos, ' '), line_view.substr(end_pos)));
      }
    }

    lines = std::move(out);
  }

  return JoinLines(lines);
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 6: expand long parenthesized comma-lists to one value per line
// ─────────────────────────────────────────────────────────────────────────────

//! Find the '(' whose comma-separated content spans the most characters on
//! this line.  Only considers top-level parens (not nested).  Returns the
//! position of '(' or string::npos.
idx_t SQLFormatter::FindLongestParenList(std::string_view line,
                                         idx_t from_pos) {
  idx_t best_pos = std::string::npos;
  idx_t best_len = 0;
  int32_t depth = 0;
  for (idx_t k = from_pos; k < line.size(); k++) {
    char c = line[k];
    if (c == '(' && depth == 0) {
      idx_t close = FindMatchingClose(line, k);
      if (close != std::string::npos) {
        idx_t span = close - k;
        if (span > best_len) {
          // Only consider if it actually has commas (multiple items).
          idx_t parts = 0;
          ForEachTopLevelPart(line.substr(k + 1, close - k - 1),
                              [&parts](std::string_view) { parts++; });
          if (parts > 1) {
            best_len = span;
            best_pos = k;
          }
        }
        // Skip past this paren group at depth 0.
        k = close;
      }
    } else if (c == '(') {
      depth++;
    } else if (c == ')') {
      depth--;
    }
  }
  return best_pos;
}

std::string SQLFormatter::ExpandLongParenLists(
  const std::string& formatted) const {
  if (config.inline_threshold == 0) {
    return formatted;
  }

  std::vector<std::string> lines = SplitLines(formatted);
  bool changed = true;
  while (changed) {
    changed = false;
    std::vector<std::string> out;
    out.reserve(lines.size());

    for (auto& line : lines) {
      if (irs::utf8_utils::RenderWidth(line) <= config.inline_threshold) {
        out.push_back(std::move(line));
        continue;
      }

      idx_t open_paren = FindLongestParenList(line, 0);
      if (open_paren == std::string::npos) {
        out.push_back(std::move(line));
        continue;
      }

      idx_t close_paren = FindMatchingClose(line, open_paren);
      if (close_paren == std::string::npos) {
        out.push_back(std::move(line));
        continue;
      }

      const std::string_view line_view = line;
      const auto values = SplitTopLevelCommas(
        line_view.substr(open_paren + 1, close_paren - open_paren - 1));
      if (values.size() <= 1) {
        out.push_back(std::move(line));
        continue;
      }

      changed = true;
      const auto suffix = line_view.substr(close_paren);  // from ')' onwards

      const idx_t line_indent = LeadingSpaces(line);
      const std::string val_indent(line_indent + config.indent_size, ' ');

      // First line: everything up to and including '('
      out.push_back(line.substr(0, open_paren + 1));
      // One value per line, closing ')' on the last value line
      for (idx_t v = 0; v < values.size(); v++) {
        out.push_back(absl::StrCat(val_indent, values[v],
                                   v + 1 < values.size() ? "," : suffix));
      }
    }

    lines = std::move(out);
  }

  return JoinLines(lines);
}

// ─────────────────────────────────────────────────────────────────────────────
// Public entry point
// ─────────────────────────────────────────────────────────────────────────────

std::string FormatSQL(const std::string& sql, const FormatterConfig& config) {
  return SQLFormatter(config).Format(sql);
}

}  // namespace duckdb
