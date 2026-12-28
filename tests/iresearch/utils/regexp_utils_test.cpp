////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <re2/re2.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/utils/conjunction_acceptor.hpp>
#include <iresearch/utils/levenshtein_acceptor.hpp>
#include <iresearch/utils/levenshtein_utils.hpp>
#include <iresearch/utils/regexp_acceptor.hpp>
#include <iresearch/utils/regexp_utils.hpp>
#include <latch>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "tests_shared.hpp"

class RegexpUtilsTest : public TestBase {
 protected:
  static irs::bytes_view ToBytesView(std::string_view sv) {
    return irs::ViewCast<irs::byte_type>(sv);
  }

  static bool Accepts(const irs::RegexpAcceptor& a, std::string_view str) {
    return a.Matches(ToBytesView(str));
  }

  static irs::RegexpAcceptor FromPerl(std::string_view pattern) {
    return irs::RegexpAcceptor{ToBytesView(pattern)};
  }

  static irs::RegexpAcceptor FromPosix(std::string_view pattern) {
    return irs::RegexpAcceptor{ToBytesView(pattern),
                               irs::RegexpSyntax::PosixEre};
  }
};

// ComputeRegexpType - pattern classification

TEST_F(RegexpUtilsTest, regexp_type_empty) {
  ASSERT_EQ(irs::RegexpType::Literal,
            irs::ComputeRegexpType(ToBytesView(""), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_literal) {
  for (const auto syntax :
       {irs::RegexpSyntax::Perl, irs::RegexpSyntax::PosixEre}) {
    ASSERT_EQ(irs::RegexpType::Literal,
              irs::ComputeRegexpType(ToBytesView("foo"), syntax));
    ASSERT_EQ(irs::RegexpType::Literal,
              irs::ComputeRegexpType(ToBytesView("hello world"), syntax));
    ASSERT_EQ(irs::RegexpType::Literal,
              irs::ComputeRegexpType(ToBytesView("123abc"), syntax));
    ASSERT_EQ(irs::RegexpType::LiteralEscaped,
              irs::ComputeRegexpType(ToBytesView("foo\\.bar"), syntax));
    ASSERT_EQ(irs::RegexpType::LiteralEscaped,
              irs::ComputeRegexpType(ToBytesView("a\\*b"), syntax));
    ASSERT_EQ(irs::RegexpType::LiteralEscaped,
              irs::ComputeRegexpType(ToBytesView("a\\+b\\?c"), syntax));
  }
}

TEST_F(RegexpUtilsTest, regexp_type_prefix) {
  const auto perl = irs::RegexpSyntax::Perl;
  ASSERT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s)foo.*"), perl));
  ASSERT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s)x.*"), perl));
  ASSERT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s)hello world.*"), perl));
  ASSERT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s).*"), perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_escaped) {
  const auto perl = irs::RegexpSyntax::Perl;
  ASSERT_EQ(irs::RegexpType::PrefixEscaped,
            irs::ComputeRegexpType(ToBytesView("(?s)foo\\.bar.*"), perl));
  ASSERT_EQ(irs::RegexpType::PrefixEscaped,
            irs::ComputeRegexpType(ToBytesView("(?s)a\\*b.*"), perl));
}

TEST_F(RegexpUtilsTest, regexp_type_complex) {
  for (const auto syntax :
       {irs::RegexpSyntax::Perl, irs::RegexpSyntax::PosixEre}) {
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("fo+"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("a|b"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView(".*foo"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("a.*b"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("[abc]"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("a?b"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("(ab)+"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("fo+.*"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("a|b.*"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("foo.*"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView(".*"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("(?s)foo"), syntax));
    ASSERT_EQ(irs::RegexpType::Complex,
              irs::ComputeRegexpType(ToBytesView("(?s)fo+.*"), syntax));
  }
  ASSERT_EQ(irs::RegexpType::Complex,
            irs::ComputeRegexpType(ToBytesView("(?s)foo.*"),
                                   irs::RegexpSyntax::PosixEre));
}

// ExtractRegexpPrefix

TEST_F(RegexpUtilsTest, extract_prefix) {
  EXPECT_EQ("foo", irs::ViewCast<char>(
                     irs::ExtractRegexpPrefix(ToBytesView("(?s)foo.*"))));
  EXPECT_EQ(
    "x", irs::ViewCast<char>(irs::ExtractRegexpPrefix(ToBytesView("(?s)x.*"))));
  EXPECT_EQ(
    "", irs::ViewCast<char>(irs::ExtractRegexpPrefix(ToBytesView("(?s).*"))));
  EXPECT_EQ("hello world", irs::ViewCast<char>(irs::ExtractRegexpPrefix(
                             ToBytesView("(?s)hello world.*"))));
}

// UnescapeRegexp

TEST_F(RegexpUtilsTest, unescape_empty) {
  irs::bstring out;
  auto result = irs::UnescapeRegexp(ToBytesView(""), out);
  EXPECT_TRUE(result.empty());
  EXPECT_TRUE(out.empty());
}

TEST_F(RegexpUtilsTest, unescape_no_escapes) {
  irs::bstring out;
  auto result = irs::UnescapeRegexp(ToBytesView("hello"), out);
  EXPECT_EQ("hello", irs::ViewCast<char>(result));
}

TEST_F(RegexpUtilsTest, unescape_single_metacharacters) {
  irs::bstring out;
  EXPECT_EQ(".",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\."), out)));
  EXPECT_EQ("*",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\*"), out)));
  EXPECT_EQ("+",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\+"), out)));
  EXPECT_EQ("?",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\?"), out)));
  EXPECT_EQ("|",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\|"), out)));
  EXPECT_EQ("(",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\("), out)));
  EXPECT_EQ(")",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\)"), out)));
  EXPECT_EQ("[",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\["), out)));
  EXPECT_EQ("]",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\]"), out)));
  EXPECT_EQ("^",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\^"), out)));
  EXPECT_EQ("$",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\$"), out)));
  EXPECT_EQ("\\",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\\\"), out)));
  EXPECT_EQ("{",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\{"), out)));
  EXPECT_EQ("}",
            irs::ViewCast<char>(irs::UnescapeRegexp(ToBytesView("\\}"), out)));
}

TEST_F(RegexpUtilsTest, unescape_all_metacharacters_concatenated) {
  irs::bstring out;
  auto result = irs::UnescapeRegexp(
    ToBytesView("\\.\\*\\+\\?\\|\\(\\)\\[\\]\\^\\$\\\\\\{\\}"), out);
  EXPECT_EQ(".*+?|()[]^$\\{}", irs::ViewCast<char>(result));
}

TEST_F(RegexpUtilsTest, unescape_mixed_literals_and_escapes) {
  irs::bstring out;
  auto result = irs::UnescapeRegexp(ToBytesView("foo\\.bar\\*baz"), out);
  EXPECT_EQ("foo.bar*baz", irs::ViewCast<char>(result));
}

TEST_F(RegexpUtilsTest, unescape_clears_output_buffer) {
  // The function must clear() out before writing - callers may reuse
  // a buffer across multiple patterns.
  irs::bstring out;
  out.assign(ToBytesView("stale-data"));
  auto result = irs::UnescapeRegexp(ToBytesView("abc"), out);
  EXPECT_EQ("abc", irs::ViewCast<char>(result));
  EXPECT_EQ(3u, out.size());
}

// ComputeRegexpType - backslash corner cases
//
// The classifier has subtle interactions with escape sequences.
// These tests anchor the current behavior so changes are intentional.

TEST_F(RegexpUtilsTest, regexp_type_single_escape_only) {
  // "\." on wire - one literal dot -> LiteralEscaped
  EXPECT_EQ(
    irs::RegexpType::LiteralEscaped,
    irs::ComputeRegexpType(ToBytesView("\\."), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_literal_backslash) {
  // "\\" on wire (2 bytes: \, \) = one literal backslash -> LiteralEscaped
  EXPECT_EQ(
    irs::RegexpType::LiteralEscaped,
    irs::ComputeRegexpType(ToBytesView("\\\\"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_two_literal_backslashes) {
  // "\\\\" on wire (4 bytes) = two literal backslashes -> LiteralEscaped
  EXPECT_EQ(
    irs::RegexpType::LiteralEscaped,
    irs::ComputeRegexpType(ToBytesView("\\\\\\\\"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_trailing_backslash) {
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("foo\\"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("a\\.b\\"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_escaped_dot_then_star) {
  // "\.*" on wire = literal dot, then unescaped *. The * is a
  // metacharacter but not part of a .* tail (no preceding unescaped
  // dot) -> Complex.
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_escaped_backslash_plus_dotstar) {
  // "(?s)\\.*" on wire = one literal backslash, then .* -> PrefixEscaped
  // with prefix "\\" (one backslash literal).
  EXPECT_EQ(
    irs::RegexpType::PrefixEscaped,
    irs::ComputeRegexpType(ToBytesView("(?s)\\\\.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_escaped_prefix_with_dotstar) {
  // "(?s)\.foo.*" on wire = \., then foo, then .* -> PrefixEscaped
  EXPECT_EQ(irs::RegexpType::PrefixEscaped,
            irs::ComputeRegexpType(ToBytesView("(?s)\\.foo.*"),
                                   irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_perl_escape_sequences) {
  // \d, \w, \s, \b, \p{...} - all change matching semantics and
  // must route to the full acceptor path (Complex).
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\d"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\w+"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\s"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\bfoo"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(irs::RegexpType::Complex,
            irs::ComputeRegexpType(ToBytesView("\\p{Cyrillic}"),
                                   irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_cstyle_escape) {
  // These change matching semantics, so they route to the full acceptor.
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\n"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("\\t"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("foo\\n"), irs::RegexpSyntax::Perl));
}

// Patterns that look prefix-shaped but are not

TEST_F(RegexpUtilsTest, regexp_type_prefix_two_dotstars) {
  // "a.*.*" - has unescaped . in the middle, not just the final .*
  // -> Complex (not Prefix)
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)a.*.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_star_before_dotstar) {
  // "abc*.*" - has unescaped * before .*, so the "prefix" would contain
  // metacharacters -> Complex.
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)abc*.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_inner_dot) {
  // "a.b.*" - unescaped dot in prefix position -> Complex
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)a.b.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_only_dot_no_star) {
  // "foo." - literal prefix with trailing unescaped dot, no .* tail
  // -> Complex (not Prefix, because there's no trailing *)
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)foo."), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_only_star_no_dot) {
  // "foo*" - ends in *, but * preceded by 'o' (literal), not '.'
  // -> Complex
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)foo*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_empty_prefix_dotstar) {
  EXPECT_EQ(
    irs::RegexpType::Prefix,
    irs::ComputeRegexpType(ToBytesView("(?s).*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_prefix_escaped_dotstar_in_middle) {
  // "a\.*" - escaped dot, then *. The * is applied to the literal dot,
  // so the pattern is "a, then zero-or-more dots" -> Complex.
  EXPECT_EQ(
    irs::RegexpType::Complex,
    irs::ComputeRegexpType(ToBytesView("(?s)a\\.*"), irs::RegexpSyntax::Perl));
}

// UTF-8: a multi-byte literal prefix must still be recognised as one, or
// prefix searches silently lose the fast path.

TEST_F(RegexpUtilsTest, regexp_type_utf8_cyrillic_prefix) {
  EXPECT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s)привет.*"),
                                   irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_utf8_chinese_prefix) {
  EXPECT_EQ(
    irs::RegexpType::Prefix,
    irs::ComputeRegexpType(ToBytesView("(?s)中文.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_utf8_emoji_prefix) {
  EXPECT_EQ(
    irs::RegexpType::Prefix,
    irs::ComputeRegexpType(ToBytesView("(?s)😀.*"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_utf8_mixed_prefix) {
  EXPECT_EQ(irs::RegexpType::Prefix,
            irs::ComputeRegexpType(ToBytesView("(?s)aб中😀.*"),
                                   irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, regexp_type_utf8_literal) {
  // UTF-8 string with no metacharacters at all -> Literal
  EXPECT_EQ(
    irs::RegexpType::Literal,
    irs::ComputeRegexpType(ToBytesView("привет"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(
    irs::RegexpType::Literal,
    irs::ComputeRegexpType(ToBytesView("中文"), irs::RegexpSyntax::Perl));
  EXPECT_EQ(irs::RegexpType::Literal,
            irs::ComputeRegexpType(ToBytesView("😀"), irs::RegexpSyntax::Perl));
}

TEST_F(RegexpUtilsTest, extract_prefix_utf8) {
  EXPECT_EQ("привет", irs::ViewCast<char>(
                        irs::ExtractRegexpPrefix(ToBytesView("(?s)привет.*"))));
  EXPECT_EQ("中文", irs::ViewCast<char>(
                      irs::ExtractRegexpPrefix(ToBytesView("(?s)中文.*"))));
}

// The classifier and the acceptor have to agree about which dialect a pattern
// is in: a Complex pattern is the one handed to the acceptor, so it must
// compile, and the two syntaxes must not be silently interchangeable.

TEST_F(RegexpUtilsTest, complex_patterns_compile) {
  constexpr std::string_view kComplex[]{
    "fo+", "a|b", ".*foo", "a.*b", "[abc]", "a?b", "(ab)+", "\\d", "\\w+",
  };
  for (const auto pattern : kComplex) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    ASSERT_EQ(
      irs::RegexpType::Complex,
      irs::ComputeRegexpType(ToBytesView(pattern), irs::RegexpSyntax::Perl));
    const irs::RegexpAcceptor acceptor{ToBytesView(pattern)};
    EXPECT_TRUE(acceptor.ok());
  }
}

TEST_F(RegexpUtilsTest, unparsable_pattern_is_not_ok) {
  // An acceptor that could not compile accepts nothing, and says so rather
  // than accepting everything.
  const irs::RegexpAcceptor acceptor{ToBytesView("(")};
  EXPECT_FALSE(acceptor.ok());
  EXPECT_FALSE(Accepts(acceptor, "("));
  EXPECT_FALSE(Accepts(acceptor, ""));
}

TEST_F(RegexpUtilsTest, perl_and_posix_syntaxes_differ) {
  // A Perl class is a class under Perl syntax and is not part of POSIX ERE at
  // all, so the same pattern compiles in one dialect and is rejected by the
  // other -- which is why the syntax travels with the pattern rather than being
  // a global default.
  const irs::RegexpAcceptor perl{ToBytesView("\\d"), irs::RegexpSyntax::Perl};
  ASSERT_TRUE(perl.ok());
  EXPECT_TRUE(Accepts(perl, "7"));
  EXPECT_FALSE(Accepts(perl, "d"));

  const irs::RegexpAcceptor posix{ToBytesView("\\d"),
                                  irs::RegexpSyntax::PosixEre};
  EXPECT_FALSE(posix.ok());

  // What both dialects share still means the same thing in both.
  for (const auto syntax :
       {irs::RegexpSyntax::Perl, irs::RegexpSyntax::PosixEre}) {
    const irs::RegexpAcceptor a{ToBytesView("ab+c"), syntax};
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "abc"));
    EXPECT_TRUE(Accepts(a, "abbc"));
    EXPECT_FALSE(Accepts(a, "ac"));
  }
}

// The wildcard dialect takes every literal byte as itself, so it expresses
// patterns over bytes a regexp source string could not carry.

TEST_F(RegexpUtilsTest, wildcard_dialect) {
  const irs::RegexpAcceptor prefix{irs::RegexpAcceptor::WildcardTag{},
                                   ToBytesView("foo%")};
  ASSERT_TRUE(prefix.ok());
  EXPECT_TRUE(Accepts(prefix, "foo"));
  EXPECT_TRUE(Accepts(prefix, "foobar"));
  EXPECT_FALSE(Accepts(prefix, "fo"));

  const irs::RegexpAcceptor single{irs::RegexpAcceptor::WildcardTag{},
                                   ToBytesView("f_o")};
  ASSERT_TRUE(single.ok());
  EXPECT_TRUE(Accepts(single, "foo"));
  EXPECT_TRUE(Accepts(single, "fxo"));
  EXPECT_FALSE(Accepts(single, "fo"));
  EXPECT_FALSE(Accepts(single, "fxxo"));

  // A regexp metacharacter is a literal byte here.
  const irs::RegexpAcceptor literal_dot{irs::RegexpAcceptor::WildcardTag{},
                                        ToBytesView("a.c")};
  ASSERT_TRUE(literal_dot.ok());
  EXPECT_TRUE(Accepts(literal_dot, "a.c"));
  EXPECT_FALSE(Accepts(literal_dot, "abc"));
}

// UTF-8 acceptance across every byte tier.
//
// The tree the acceptor is built from narrows every partial character class to
// the strict UTF-8 model, range by range, and the compiler expands each range
// into byte sequences. A mistake there is invisible to a pattern that only ever
// sees ASCII, so each tier -- and each boundary between tiers -- is pinned.

TEST_F(RegexpUtilsTest, match_utf8_literal) {
  auto a = FromPerl("привет");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "привет"));
  EXPECT_FALSE(Accepts(a, "приветы"));
  EXPECT_FALSE(Accepts(a, "привет!"));
}

TEST_F(RegexpUtilsTest, match_utf8_prefix) {
  auto a = FromPerl("при.*");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "привет"));
  EXPECT_TRUE(Accepts(a, "приветствую"));
  EXPECT_TRUE(Accepts(a, "при"));
  EXPECT_FALSE(Accepts(a, "пока"));
}

TEST_F(RegexpUtilsTest, match_utf8_dot) {
  auto a = FromPerl("пр.вет");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "привет"));
  EXPECT_TRUE(Accepts(a, "прXвет"));
}

TEST_F(RegexpUtilsTest, match_utf8_alternation) {
  auto a = FromPerl("да|нет");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "да"));
  EXPECT_TRUE(Accepts(a, "нет"));
  EXPECT_FALSE(Accepts(a, "может"));
}

TEST_F(RegexpUtilsTest, match_utf8_quantifiers) {
  {
    auto a = FromPerl("а+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "а"));
    EXPECT_TRUE(Accepts(a, "ааа"));
    EXPECT_FALSE(Accepts(a, ""));
  }
  {
    auto a = FromPerl("ха?");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "х"));
    EXPECT_TRUE(Accepts(a, "ха"));
    EXPECT_FALSE(Accepts(a, "хаа"));
  }
}

TEST_F(RegexpUtilsTest, match_utf8_range) {
  auto a = FromPerl("[а-г]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "абвг"));
  EXPECT_TRUE(Accepts(a, "ааа"));
  EXPECT_FALSE(Accepts(a, "дежз"));
  EXPECT_FALSE(Accepts(a, "abc"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed) {
  auto a = FromPerl("hello.*мир");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "helloмир"));
  EXPECT_TRUE(Accepts(a, "hello мир"));
  EXPECT_TRUE(Accepts(a, "hello, мир"));
  EXPECT_FALSE(Accepts(a, "hello"));
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_literal) {
  // Chinese characters: 中 = E4 B8 AD, 文 = E6 96 87, 字 = E5 AD 97
  auto a = FromPerl("中文");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "中文"));
  EXPECT_FALSE(Accepts(a, "中"));
  EXPECT_FALSE(Accepts(a, "文"));
  EXPECT_FALSE(Accepts(a, "中文字"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_dot) {
  auto a = FromPerl("中.字");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "中文字"));
  EXPECT_TRUE(Accepts(a, "中X字"));
  EXPECT_TRUE(Accepts(a, "中国字"));  // 国 is also 3-byte
  EXPECT_FALSE(Accepts(a, "中字"));
  EXPECT_FALSE(Accepts(a, "中文文字"));
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_quantifiers) {
  {
    auto a = FromPerl("中*");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, ""));
    EXPECT_TRUE(Accepts(a, "中"));
    EXPECT_TRUE(Accepts(a, "中中中"));
    EXPECT_FALSE(Accepts(a, "中文"));
  }
  {
    auto a = FromPerl("文+");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, ""));
    EXPECT_TRUE(Accepts(a, "文"));
    EXPECT_TRUE(Accepts(a, "文文文"));
  }
  {
    auto a = FromPerl("中文?字");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "中字"));
    EXPECT_TRUE(Accepts(a, "中文字"));
    EXPECT_FALSE(Accepts(a, "中文文字"));
  }
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_prefix_suffix) {
  {
    auto a = FromPerl("中.*");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "中"));
    EXPECT_TRUE(Accepts(a, "中文"));
    EXPECT_TRUE(Accepts(a, "中文字"));
    EXPECT_TRUE(Accepts(a, "中abc"));
    EXPECT_FALSE(Accepts(a, "文中"));
  }
  {
    auto a = FromPerl(".*字");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "字"));
    EXPECT_TRUE(Accepts(a, "文字"));
    EXPECT_TRUE(Accepts(a, "中文字"));
    EXPECT_TRUE(Accepts(a, "abc字"));
    EXPECT_FALSE(Accepts(a, "字中"));
  }
  {
    auto a = FromPerl(".*文.*");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "文"));
    EXPECT_TRUE(Accepts(a, "中文"));
    EXPECT_TRUE(Accepts(a, "文字"));
    EXPECT_TRUE(Accepts(a, "中文字"));
    EXPECT_FALSE(Accepts(a, "中字"));
  }
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_alternation) {
  auto a = FromPerl("中国|日本|韓国");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "中国"));
  EXPECT_TRUE(Accepts(a, "日本"));
  EXPECT_TRUE(Accepts(a, "韓国"));
  EXPECT_FALSE(Accepts(a, "中"));
  EXPECT_FALSE(Accepts(a, "国"));
  EXPECT_FALSE(Accepts(a, "中日韓"));
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_char_class) {
  auto a = FromPerl("[中文字]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "中"));
  EXPECT_TRUE(Accepts(a, "文"));
  EXPECT_TRUE(Accepts(a, "字"));
  EXPECT_TRUE(Accepts(a, "中文字"));
  EXPECT_TRUE(Accepts(a, "字文中文字"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "中abc"));
}

TEST_F(RegexpUtilsTest, match_utf8_3byte_range) {
  // Range of CJK characters: 一 (U+4E00) to 三 (U+4E09)
  auto a = FromPerl("[一-三]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "一"));
  EXPECT_TRUE(Accepts(a, "三"));
  EXPECT_TRUE(Accepts(a, "一一一"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_literal) {
  // Emoji: 😀 = F0 9F 98 80 (U+1F600)
  auto a = FromPerl("😀");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "😀"));
  EXPECT_FALSE(Accepts(a, "😀😀"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "X"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_multiple) {
  auto a = FromPerl("😀🎉");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "😀🎉"));
  EXPECT_FALSE(Accepts(a, "😀"));
  EXPECT_FALSE(Accepts(a, "🎉"));
  EXPECT_FALSE(Accepts(a, "🎉😀"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_dot) {
  auto a = FromPerl("a.b");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a😀b"));
  EXPECT_TRUE(Accepts(a, "a🎉b"));
  EXPECT_TRUE(Accepts(a, "aXb"));
  EXPECT_FALSE(Accepts(a, "ab"));
  EXPECT_FALSE(Accepts(a, "a😀😀b"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_quantifiers) {
  {
    auto a = FromPerl("😀*");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, ""));
    EXPECT_TRUE(Accepts(a, "😀"));
    EXPECT_TRUE(Accepts(a, "😀😀😀"));
    EXPECT_FALSE(Accepts(a, "😀🎉"));
  }
  {
    auto a = FromPerl("🎉+");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, ""));
    EXPECT_TRUE(Accepts(a, "🎉"));
    EXPECT_TRUE(Accepts(a, "🎉🎉🎉"));
  }
  {
    auto a = FromPerl("a😀?b");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ab"));
    EXPECT_TRUE(Accepts(a, "a😀b"));
    EXPECT_FALSE(Accepts(a, "a😀😀b"));
  }
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_prefix_suffix) {
  {
    auto a = FromPerl("😀.*");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "😀"));
    EXPECT_TRUE(Accepts(a, "😀hello"));
    EXPECT_TRUE(Accepts(a, "😀🎉🚀"));
    EXPECT_FALSE(Accepts(a, "hello😀"));
  }
  {
    auto a = FromPerl(".*🎉");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "🎉"));
    EXPECT_TRUE(Accepts(a, "hello🎉"));
    EXPECT_TRUE(Accepts(a, "😀🎉"));
    EXPECT_FALSE(Accepts(a, "🎉hello"));
  }
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_alternation) {
  auto a = FromPerl("😀|🎉|🚀");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "😀"));
  EXPECT_TRUE(Accepts(a, "🎉"));
  EXPECT_TRUE(Accepts(a, "🚀"));
  EXPECT_FALSE(Accepts(a, "X"));
  EXPECT_FALSE(Accepts(a, "😀🎉"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_char_class) {
  auto a = FromPerl("[😀🎉🚀]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "😀"));
  EXPECT_TRUE(Accepts(a, "🎉"));
  EXPECT_TRUE(Accepts(a, "🚀"));
  EXPECT_TRUE(Accepts(a, "😀🎉🚀"));
  EXPECT_TRUE(Accepts(a, "🎉🎉🎉"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "😀X"));
}

TEST_F(RegexpUtilsTest, match_utf8_4byte_rare_cjk) {
  // Rare CJK: 𠀀 = F0 A0 80 80 (U+20000), 𠀁 = F0 A0 80 81 (U+20001)
  auto a = FromPerl("𠀀𠀁");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "𠀀𠀁"));
  EXPECT_FALSE(Accepts(a, "𠀀"));
  EXPECT_FALSE(Accepts(a, "𠀁"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed_all_lengths) {
  // a (1 byte) + б (2 bytes) + 中 (3 bytes) + 😀 (4 bytes)
  auto a = FromPerl("aб中😀");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "aб中😀"));
  EXPECT_FALSE(Accepts(a, "aб中"));
  EXPECT_FALSE(Accepts(a, "б中😀"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed_dot_any_length) {
  // Dot matches any single code point regardless of byte length.
  auto a = FromPerl("....");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abcd"));
  EXPECT_TRUE(Accepts(a, "абвг"));
  EXPECT_TRUE(Accepts(a, "中文日本"));
  EXPECT_TRUE(Accepts(a, "😀🎉🚀🌟"));
  EXPECT_TRUE(Accepts(a, "aб中😀"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "abcde"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed_quantifiers) {
  auto a = FromPerl("при.*中.*😀");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "при中😀"));
  EXPECT_TRUE(Accepts(a, "приXXX中YYY😀"));
  EXPECT_TRUE(Accepts(a, "при中文字😀"));
  EXPECT_FALSE(Accepts(a, "при中"));
  EXPECT_FALSE(Accepts(a, "中😀"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed_char_class) {
  auto a = FromPerl("[aбя中😀]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "б"));
  EXPECT_TRUE(Accepts(a, "中"));
  EXPECT_TRUE(Accepts(a, "😀"));
  EXPECT_TRUE(Accepts(a, "aб中😀"));
  EXPECT_TRUE(Accepts(a, "😀中бa"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "x"));
}

TEST_F(RegexpUtilsTest, match_utf8_mixed_foo_star_bar_with_emoji) {
  auto a = FromPerl("foo.*bar");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo😀bar"));
  EXPECT_TRUE(Accepts(a, "foo🎉🚀🌟bar"));
  EXPECT_TRUE(Accepts(a, "foo中文bar"));
  EXPECT_TRUE(Accepts(a, "fooприветbar"));
  EXPECT_TRUE(Accepts(a, "foo😀中приbar"));
}

// The strict UTF-8 model is what makes a partial class reject an ill-formed
// byte sequence rather than step through it: `.` is a class, so a lone
// continuation byte is not a character it accepts.

TEST_F(RegexpUtilsTest, match_dot_rejects_lone_continuation_byte) {
  auto a = FromPerl(".");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "\xD0\xB0"));       // а
  EXPECT_FALSE(Accepts(a, "\x80"));          // lone continuation
  EXPECT_FALSE(Accepts(a, "\xBF"));          // lone continuation
  EXPECT_FALSE(Accepts(a, "\xD0"));          // truncated 2-byte lead
  EXPECT_FALSE(Accepts(a, "\xE2\x9E"));      // truncated 3-byte lead
  EXPECT_FALSE(Accepts(a, "\xE2\x9E\x61"));  // 3-byte lead, bad continuation
}

// UTF-8 range boundary-crossing
//
// A rune range is split at the byte-length boundaries (0x80, 0x800, 0x10000)
// and each part expanded on its own; the splitting is what a class spanning
// two tiers depends on.

TEST_F(RegexpUtilsTest, utf8_range_crossing_1_to_2_byte) {
  // [U+0070 .. U+00A0] crosses 0x80 boundary: {1-byte part, 2-byte part}
  auto a = FromPerl("[\\x{70}-\\x{A0}]");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "p"));          // U+0070 (1-byte)
  EXPECT_TRUE(Accepts(a, "\x7F"));       // U+007F (1-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xC2\x80"));   // U+0080 (2-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xC2\xA0"));   // U+00A0 (2-byte)
  EXPECT_FALSE(Accepts(a, "o"));         // U+006F
  EXPECT_FALSE(Accepts(a, "\xC2\xA1"));  // U+00A1
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, utf8_range_crossing_2_to_3_byte) {
  // [U+07F0 .. U+0810] crosses 0x800 boundary
  auto a = FromPerl("[\\x{7F0}-\\x{810}]");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xDF\xB0"));       // U+07F0 (2-byte)
  EXPECT_TRUE(Accepts(a, "\xDF\xBF"));       // U+07FF (2-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xE0\xA0\x80"));   // U+0800 (3-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xE0\xA0\x90"));   // U+0810 (3-byte)
  EXPECT_FALSE(Accepts(a, "\xDF\xAF"));      // U+07EF
  EXPECT_FALSE(Accepts(a, "\xE0\xA0\x91"));  // U+0811
}

TEST_F(RegexpUtilsTest, utf8_range_crossing_3_to_4_byte) {
  // [U+FFFE .. U+10001] crosses 0x10000 boundary
  auto a = FromPerl("[\\x{FFFE}-\\x{10001}]");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xEF\xBF\xBE"));      // U+FFFE (3-byte)
  EXPECT_TRUE(Accepts(a, "\xEF\xBF\xBF"));      // U+FFFF (3-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xF0\x90\x80\x80"));  // U+10000 (4-byte, boundary)
  EXPECT_TRUE(Accepts(a, "\xF0\x90\x80\x81"));  // U+10001 (4-byte)
  EXPECT_FALSE(Accepts(a, "\xEF\xBF\xBD"));     // U+FFFD
}

TEST_F(RegexpUtilsTest, utf8_range_full_unicode) {
  // [U+0000 .. U+10FFFF] - full Unicode range; all four byte-length parts
  auto a = FromPerl("[\\x{00}-\\x{10FFFF}]");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));                 // 1-byte
  EXPECT_TRUE(Accepts(a, "\xC3\xA9"));          // é (2-byte)
  EXPECT_TRUE(Accepts(a, "\xE4\xB8\xAD"));      // 中 (3-byte)
  EXPECT_TRUE(Accepts(a, "\xF0\x9F\x98\x80"));  // 😀 (4-byte)
  EXPECT_FALSE(Accepts(a, ""));                 // requires one codepoint
  EXPECT_FALSE(Accepts(a, "ab"));               // only one codepoint
}

TEST_F(RegexpUtilsTest, utf8_range_mixed_ascii_and_unicode) {
  // Char class with both an ASCII range and a Unicode range.
  auto a = FromPerl("[a-z\\x{400}-\\x{4FF}]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "абв"));     // Cyrillic
  EXPECT_TRUE(Accepts(a, "abcабв"));  // Mixed
  EXPECT_FALSE(Accepts(a, "ABC"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "a1b"));
}

// Multi-tier character classes: one class combining 1/2/3/4-byte code points,
// where every tier becomes a separate byte-sequence alternative.

TEST_F(RegexpUtilsTest, char_class_all_four_byte_tiers) {
  // a (1-byte) + б (2-byte) + 中 (3-byte) + 😀 (4-byte)
  auto a = FromPerl("[a\xD0\xB1\xE4\xB8\xAD\xF0\x9F\x98\x80]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "\xD0\xB1"));          // б
  EXPECT_TRUE(Accepts(a, "\xE4\xB8\xAD"));      // 中
  EXPECT_TRUE(Accepts(a, "\xF0\x9F\x98\x80"));  // 😀
  EXPECT_TRUE(Accepts(a, "a\xD0\xB1\xE4\xB8\xAD\xF0\x9F\x98\x80"));
  EXPECT_FALSE(Accepts(a, "b"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, char_class_ranges_across_tiers) {
  // Three ranges, one in each byte-length tier:
  //   a-z            (ASCII, 1-byte)
  //   а-я            (Cyrillic lower, 2-byte: U+0430 - U+044F)
  //   U+4E00-U+4FFF  (portion of CJK block, 3-byte)
  auto a = FromPerl("[a-z\xD0\xB0-\xD1\x8F\xE4\xB8\x80-\xE4\xBF\xBF]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));                       // ASCII
  EXPECT_TRUE(Accepts(a, "\xD0\xBF\xD1\x80\xD0\xB8"));  // при
  EXPECT_TRUE(Accepts(a, "\xE4\xB8\xAD"));              // 中 (U+4E2D)
  EXPECT_TRUE(Accepts(a, "a\xD0\xBF\xE4\xB8\xAD"));     // a + п + 中
  EXPECT_FALSE(Accepts(a, "ABC"));  // uppercase not in range
  // 中文 -- 文 (U+6587) is outside the CJK sub-range
  EXPECT_FALSE(Accepts(a, "\xE4\xB8\xAD\xE6\x96\x87"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, negated_char_class_all_four_tiers) {
  // [^aб中😀]+ - exclude one from each tier
  auto a = FromPerl("[^a\xD0\xB1\xE4\xB8\xAD\xF0\x9F\x98\x80]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "b"));
  EXPECT_TRUE(Accepts(a, "\xD0\xB2"));      // в (different Cyrillic)
  EXPECT_TRUE(Accepts(a, "\xE6\x96\x87"));  // 文 (different CJK)
  EXPECT_FALSE(Accepts(a, "a"));
  EXPECT_FALSE(Accepts(a, "\xD0\xB1"));  // б
}

// C-style escapes
//
// \n, \t, \r, \f, \v are not regexp metacharacters - they are parsed as
// literal control characters, and the classifier routes them to the acceptor
// because they change what the pattern means.

TEST_F(RegexpUtilsTest, match_escape_newline) {
  auto a = FromPerl("a\\nb");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a\nb"));
  EXPECT_FALSE(Accepts(a, "ab"));
  EXPECT_FALSE(Accepts(a, "a b"));
}

TEST_F(RegexpUtilsTest, match_escape_tab) {
  auto a = FromPerl("a\\tb");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a\tb"));
  EXPECT_FALSE(Accepts(a, "ab"));
  EXPECT_FALSE(Accepts(a, "a b"));
}

TEST_F(RegexpUtilsTest, match_escape_cr_ff_vt) {
  {
    auto a = FromPerl("\\r");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "\r"));
    EXPECT_FALSE(Accepts(a, "\n"));
  }
  {
    auto a = FromPerl("\\f");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "\f"));
  }
  {
    auto a = FromPerl("\\v");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "\v"));
  }
}

// Hex codepoint escapes: \x41 (2-digit) and \x{...} (braced), each producing
// one specific literal rune whatever its byte length.

TEST_F(RegexpUtilsTest, match_escape_hex_two_digit) {
  // \x41 = 'A'
  auto a = FromPerl("\\x41");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "A"));
  EXPECT_FALSE(Accepts(a, "a"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_escape_hex_braced_ascii) {
  // \x{20} = space
  auto a = FromPerl("a\\x{20}b");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a b"));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, match_escape_hex_braced_unicode) {
  // \x{4E2D} = 中 (U+4E2D, 3-byte UTF-8)
  auto a = FromPerl("\\x{4E2D}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xE4\xB8\xAD"));   // 中
  EXPECT_FALSE(Accepts(a, "\xE6\x96\x87"));  // 文 (different char)
}

TEST_F(RegexpUtilsTest, match_escape_hex_braced_emoji) {
  // \x{1F600} = 😀 (U+1F600, 4-byte UTF-8)
  auto a = FromPerl("\\x{1F600}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xF0\x9F\x98\x80"));   // 😀
  EXPECT_FALSE(Accepts(a, "\xF0\x9F\x8E\x89"));  // 🎉
}

// Perl-class escapes inside a character class: they union with the rest of the
// class rather than standing alone, which is a different tree shape.

TEST_F(RegexpUtilsTest, match_escape_digit_in_class) {
  auto a = FromPerl("[\\d]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "0"));
  EXPECT_TRUE(Accepts(a, "12345"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_escape_multiple_perl_in_class) {
  // [\d\s] = digits or whitespace
  auto a = FromPerl("[\\d\\s]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "   "));
  EXPECT_TRUE(Accepts(a, "1 2 3"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "a 1"));
}

TEST_F(RegexpUtilsTest, match_escape_negated_perl_in_class) {
  // [^\d] = non-digit
  auto a = FromPerl("[^\\d]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "   "));
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "abc1"));
}

TEST_F(RegexpUtilsTest, match_escape_perl_with_literal_in_class) {
  // [\d_] = digit or underscore
  auto a = FromPerl("[\\d_]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "___"));
  EXPECT_TRUE(Accepts(a, "1_2_3"));
  EXPECT_FALSE(Accepts(a, "abc"));
}

TEST_F(RegexpUtilsTest, match_escape_unicode_property_in_class) {
  // [\p{Cyrillic}_] = Cyrillic letter or underscore
  auto a = FromPerl("[\\p{Cyrillic}_]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "абв"));
  EXPECT_TRUE(Accepts(a, "__"));
  EXPECT_TRUE(Accepts(a, "а_б"));
  EXPECT_FALSE(Accepts(a, "abc"));
}

// Negated Perl classes
//
// The positive \d / \w forms are covered end-to-end elsewhere; only these
// prove the negated forms select the right terms rather than merely compiling.

TEST_F(RegexpUtilsTest, match_perl_class_non_digit) {
  auto a = FromPerl("\\D+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "hello world"));
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "abc123"));  // mixed - one digit breaks
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_perl_class_non_word) {
  auto a = FromPerl("\\W+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_TRUE(Accepts(a, "  "));
  EXPECT_TRUE(Accepts(a, "---"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "_"));  // _ is a word char
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_perl_class_non_whitespace) {
  auto a = FromPerl("\\S+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_FALSE(Accepts(a, "   "));
  EXPECT_FALSE(Accepts(a, "abc def"));  // space breaks
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, match_perl_class_combined) {
  // \d+\D+\d+ - digits, then non-digits, then digits
  auto a = FromPerl("\\d+\\D+\\d+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "12abc34"));
  EXPECT_TRUE(Accepts(a, "1x2"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "12"));
}

// Full-class detection: [\d\D], [\w\W], [\s\S] collapse to "any character",
// which is the one class that is deliberately *not* narrowed to strict UTF-8.

TEST_F(RegexpUtilsTest, full_class_digit_nondigit) {
  auto a = FromPerl("[\\d\\D]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "!@# $%^"));
  EXPECT_TRUE(Accepts(a, "abc123!@#"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, full_class_word_nonword) {
  auto a = FromPerl("[\\w\\W]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_TRUE(Accepts(a, "abc !@#"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, full_class_space_nonspace) {
  auto a = FromPerl("[\\s\\S]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "   "));
  EXPECT_TRUE(Accepts(a, "abc   def"));
  EXPECT_FALSE(Accepts(a, ""));
}

// Case-folding acceptance
//
// `(?i:)` expands each letter into its whole fold cycle, and a cycle can leave
// the letter's byte tier -- k folds with U+212A, s with U+017F. These were
// written as regression cover for a real arc-ordering bug: nothing but an
// accept/reject assertion catches a fold that emits the right runes in the
// wrong shape.

TEST_F(RegexpUtilsTest, fold_case_single_ascii_lower) {
  auto a = FromPerl("(?i:a)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "A"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "b"));
  EXPECT_FALSE(Accepts(a, "aa"));
}

TEST_F(RegexpUtilsTest, fold_case_single_ascii_upper) {
  // Same fold cycle {a, A}, entered from 'A' instead.
  auto a = FromPerl("(?i:A)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "A"));
}

TEST_F(RegexpUtilsTest, fold_case_mixed_input) {
  auto a = FromPerl("(?i:aBc)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_TRUE(Accepts(a, "aBc"));
  EXPECT_TRUE(Accepts(a, "AbC"));
  EXPECT_FALSE(Accepts(a, "abcd"));
}

TEST_F(RegexpUtilsTest, fold_case_unicode_k_kelvin) {
  // k's fold cycle includes U+212A (Kelvin sign, 3-byte UTF-8: E2 84 AA).
  auto a = FromPerl("(?i:k)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "k"));
  EXPECT_TRUE(Accepts(a, "K"));
  EXPECT_TRUE(Accepts(a, "\xE2\x84\xAA"));  // U+212A
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "l"));
}

TEST_F(RegexpUtilsTest, fold_case_unicode_s_long) {
  // s's fold cycle includes U+017F (long s, 2-byte UTF-8: C5 BF).
  auto a = FromPerl("(?i:s)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "s"));
  EXPECT_TRUE(Accepts(a, "S"));
  EXPECT_TRUE(Accepts(a, "\xC5\xBF"));  // U+017F
  EXPECT_FALSE(Accepts(a, "t"));
}

TEST_F(RegexpUtilsTest, fold_case_multiple_concat) {
  // Two separate fold groups concatenated - a different tree from (?i:abcd).
  auto a = FromPerl("(?i:ab)(?i:cd)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abcd"));
  EXPECT_TRUE(Accepts(a, "ABCD"));
  EXPECT_TRUE(Accepts(a, "AbCd"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, fold_case_non_alpha_pass_through) {
  // Digits and symbols have no fold cycle.
  auto a = FromPerl("(?i:a1b)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a1b"));
  EXPECT_TRUE(Accepts(a, "A1B"));
  EXPECT_FALSE(Accepts(a, "a2b"));
  EXPECT_FALSE(Accepts(a, "aXb"));
}

TEST_F(RegexpUtilsTest, fold_case_with_quantifier) {
  auto a = FromPerl("(?i:abc)+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_TRUE(Accepts(a, "abcABC"));
  EXPECT_TRUE(Accepts(a, "ABCabcAbC"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, fold_case_with_star_quantifier) {
  auto a = FromPerl("(?i:abc)*");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, ""));
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_TRUE(Accepts(a, "abcABCaBc"));
  EXPECT_FALSE(Accepts(a, "abd"));
}

TEST_F(RegexpUtilsTest, fold_case_with_alternation) {
  auto a = FromPerl("(?i:foo|bar)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo"));
  EXPECT_TRUE(Accepts(a, "FOO"));
  EXPECT_TRUE(Accepts(a, "Foo"));
  EXPECT_TRUE(Accepts(a, "bar"));
  EXPECT_TRUE(Accepts(a, "BAR"));
  EXPECT_FALSE(Accepts(a, "baz"));
}

TEST_F(RegexpUtilsTest, fold_case_combined_with_dot_star) {
  auto a = FromPerl("(?i:foo).*(?i:bar)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foobar"));
  EXPECT_TRUE(Accepts(a, "FOObar"));
  EXPECT_TRUE(Accepts(a, "fooBAR"));
  EXPECT_TRUE(Accepts(a, "FooXyZBar"));
  EXPECT_FALSE(Accepts(a, "foo"));
  EXPECT_FALSE(Accepts(a, "bar"));
}

TEST_F(RegexpUtilsTest, fold_case_with_perl_class) {
  // Folding \d is a no-op - digits have no case.
  auto a = FromPerl("(?i:\\d+)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "abc"));
}

TEST_F(RegexpUtilsTest, fold_case_cyrillic) {
  // Cyrillic а (U+0430) folds with А (U+0410)
  auto a = FromPerl("(?i:\xD0\xB0)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xD0\xB0"));   // а
  EXPECT_TRUE(Accepts(a, "\xD0\x90"));   // А
  EXPECT_FALSE(Accepts(a, "\xD0\xB1"));  // б
}

TEST_F(RegexpUtilsTest, fold_case_cyrillic_string) {
  // (?i:мир) - each letter folds independently
  auto a = FromPerl("(?i:\xD0\xBC\xD0\xB8\xD1\x80)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xD0\xBC\xD0\xB8\xD1\x80"));           // мир
  EXPECT_TRUE(Accepts(a, "\xD0\x9C\xD0\x98\xD0\xA0"));           // МИР
  EXPECT_TRUE(Accepts(a, "\xD0\x9C\xD0\xB8\xD1\x80"));           // Мир
  EXPECT_FALSE(Accepts(a, "\xD0\xBC\xD0\xB8\xD1\x80\xD0\xB0"));  // мира
}

TEST_F(RegexpUtilsTest, fold_case_latin_extended) {
  // Latin ñ (U+00F1) folds with Ñ (U+00D1)
  auto a = FromPerl("(?i:\xC3\xB1)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xC3\xB1"));  // ñ
  EXPECT_TRUE(Accepts(a, "\xC3\x91"));  // Ñ
  EXPECT_FALSE(Accepts(a, "n"));
}

TEST_F(RegexpUtilsTest, fold_case_mixed_ascii_and_cyrillic) {
  auto a = FromPerl("(?i:aаb)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "aаb"));
  EXPECT_TRUE(Accepts(a, "AАB"));
  EXPECT_TRUE(Accepts(a, "aАB"));
  EXPECT_FALSE(Accepts(a, "aбb"));
}

// Inline flag negation and DotNL: a flag applies to the subtree it is written
// in, so turning one off in the middle has to be honoured there and nowhere
// else.

TEST_F(RegexpUtilsTest, flag_negate_case_insensitive) {
  // (?i:a(?-i:b)c) - 'a' and 'c' fold, 'b' does not.
  auto a = FromPerl("(?i:a(?-i:b)c)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "Abc"));
  EXPECT_TRUE(Accepts(a, "abC"));
  EXPECT_TRUE(Accepts(a, "AbC"));
  EXPECT_FALSE(Accepts(a, "aBc"));
  EXPECT_FALSE(Accepts(a, "ABc"));
  EXPECT_FALSE(Accepts(a, "ABC"));
  EXPECT_FALSE(Accepts(a, "xbc"));
}

TEST_F(RegexpUtilsTest, flag_negate_case_insensitive_standalone) {
  auto a = FromPerl("(?-i:abc)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "ABC"));
  EXPECT_FALSE(Accepts(a, "Abc"));
}

TEST_F(RegexpUtilsTest, flag_dot_nl_enabled) {
  // (?s:.) - dot matches newline when DotNL is on
  auto a = FromPerl("(?s:.)");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "\n"));
  EXPECT_TRUE(Accepts(a, " "));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, flag_dot_nl_disabled_by_default) {
  auto a = FromPerl(".");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_FALSE(Accepts(a, "\n"));  // the default is DotNL off
}

// Unicode properties and negated classes over multi-byte content.

TEST_F(RegexpUtilsTest, perl_unicode_property) {
  auto a = FromPerl("\\p{Cyrillic}+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "привет"));
  EXPECT_TRUE(Accepts(a, "абв"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, negated_unicode_property) {
  auto a = FromPerl("\\P{Cyrillic}+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "hello"));
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "中文"));
  EXPECT_TRUE(Accepts(a, "\xC3\xA9"));        // é (Latin, not Cyrillic)
  EXPECT_FALSE(Accepts(a, "\xD0\xB0"));       // а (Cyrillic)
  EXPECT_FALSE(Accepts(a, "hello\xD0\xB0"));  // one Cyrillic char breaks it
}

TEST_F(RegexpUtilsTest, negated_unicode_range) {
  // Anything outside the Cyrillic block.
  auto a = FromPerl("[^\\x{400}-\\x{4FF}]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "hello"));
  EXPECT_TRUE(Accepts(a, "\xE4\xB8\xAD"));      // 中 (3-byte)
  EXPECT_TRUE(Accepts(a, "\xF0\x9F\x98\x80"));  // 😀 (4-byte)
  EXPECT_FALSE(Accepts(a, "\xD0\xB0"));         // а (inside Cyrillic)
}

TEST_F(RegexpUtilsTest, negated_char_class_mixed_ascii_unicode) {
  // [^a-zа-я]+ = not ASCII lowercase and not Cyrillic lowercase
  auto a = FromPerl("[^a-z\xD0\xB0-\xD1\x8F]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "\xD0\x90"));   // А (Cyrillic upper) ok
  EXPECT_FALSE(Accepts(a, "abc"));       // lowercase ASCII excluded
  EXPECT_FALSE(Accepts(a, "\xD0\xB0"));  // а (Cyrillic lower) excluded
}

TEST_F(RegexpUtilsTest, negated_single_char) {
  auto a = FromPerl("[^a]");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "b"));
  EXPECT_TRUE(Accepts(a, "1"));
  EXPECT_TRUE(Accepts(a, " "));
  EXPECT_FALSE(Accepts(a, "a"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "bb"));
}

TEST_F(RegexpUtilsTest, perl_word_boundary_negative) {
  auto a = FromPerl("foo\\Bbar");
  EXPECT_TRUE(Accepts(a, "foobar"));
  EXPECT_FALSE(Accepts(a, "foo"));
  EXPECT_FALSE(Accepts(a, "bar"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "fooXbar"));
  auto b = FromPerl("foo\\B.*");
  EXPECT_TRUE(Accepts(b, "foobar"));
  EXPECT_FALSE(Accepts(b, "foo bar"));
  EXPECT_FALSE(Accepts(b, "foo"));
}

TEST_F(RegexpUtilsTest, perl_word_boundary_inside_term) {
  for (const auto* pattern :
       {"^(the\\s+)?siemens\\b.*", "(?i)^(the\\s+)?SIEMENS\\b.*"}) {
    SCOPED_TRACE(pattern);
    auto a = FromPerl(pattern);
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "siemens"));
    EXPECT_TRUE(Accepts(a, "siemens financial services"));
    EXPECT_TRUE(Accepts(a, "the siemens ag"));
    EXPECT_TRUE(Accepts(a, "siemens-energy"));
    EXPECT_FALSE(Accepts(a, "siemensland"));
    EXPECT_FALSE(Accepts(a, "the siemens2"));
    EXPECT_FALSE(Accepts(a, "thesiemens"));
  }
  auto c = FromPerl(".*\\bdata engineer\\b.*");
  EXPECT_TRUE(Accepts(c, "senior data engineer"));
  EXPECT_TRUE(Accepts(c, "data engineer, gcp"));
  EXPECT_FALSE(Accepts(c, "bigdata engineer"));
  EXPECT_FALSE(Accepts(c, "data engineering"));
}

TEST_F(RegexpUtilsTest, perl_anchors_inside_term) {
  auto a = FromPerl("a$b");
  ASSERT_TRUE(a.ok());
  EXPECT_FALSE(Accepts(a, "ab"));
  auto b = FromPerl("(?m)a$\\n^b");
  ASSERT_TRUE(b.ok());
  EXPECT_TRUE(Accepts(b, "a\nb"));
  EXPECT_FALSE(Accepts(b, "ab"));
  auto c = FromPerl("x^y");
  ASSERT_TRUE(c.ok());
  EXPECT_FALSE(Accepts(c, "xy"));
}

TEST_F(RegexpUtilsTest, perl_non_capturing_group) {
  auto a = FromPerl("(?:ab)+c");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "ababc"));
  EXPECT_FALSE(Accepts(a, "c"));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, perl_any_byte) {
  // \C matches a single raw byte
  auto a = FromPerl("a\\Cb");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "aXb"));
  EXPECT_TRUE(Accepts(a, "a1b"));
}

TEST_F(RegexpUtilsTest, perl_counted_quantifiers) {
  {
    auto a = FromPerl("a{3}");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "aaa"));
    EXPECT_FALSE(Accepts(a, "aa"));
    EXPECT_FALSE(Accepts(a, "aaaa"));
  }
  {
    auto a = FromPerl("a{2,4}");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, "a"));
    EXPECT_TRUE(Accepts(a, "aa"));
    EXPECT_TRUE(Accepts(a, "aaa"));
    EXPECT_TRUE(Accepts(a, "aaaa"));
    EXPECT_FALSE(Accepts(a, "aaaaa"));
  }
  {
    auto a = FromPerl("a{2,}");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, "a"));
    EXPECT_TRUE(Accepts(a, "aa"));
    EXPECT_TRUE(Accepts(a, "aaaaaaaaa"));
  }
}

// POSIX bracket classes, which both dialects share.

TEST_F(RegexpUtilsTest, posix_class_alpha) {
  auto a = FromPerl("[[:alpha:]]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_TRUE(Accepts(a, "aBcDeF"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "abc123"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, posix_class_digit) {
  auto a = FromPerl("[[:digit:]]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "0"));
  EXPECT_TRUE(Accepts(a, "12345"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "1a2"));
}

TEST_F(RegexpUtilsTest, posix_class_alnum) {
  auto a = FromPerl("[[:alnum:]]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "abc123"));
  EXPECT_TRUE(Accepts(a, "ABC"));
  EXPECT_FALSE(Accepts(a, "abc_"));  // underscore is not alnum
  EXPECT_FALSE(Accepts(a, " "));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, posix_class_space) {
  auto a = FromPerl("[[:space:]]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, " "));
  EXPECT_TRUE(Accepts(a, "   "));
  EXPECT_TRUE(Accepts(a, "\t"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, posix_class_upper_lower) {
  {
    auto a = FromPerl("[[:upper:]]+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ABC"));
    EXPECT_FALSE(Accepts(a, "abc"));
    EXPECT_FALSE(Accepts(a, "Abc"));
  }
  {
    auto a = FromPerl("[[:lower:]]+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "abc"));
    EXPECT_FALSE(Accepts(a, "ABC"));
    EXPECT_FALSE(Accepts(a, "aBc"));
  }
}

TEST_F(RegexpUtilsTest, posix_class_negated) {
  auto a = FromPerl("[[:^alpha:]]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "   "));
  EXPECT_TRUE(Accepts(a, "!@#"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "a1"));
}

TEST_F(RegexpUtilsTest, posix_class_combined_with_range) {
  auto a = FromPerl("[[:digit:]_]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "123"));
  EXPECT_TRUE(Accepts(a, "_"));
  EXPECT_TRUE(Accepts(a, "1_2_3"));
  EXPECT_FALSE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, ""));
}

// POSIX ERE dialect
//
// The POSIX syntax parses without the Perl classes, the Perl boundaries, the
// Perl extensions and the Unicode groups. Core ERE features work; every Perl
// extension is a parse error, i.e. an acceptor of nothing.

TEST_F(RegexpUtilsTest, posix_ere_literal) {
  auto a = FromPosix("foo");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo"));
  EXPECT_FALSE(Accepts(a, "bar"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, posix_ere_basic_metacharacters) {
  {
    auto a = FromPosix("a.b");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "axb"));
    EXPECT_FALSE(Accepts(a, "ab"));
  }
  {
    auto a = FromPosix("ab*c");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ac"));
    EXPECT_TRUE(Accepts(a, "abbbc"));
  }
  {
    auto a = FromPosix("ab+c");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, "ac"));
    EXPECT_TRUE(Accepts(a, "abc"));
    EXPECT_TRUE(Accepts(a, "abbbc"));
  }
  {
    auto a = FromPosix("ab?c");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ac"));
    EXPECT_TRUE(Accepts(a, "abc"));
    EXPECT_FALSE(Accepts(a, "abbc"));
  }
}

TEST_F(RegexpUtilsTest, posix_ere_char_class_range) {
  auto a = FromPosix("[a-z]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_TRUE(Accepts(a, "z"));
  EXPECT_FALSE(Accepts(a, "ABC"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, posix_ere_char_class_negated) {
  auto a = FromPosix("[^0-9]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "abc"));
  EXPECT_FALSE(Accepts(a, "123"));
  EXPECT_FALSE(Accepts(a, "a1b"));
}

TEST_F(RegexpUtilsTest, posix_ere_bracket_class_alpha_digit) {
  // The canonical POSIX spelling of what Perl writes \w / \d for.
  {
    auto a = FromPosix("[[:alpha:]]+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "abc"));
    EXPECT_TRUE(Accepts(a, "ABC"));
    EXPECT_FALSE(Accepts(a, "123"));
    EXPECT_FALSE(Accepts(a, "abc1"));
  }
  {
    auto a = FromPosix("[[:digit:]]+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "123"));
    EXPECT_FALSE(Accepts(a, "abc"));
  }
}

TEST_F(RegexpUtilsTest, posix_ere_alternation_grouping) {
  auto a = FromPosix("(cat|dog)+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "cat"));
  EXPECT_TRUE(Accepts(a, "dog"));
  EXPECT_TRUE(Accepts(a, "catdog"));
  EXPECT_TRUE(Accepts(a, "catcatdog"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "bird"));
}

TEST_F(RegexpUtilsTest, posix_ere_counted_quantifier) {
  {
    auto a = FromPosix("a{3}");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "aaa"));
    EXPECT_FALSE(Accepts(a, "aa"));
    EXPECT_FALSE(Accepts(a, "aaaa"));
  }
  {
    auto a = FromPosix("a{2,4}");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "aa"));
    EXPECT_TRUE(Accepts(a, "aaaa"));
    EXPECT_FALSE(Accepts(a, "a"));
    EXPECT_FALSE(Accepts(a, "aaaaa"));
  }
  {
    auto a = FromPosix("a{2,}");
    ASSERT_TRUE(a.ok());
    EXPECT_FALSE(Accepts(a, "a"));
    EXPECT_TRUE(Accepts(a, "aa"));
    EXPECT_TRUE(Accepts(a, "aaaaaaaaa"));
  }
}

TEST_F(RegexpUtilsTest, posix_ere_anchors) {
  // Anchors are no-ops for whole-term matching in both dialects.
  auto a = FromPosix("^foo$");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo"));
  EXPECT_FALSE(Accepts(a, "foobar"));
  EXPECT_FALSE(Accepts(a, "barfoo"));
}

TEST_F(RegexpUtilsTest, posix_ere_dot_star_prefix) {
  auto a = FromPosix("foo.*");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo"));
  EXPECT_TRUE(Accepts(a, "foobar"));
  EXPECT_FALSE(Accepts(a, "fo"));
  EXPECT_FALSE(Accepts(a, "barfoo"));
}

TEST_F(RegexpUtilsTest, posix_ere_utf8_literal) {
  // Only \p{...} group names are gated on the Unicode-groups flag; literal
  // UTF-8 characters pass through whatever the dialect.
  auto a = FromPosix("\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "hello"));
}

TEST_F(RegexpUtilsTest, posix_ere_stacked_quantifier_allowed) {
  // Stacked quantifiers are rejected only when the Perl extensions are on; in
  // POSIX they parse and squash to a single star. The inverse is anchored by
  // invalid_double_quantifier.
  auto a = FromPosix("a**");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, ""));
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "aaa"));
  EXPECT_FALSE(Accepts(a, "b"));
}

TEST_F(RegexpUtilsTest, posix_ere_perl_equivalence_core_features) {
  // A pattern valid in both dialects has to select the same terms in both:
  // testing each dialect alone would not catch a change that shifted one of
  // them.
  constexpr std::string_view kPatterns[] = {
    "abc",      "a.b",          "ab*c",         "ab+c",         "ab?c",
    "a{2,4}",   "(a|b)+",       "[a-z]+",       "[^0-9]+",      "^foo$",
    "foo.*bar", "[[:alpha:]]+", "[[:digit:]]+", "cat|dog|bird",
  };
  constexpr std::string_view kInputs[] = {
    "",    "a",           "abc", "aaa", "foo", "foobar",
    "123", "hello world", "cat", "dog", "ac",
  };

  for (auto pat : kPatterns) {
    SCOPED_TRACE(testing::Message() << "pattern: " << pat);
    const auto perl = FromPerl(pat);
    const auto posix = FromPosix(pat);
    ASSERT_TRUE(perl.ok());
    ASSERT_TRUE(posix.ok());
    for (auto in : kInputs) {
      EXPECT_EQ(Accepts(perl, in), Accepts(posix, in))
        << "pattern: " << pat << " input: " << in;
    }
  }
}

// POSIX rejects every Perl extension - the acceptor is not ok and selects
// nothing, rather than silently falling back to a different reading.

TEST_F(RegexpUtilsTest, posix_ere_rejects_perl_digit_class) {
  EXPECT_FALSE(FromPosix("\\d+").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_perl_word_class) {
  EXPECT_FALSE(FromPosix("\\w+").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_word_boundary) {
  EXPECT_FALSE(FromPosix("\\bfoo").ok());
  EXPECT_FALSE(FromPosix("foo\\B").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_non_capturing_group) {
  EXPECT_FALSE(FromPosix("(?:ab)+").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_inline_flag) {
  EXPECT_FALSE(FromPosix("(?i:abc)").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_literal_quoting) {
  EXPECT_FALSE(FromPosix("\\Q.*\\E").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_unicode_property) {
  EXPECT_FALSE(FromPosix("\\p{Cyrillic}+").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_named_capture) {
  EXPECT_FALSE(FromPosix("(?P<w>foo)").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_rejects_any_byte) {
  EXPECT_FALSE(FromPosix("a\\Cb").ok());
}

TEST_F(RegexpUtilsTest, posix_ere_default_is_perl) {
  // Without an explicit syntax the default is Perl, so everything POSIX
  // rejects above has to work.
  {
    auto a = FromPerl("\\d+");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "123"));
  }
  {
    auto a = FromPerl("(?i:abc)");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ABC"));
  }
  {
    auto a = FromPerl("(?:ab)+c");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "ababc"));
  }
}

// Malformed patterns: each is rejected outright rather than silently becoming
// an accept-all, which would turn a typo into a full-dictionary scan.

TEST_F(RegexpUtilsTest, invalid_unclosed_paren) {
  const auto a = FromPerl("(abc");
  EXPECT_FALSE(a.ok());
  EXPECT_EQ("missing ): (abc", a.Error());
}

TEST_F(RegexpUtilsTest, invalid_part_rejects_the_union) {
  using Part = irs::RegexpAcceptor::Part;
  using Kind = irs::RegexpAcceptor::PartKind;
  const Part parts[] = {
    {Kind::Prefix, ToBytesView("auto")},
    {Kind::Perl, ToBytesView("(abc")},
    {Kind::Term, ToBytesView("zeta")},
  };
  const irs::RegexpAcceptor a{parts};
  EXPECT_FALSE(a.ok());
  EXPECT_EQ("missing ): (abc", a.Error());
}

TEST_F(RegexpUtilsTest, invalid_unexpected_rparen) {
  EXPECT_FALSE(FromPerl("abc)").ok());
}

TEST_F(RegexpUtilsTest, invalid_unclosed_bracket) {
  EXPECT_FALSE(FromPerl("[abc").ok());
}

TEST_F(RegexpUtilsTest, invalid_empty_bracket) {
  EXPECT_FALSE(FromPerl("[]").ok());
}

TEST_F(RegexpUtilsTest, invalid_quantifier_at_start) {
  EXPECT_FALSE(FromPerl("*abc").ok());
  EXPECT_FALSE(FromPerl("+abc").ok());
  EXPECT_FALSE(FromPerl("?abc").ok());
}

TEST_F(RegexpUtilsTest, invalid_trailing_backslash) {
  EXPECT_FALSE(FromPerl("abc\\").ok());
}

TEST_F(RegexpUtilsTest, invalid_range_order) {
  EXPECT_FALSE(FromPerl("[z-a]").ok());
}

TEST_F(RegexpUtilsTest, invalid_double_quantifier) {
  EXPECT_FALSE(FromPerl("a**").ok());
  EXPECT_FALSE(FromPerl("a++").ok());
  EXPECT_FALSE(FromPerl("a?*").ok());
  EXPECT_FALSE(FromPerl("a*+").ok());
}

TEST_F(RegexpUtilsTest, invalid_quantifier_after_pipe) {
  EXPECT_FALSE(FromPerl("a|*").ok());
  EXPECT_FALSE(FromPerl("a|+").ok());
}

TEST_F(RegexpUtilsTest, invalid_quantifier_after_open_paren) {
  EXPECT_FALSE(FromPerl("(*a)").ok());
  EXPECT_FALSE(FromPerl("(+a)").ok());
}

namespace {

std::string BlowupMatch() { return "a" + std::string(15, 'b'); }

}  // namespace

TEST_F(RegexpUtilsTest, max_mem_default_allows_blowup_pattern) {
  auto a = FromPerl("[ab]*a[ab]{15}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, BlowupMatch()));
  EXPECT_TRUE(Accepts(a, std::string(16, 'a')));
  EXPECT_TRUE(Accepts(a, "b" + BlowupMatch()));
  EXPECT_FALSE(Accepts(a, std::string(16, 'b')));
  EXPECT_FALSE(Accepts(a, std::string(15, 'a')));
}

TEST_F(RegexpUtilsTest, max_mem_too_small_rejects_everything) {
  const irs::RegexpAcceptor a{ToBytesView("[abc]{5}"), irs::RegexpSyntax::Perl,
                              1};
  EXPECT_FALSE(a.ok());
  EXPECT_EQ("regular expression is too complex", a.Error());
  EXPECT_FALSE(Accepts(a, "abcab"));
  EXPECT_FALSE(Accepts(a, ""));
}

TEST_F(RegexpUtilsTest, dfa_budget_exhausted_stays_exact) {
  for (const size_t budget : {size_t{1}, size_t{4} << 10}) {
    SCOPED_TRACE(testing::Message("budget: ") << budget);
    const irs::RegexpAcceptor a{ToBytesView("[ab]*a[ab]{15}"),
                                irs::RegexpSyntax::Perl,
                                irs::RegexpAcceptor::kDefaultMaxMem, budget};
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, BlowupMatch()));
    EXPECT_TRUE(Accepts(a, std::string(16, 'a')));
    EXPECT_TRUE(Accepts(a, "b" + BlowupMatch()));
    EXPECT_TRUE(Accepts(a, "ab" + BlowupMatch()));
    EXPECT_FALSE(Accepts(a, std::string(16, 'b')));
    EXPECT_FALSE(Accepts(a, std::string(15, 'a')));
    EXPECT_FALSE(Accepts(a, BlowupMatch() + "c"));
    EXPECT_FALSE(Accepts(a, ""));
    const irs::RegexpAcceptor w{
      ToBytesView("(?i)^(the\\s+)?siemens\\b.*|.*\\bdata engineer\\b.*"),
      irs::RegexpSyntax::Perl, irs::RegexpAcceptor::kDefaultMaxMem, budget};
    ASSERT_TRUE(w.ok());
    EXPECT_TRUE(Accepts(w, "The Siemens AG"));
    EXPECT_TRUE(Accepts(w, "senior data engineer"));
    EXPECT_FALSE(Accepts(w, "siemensland"));
    EXPECT_FALSE(Accepts(w, "bigdata engineer"));
    EXPECT_FALSE(Accepts(w, "data engineering"));
  }
}

TEST_F(RegexpUtilsTest, dfa_budget_exhausted_walk_state_is_unknown) {
  const irs::RegexpAcceptor a{ToBytesView("[ab]*a[ab]{15}"),
                              irs::RegexpSyntax::Perl,
                              irs::RegexpAcceptor::kDefaultMaxMem, 1};
  ASSERT_TRUE(a.ok());
  const auto start = a.Start();
  EXPECT_TRUE(irs::RegexpAcceptor::Unknown(start));
  EXPECT_TRUE(irs::RegexpAcceptor::Alive(start));
  uint32_t lo = 1;
  uint32_t hi = 0;
  ASSERT_TRUE(a.LiveRange(start, lo, hi));
  EXPECT_EQ(0, lo);
  EXPECT_EQ(irs::RegexpAcceptor::kMaxLabel, hi);
  EXPECT_EQ(start, a.Step(start, 'c'));
  EXPECT_TRUE(a.LowerBound().empty());
}

TEST_F(RegexpUtilsTest, max_mem_generous_budget_builds_normal_pattern) {
  const irs::RegexpAcceptor a{ToBytesView("(a|b)(c|d)(e|f)"),
                              irs::RegexpSyntax::Perl,
                              irs::RegexpAcceptor::kDefaultMaxMem};
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(a.Error().empty());
  EXPECT_TRUE(Accepts(a, "ace"));
  EXPECT_TRUE(Accepts(a, "bdf"));
  EXPECT_FALSE(Accepts(a, "acg"));
  EXPECT_FALSE(Accepts(a, "ac"));
}

// Large counted quantifiers: the parser expands {n,m} into concatenations, and
// a big count is where that expansion is most likely to go wrong.

TEST_F(RegexpUtilsTest, simplify_large_exact_count) {
  auto a = FromPerl("a{100}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, std::string(100, 'a')));
  EXPECT_FALSE(Accepts(a, std::string(99, 'a')));
  EXPECT_FALSE(Accepts(a, std::string(101, 'a')));
}

TEST_F(RegexpUtilsTest, simplify_large_bounded_range) {
  auto a = FromPerl("a{50,100}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, std::string(50, 'a')));
  EXPECT_TRUE(Accepts(a, std::string(75, 'a')));
  EXPECT_TRUE(Accepts(a, std::string(100, 'a')));
  EXPECT_FALSE(Accepts(a, std::string(49, 'a')));
  EXPECT_FALSE(Accepts(a, std::string(101, 'a')));
}

TEST_F(RegexpUtilsTest, simplify_large_open_range) {
  auto a = FromPerl("a{50,}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, std::string(50, 'a')));
  EXPECT_TRUE(Accepts(a, std::string(100, 'a')));
  EXPECT_FALSE(Accepts(a, std::string(49, 'a')));
}

TEST_F(RegexpUtilsTest, simplify_nested_counted_group) {
  auto a = FromPerl("(ab){3,5}");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "ababab"));           // 3
  EXPECT_TRUE(Accepts(a, "abababab"));         // 4
  EXPECT_TRUE(Accepts(a, "ababababab"));       // 5
  EXPECT_FALSE(Accepts(a, "abab"));            // 2
  EXPECT_FALSE(Accepts(a, "ababababababab"));  // 7
}

// Assorted real-world shapes.

TEST_F(RegexpUtilsTest, edge_anchors_ignored) {
  {
    auto a = FromPerl("^foo$");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "foo"));
    EXPECT_FALSE(Accepts(a, "foobar"));
  }
  {
    auto a = FromPerl("^foo");
    ASSERT_TRUE(a.ok());
    EXPECT_TRUE(Accepts(a, "foo"));
  }
}

TEST_F(RegexpUtilsTest, edge_nested_groups_complex) {
  auto a = FromPerl("((a|b)*c)+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "c"));
  EXPECT_TRUE(Accepts(a, "ac"));
  EXPECT_TRUE(Accepts(a, "bc"));
  EXPECT_TRUE(Accepts(a, "abababc"));
  EXPECT_TRUE(Accepts(a, "cc"));
  EXPECT_TRUE(Accepts(a, "acbc"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, edge_email_like_pattern) {
  auto a = FromPerl("[a-z]+@[a-z]+\\.[a-z]+");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "user@mail.com"));
  EXPECT_TRUE(Accepts(a, "test@example.org"));
  EXPECT_FALSE(Accepts(a, "user@mail"));
  EXPECT_FALSE(Accepts(a, "@mail.com"));
  EXPECT_FALSE(Accepts(a, "user@.com"));
}

TEST_F(RegexpUtilsTest, edge_long_alternation) {
  auto a = FromPerl("a|b|c|d|e|f|g|h|i|j");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_TRUE(Accepts(a, "j"));
  EXPECT_FALSE(Accepts(a, "k"));
  EXPECT_FALSE(Accepts(a, "ab"));
}

TEST_F(RegexpUtilsTest, edge_deeply_nested) {
  auto a = FromPerl("((((a))))");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "a"));
  EXPECT_FALSE(Accepts(a, ""));
  EXPECT_FALSE(Accepts(a, "aa"));
}

TEST_F(RegexpUtilsTest, edge_accepting_state_reads_nothing) {
  auto a = FromPerl("f.o");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "foo"));
  EXPECT_TRUE(Accepts(a, "fao"));
  EXPECT_FALSE(Accepts(a, "fooo"));
  EXPECT_FALSE(Accepts(a, "fo"));
  EXPECT_FALSE(Accepts(a, "bar"));
}

TEST_F(RegexpUtilsTest, edge_mixed_quantifiers) {
  auto a = FromPerl("a+b*c?d");
  ASSERT_TRUE(a.ok());
  EXPECT_TRUE(Accepts(a, "ad"));
  EXPECT_TRUE(Accepts(a, "abd"));
  EXPECT_TRUE(Accepts(a, "acd"));
  EXPECT_TRUE(Accepts(a, "abcd"));
  EXPECT_TRUE(Accepts(a, "aaabbbcd"));
  EXPECT_FALSE(Accepts(a, "d"));
  EXPECT_FALSE(Accepts(a, "abccd"));
}

// StepRun and LiveRange
//
// These are what the dictionary walk drives instead of testing keys one at a
// time: `StepRun` decides a whole block prefix in one pass and `LiveRange`
// tells the walk which of a block's entries can reach the automaton at all.
// Nothing else reaches the chunk/tail split.

TEST_F(RegexpUtilsTest, step_run_consumes_a_self_looping_run) {
  // The start state of `[ab]*c` self-loops on 'a' and 'b'.
  const auto a = FromPerl("[ab]*c");
  ASSERT_TRUE(a.ok());
  const std::string run(20, 'a');
  const auto* p = ToBytesView(run).data();

  irs::RegexpAcceptor::State out{};
  EXPECT_EQ(run.size(), a.StepRun(a.Start(), p, run.size(), out));
  EXPECT_EQ(a.Start(), out);
}

TEST_F(RegexpUtilsTest, step_run_stops_at_the_first_moving_byte) {
  const auto a = FromPerl("[ab]*c");
  ASSERT_TRUE(a.ok());

  // Inside the byte-at-a-time tail (the chunk is 8 bytes).
  {
    const std::string run = "aaaaaaaaac";
    const auto* p = ToBytesView(run).data();
    irs::RegexpAcceptor::State out{};
    EXPECT_EQ(9, a.StepRun(a.Start(), p, run.size(), out));
    EXPECT_EQ(a.Step(a.Start(), 'c'), out);
    EXPECT_TRUE(irs::RegexpAcceptor::Alive(out));
  }
  // Inside a chunk: the fold marks it dirty and the tail re-walks it.
  {
    const std::string run = "aaaaaaaacaaaaaaa";
    const auto* p = ToBytesView(run).data();
    irs::RegexpAcceptor::State out{};
    EXPECT_EQ(8, a.StepRun(a.Start(), p, run.size(), out));
    EXPECT_EQ(a.Step(a.Start(), 'c'), out);
  }
  // A byte that kills the automaton is a move like any other.
  {
    const std::string run = "aaaaaaaax";
    const auto* p = ToBytesView(run).data();
    irs::RegexpAcceptor::State out{};
    EXPECT_EQ(8, a.StepRun(a.Start(), p, run.size(), out));
    EXPECT_FALSE(irs::RegexpAcceptor::Alive(out));
  }
  // An empty run never moves.
  {
    irs::RegexpAcceptor::State out{};
    EXPECT_EQ(0, a.StepRun(a.Start(), nullptr, 0, out));
    EXPECT_EQ(a.Start(), out);
  }
}

TEST_F(RegexpUtilsTest, step_run_stops_at_every_position) {
  const auto a = FromPerl("[ab]*c");
  ASSERT_TRUE(a.ok());
  for (size_t size = 0; size <= 40; ++size) {
    for (size_t at = 0; at <= size; ++at) {
      SCOPED_TRACE(testing::Message("size ") << size << " at " << at);
      std::string run(size, 'b');
      if (at != size) {
        run[at] = 'c';
      }
      const auto* p = ToBytesView(run).data();
      irs::RegexpAcceptor::State out{};
      ASSERT_EQ(at, a.StepRun(a.Start(), p, run.size(), out));
      ASSERT_EQ(at == size ? a.Start() : a.Step(a.Start(), 'c'), out);
    }
  }
}

TEST_F(RegexpUtilsTest, live_range_hulls_the_live_labels) {
  const auto a = FromPerl("[ab]*c");
  ASSERT_TRUE(a.ok());

  uint32_t lo = 0;
  uint32_t hi = 0;
  ASSERT_TRUE(a.LiveRange(a.Start(), lo, hi));
  EXPECT_EQ('a', lo);
  EXPECT_EQ('c', hi);

  // 0x01 and 'z' are 121 labels apart, so the hull spans most of the alphabet
  // even though only two labels are in it.
  const auto sparse = FromPerl("[\\x01z]");
  ASSERT_TRUE(sparse.ok());
  ASSERT_TRUE(sparse.LiveRange(sparse.Start(), lo, hi));
  EXPECT_EQ(0x01, lo);
  EXPECT_EQ('z', hi);

  // Nothing leaves the state after the whole pattern is matched.
  EXPECT_FALSE(a.LiveRange(a.Step(a.Start(), 'c'), lo, hi));
}

TEST_F(RegexpUtilsTest, concurrent_first_use) {
  constexpr std::string_view kPatterns[]{
    "[ab]*a[ab]{10}",
    "(.*e){3}.*",
    "(ab|ba|aab)*e?x",
  };
  constexpr size_t kBudgets[]{size_t{4} << 10,
                              irs::RegexpAcceptor::kDefaultMaxDfaMem};
  constexpr size_t kThreads = 8;
  constexpr size_t kRounds = 8;

  std::mt19937 rng{1268};
  std::vector<std::string> keys;
  keys.reserve(2000);
  for (size_t i = 0; i != 2000; ++i) {
    std::string key(1 + rng() % 24, 'a');
    for (auto& c : key) {
      c = "abex"[rng() % 4];
    }
    keys.emplace_back(std::move(key));
  }

  const auto walk = [](const irs::RegexpAcceptor& a, std::string_view key) {
    auto state = a.Start();
    for (const auto c : key) {
      if (irs::RegexpAcceptor::Unknown(state)) {
        return a.Matches(ToBytesView(key));
      }
      uint32_t lo = 1;
      uint32_t hi = 0;
      a.LiveRange(state, lo, hi);
      state = a.Step(state, static_cast<irs::byte_type>(c));
      if (!irs::RegexpAcceptor::Alive(state)) {
        return false;
      }
    }
    if (irs::RegexpAcceptor::Unknown(state)) {
      return a.Matches(ToBytesView(key));
    }
    irs::byte_type payload{};
    return a.Accept(state, payload);
  };

  for (const auto pattern : kPatterns) {
    SCOPED_TRACE(testing::Message("Pattern: '") << pattern << "'");
    std::vector<uint8_t> expected;
    expected.reserve(keys.size());
    {
      const auto oracle = FromPerl(pattern);
      ASSERT_TRUE(oracle.ok());
      for (const auto& key : keys) {
        expected.push_back(Accepts(oracle, key));
      }
    }

    for (const auto budget : kBudgets) {
      SCOPED_TRACE(testing::Message("budget: ") << budget);
      for (size_t round = 0; round != kRounds; ++round) {
        const irs::RegexpAcceptor shared{
          ToBytesView(pattern), irs::RegexpSyntax::Perl,
          irs::RegexpAcceptor::kDefaultMaxMem, budget};
        ASSERT_TRUE(shared.ok());

        std::latch start{kThreads};
        std::vector<std::vector<uint8_t>> actual(
          kThreads, std::vector<uint8_t>(keys.size()));
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (size_t t = 0; t != kThreads; ++t) {
          workers.emplace_back([&, t] {
            start.arrive_and_wait();
            for (size_t i = 0; i != keys.size(); ++i) {
              const size_t k = (i + t * 131) % keys.size();
              actual[t][k] =
                t % 2 == 0 ? Accepts(shared, keys[k]) : walk(shared, keys[k]);
            }
          });
        }
        for (auto& worker : workers) {
          worker.join();
        }
        for (size_t t = 0; t != kThreads; ++t) {
          ASSERT_EQ(expected, actual[t]) << "thread " << t;
        }
      }
    }
  }
}

TEST_F(RegexpUtilsTest, conjunction_concurrent_first_use) {
  constexpr std::string_view kPatterns[]{
    ".*a.{4}",
    "(.*e){2}.*",
    "(ab|ba|aab|e|x)*",
  };
  constexpr size_t kBudgets[]{size_t{4} << 10,
                              irs::RegexpAcceptor::kDefaultMaxDfaMem};
  constexpr size_t kThreads = 8;
  constexpr size_t kRounds = 8;

  std::mt19937 rng{1286};
  std::vector<std::string> keys;
  keys.reserve(2000);
  for (size_t i = 0; i != 2000; ++i) {
    std::string key(1 + rng() % 24, 'a');
    for (auto& c : key) {
      c = "abex"[rng() % 4];
    }
    keys.emplace_back(std::move(key));
  }

  std::vector<uint8_t> expected;
  expected.reserve(keys.size());
  {
    const auto first = FromPerl(kPatterns[0]);
    const auto second = FromPerl(kPatterns[1]);
    const auto third = FromPerl(kPatterns[2]);
    for (const auto& key : keys) {
      expected.push_back(Accepts(first, key) && Accepts(second, key) &&
                         Accepts(third, key));
    }
  }
  ASSERT_NE(0, std::count(expected.begin(), expected.end(), 1));

  const auto walk = [](const irs::RegexpConjunction& a, std::string_view key) {
    auto state = a.Start();
    for (const auto c : key) {
      if (irs::RegexpConjunction::Unknown(state)) {
        return a.Matches(ToBytesView(key));
      }
      uint32_t lo = 1;
      uint32_t hi = 0;
      a.LiveRange(state, lo, hi);
      state = a.Step(state, static_cast<irs::byte_type>(c));
      if (!irs::RegexpConjunction::Alive(state)) {
        return false;
      }
    }
    if (irs::RegexpConjunction::Unknown(state)) {
      return a.Matches(ToBytesView(key));
    }
    irs::byte_type payload{};
    return a.Accept(state, payload);
  };

  for (const auto budget : kBudgets) {
    SCOPED_TRACE(testing::Message("budget: ") << budget);
    for (size_t round = 0; round != kRounds; ++round) {
      std::vector<std::shared_ptr<const irs::RegexpAcceptor>> parts;
      for (const auto pattern : kPatterns) {
        parts.emplace_back(std::make_shared<const irs::RegexpAcceptor>(
          ToBytesView(pattern), irs::RegexpSyntax::Perl,
          irs::RegexpAcceptor::kDefaultMaxMem, budget));
        ASSERT_TRUE(parts.back()->ok());
      }
      const irs::RegexpConjunction shared{parts, budget};

      std::latch start{kThreads};
      std::vector<std::vector<uint8_t>> actual(
        kThreads, std::vector<uint8_t>(keys.size()));
      std::vector<std::thread> workers;
      workers.reserve(kThreads);
      for (size_t t = 0; t != kThreads; ++t) {
        workers.emplace_back([&, t] {
          start.arrive_and_wait();
          for (size_t i = 0; i != keys.size(); ++i) {
            const size_t k = (i + t * 131) % keys.size();
            actual[t][k] = t % 2 == 0 ? shared.Matches(ToBytesView(keys[k]))
                                      : walk(shared, keys[k]);
          }
        });
      }
      for (auto& worker : workers) {
        worker.join();
      }
      for (size_t t = 0; t != kThreads; ++t) {
        ASSERT_EQ(expected, actual[t]) << "thread " << t;
      }
    }
  }
}

TEST_F(RegexpUtilsTest, repeated_group_across_alternatives) {
  const auto a = FromPerl("(?:ab){2}|ac");
  EXPECT_TRUE(Accepts(a, "abab"));
  EXPECT_TRUE(Accepts(a, "ac"));
  EXPECT_FALSE(Accepts(a, "abb"));
  const auto b = FromPerl("(?:abc){2}x|abd");
  EXPECT_TRUE(Accepts(b, "abcabcx"));
  EXPECT_TRUE(Accepts(b, "abd"));
  EXPECT_FALSE(Accepts(b, "abccx"));
}

TEST_F(RegexpUtilsTest, generated_alternation_matches_re2) {
  std::mt19937 rng{1268};
  constexpr std::string_view kSyllables[]{"ac", "ce", "ss", "in", "ter",
                                          "st", "at", "e",  "o",  "s"};
  const auto word = [&] {
    std::string w;
    for (size_t n = 1 + rng() % 3; n != 0; --n) {
      w += kSyllables[rng() % std::size(kSyllables)];
    }
    return w;
  };
  std::vector<std::string> names;
  for (size_t i = 0; i != 300; ++i) {
    auto name = word();
    if (rng() % 3 == 0) {
      name += " " + word();
    }
    names.push_back(std::move(name));
  }
  constexpr std::string_view kShapes[]{"", ".?", ".{0,3}", "s?"};
  std::string pattern = "(?i)";
  std::vector<std::string> terms;
  for (size_t i = 0; i != names.size(); ++i) {
    const auto& name = names[i];
    const auto shape = kShapes[rng() % std::size(kShapes)];
    pattern += (i == 0 ? "^(the\\s+)?" : "|^(the\\s+)?") + name +
               std::string{shape} + "\\b.*";
    for (const std::string_view suffix :
         {"", " inc", "x", "s", "-y", ".com", "\xc3\xb3x"}) {
      terms.push_back(name + std::string{suffix});
      terms.push_back("The " + name + std::string{suffix});
    }
    terms.push_back(name.substr(0, name.size() / 2));
  }
  RE2::Options options;
  options.set_max_mem(int64_t{256} << 20);
  const RE2 oracle{pattern, options};
  ASSERT_TRUE(oracle.ok());
  const auto a = FromPerl(pattern);
  ASSERT_TRUE(a.ok());
  size_t hits = 0;
  for (const auto& term : terms) {
    const bool expected = RE2::FullMatch(term, oracle);
    hits += expected;
    EXPECT_EQ(expected, Accepts(a, term)) << term;
  }
  EXPECT_NE(0, hits);
  EXPECT_NE(terms.size(), hits);
}

TEST_F(RegexpUtilsTest, required_infix) {
  const auto infix = [](std::string_view pattern) {
    const auto a = FromPerl(pattern);
    EXPECT_TRUE(a.RequiredSuffixes().empty()) << pattern;
    return std::string{irs::ViewCast<char>(a.RequiredInfix())};
  };
  EXPECT_EQ("abcd", infix(".*abcd.*"));
  EXPECT_EQ("cde", infix(".*ab.*cde.*"));
  EXPECT_EQ("def", infix("abc.*def.*"));
  EXPECT_EQ("", infix("[0-9a-f]{7}c-.*"));
  EXPECT_EQ("", infix("(?i).*abcd.*"));
  EXPECT_EQ("", infix(".*abcd.*|.*efgh.*"));
  EXPECT_EQ("", infix("bur.*"));
  EXPECT_TRUE(FromPerl(".*tion").RequiredInfix().empty());
  const irs::RegexpAcceptor wildcard{irs::RegexpAcceptor::WildcardTag{},
                                     ToBytesView("%ab_c%")};
  EXPECT_EQ("ab", std::string{irs::ViewCast<char>(wildcard.RequiredInfix())});
}

TEST_F(RegexpUtilsTest, required_infix_matches_like_the_automaton) {
  std::mt19937 rng{4038};
  std::vector<std::string> keys{""};
  for (size_t i = 0; i != 4000; ++i) {
    std::string key(1 + rng() % 40, 'a');
    for (auto& c : key) {
      c = "abc"[rng() % 3];
    }
    keys.emplace_back(std::move(key));
  }
  const auto check = [&](const irs::RegexpAcceptor& a, bool by_literal) {
    ASSERT_TRUE(a.ok());
    ASSERT_FALSE(a.RequiredInfix().empty());
    ASSERT_EQ(by_literal, a.MatchesByLiteral());
    size_t matched = 0;
    for (const auto& key : keys) {
      auto state = a.Start();
      for (const auto c : key) {
        state = a.Step(state, static_cast<irs::byte_type>(c));
      }
      ASSERT_FALSE(irs::RegexpAcceptor::Unknown(state));
      irs::byte_type payload{};
      const bool expected =
        irs::RegexpAcceptor::Alive(state) && a.Accept(state, payload);
      matched += expected;
      EXPECT_EQ(expected, Accepts(a, key)) << key;
    }
    EXPECT_NE(0, matched);
    EXPECT_NE(keys.size(), matched);
  };
  for (const auto* pattern : {"%b%", "%abca%", "%abcabcab%"}) {
    SCOPED_TRACE(pattern);
    check({irs::RegexpAcceptor::WildcardTag{}, ToBytesView(pattern)}, true);
  }
  for (const auto* pattern : {"%ab_c%", "a%bca%", "%abc%cb%", "%ab%c_"}) {
    SCOPED_TRACE(pattern);
    check({irs::RegexpAcceptor::WildcardTag{}, ToBytesView(pattern)}, false);
  }
  for (const auto* pattern : {".*abca.*", "a.*bc[ab]+.*", ".+cab(a|b).*"}) {
    SCOPED_TRACE(pattern);
    check(FromPerl(pattern), false);
  }
}

TEST_F(RegexpUtilsTest, required_suffix) {
  const auto suffix = [](const irs::RegexpAcceptor& a) {
    std::vector<std::string> suffixes;
    for (const auto& s : a.RequiredSuffixes()) {
      suffixes.emplace_back(irs::ViewCast<char>(irs::bytes_view{s}));
    }
    std::sort(suffixes.begin(), suffixes.end());
    std::string joined;
    for (const auto& s : suffixes) {
      joined += joined.empty() ? "" : "|";
      joined += s;
    }
    return joined;
  };
  EXPECT_EQ("\xD0\xBE\xD1\x81\xD1\x82\xD1\x8C",
            suffix(FromPerl(".*\xD0\xBE\xD1\x81\xD1\x82\xD1\x8C")));
  EXPECT_EQ("tion", suffix(FromPerl(".*tion$")));
  EXPECT_EQ("ing", suffix(FromPerl("x.+ing")));
  EXPECT_EQ("ab", suffix(FromPerl(".*[a]b")));
  EXPECT_EQ("", suffix(FromPerl(".{0,3}tion")));
  EXPECT_EQ("", suffix(FromPerl("(?i).*tion")));
  EXPECT_EQ("ment|tion", suffix(FromPerl(".*tion|.*ment")));
  EXPECT_EQ("abx|cdx", suffix(FromPerl(".*(ab|cd)x")));
  EXPECT_EQ("c", suffix(FromPerl(".*(a|b.*)c")));
  EXPECT_EQ("tion", suffix(FromPerl(".*tion|.*ation")));
  EXPECT_EQ("", suffix(FromPerl(".*tion|.*")));
  EXPECT_EQ("", suffix(FromPerl("bur.*")));
  const auto alternation = FromPerl("bur.*|.*tion|ment");
  EXPECT_EQ("tion", suffix(alternation));
  ASSERT_EQ(2, alternation.ExemptKeys().size());
  EXPECT_EQ("bur", irs::ViewCast<char>(
                     irs::bytes_view{alternation.ExemptKeys()[0].key}));
  EXPECT_TRUE(alternation.ExemptKeys()[0].prefix);
  EXPECT_EQ("ment", irs::ViewCast<char>(
                      irs::bytes_view{alternation.ExemptKeys()[1].key}));
  EXPECT_FALSE(alternation.ExemptKeys()[1].prefix);
  EXPECT_TRUE(FromPerl("bur.*|ment").ExemptKeys().empty());
  const auto wildcard = [&](std::string_view pattern) {
    return suffix(irs::RegexpAcceptor{irs::RegexpAcceptor::WildcardTag{},
                                      ToBytesView(pattern)});
  };
  EXPECT_EQ("tion", wildcard("%tion"));
  EXPECT_EQ("n", wildcard("b%r%n"));
  EXPECT_EQ("%x", wildcard("%\\%x"));
  EXPECT_EQ("", wildcard("b_rden"));
  EXPECT_EQ("", wildcard("bur%"));

  using Part = irs::RegexpAcceptor::Part;
  using Kind = irs::RegexpAcceptor::PartKind;
  const Part mixed[] = {
    {Kind::Prefix, ToBytesView("auto")},
    {Kind::Wildcard, ToBytesView("%ska")},
    {Kind::Term, ToBytesView("zeta")},
    {Kind::Perl, ToBytesView(".*(ing|ed)")},
  };
  const irs::RegexpAcceptor fused{mixed};
  EXPECT_EQ("ed|ing|ska", suffix(fused));
  ASSERT_EQ(2, fused.ExemptKeys().size());
  EXPECT_EQ("auto",
            irs::ViewCast<char>(irs::bytes_view{fused.ExemptKeys()[0].key}));
  EXPECT_TRUE(fused.ExemptKeys()[0].prefix);
  EXPECT_EQ("zeta",
            irs::ViewCast<char>(irs::bytes_view{fused.ExemptKeys()[1].key}));
  EXPECT_FALSE(fused.ExemptKeys()[1].prefix);

  const Part covered[] = {
    {Kind::Term, ToBytesView("zeta")},   {Kind::Term, ToBytesView("autobus")},
    {Kind::Prefix, ToBytesView("auto")}, {Kind::Term, ToBytesView("au")},
    {Kind::Prefix, ToBytesView("zeta")}, {Kind::Wildcard, ToBytesView("%ska")},
  };
  const irs::RegexpAcceptor normalized{covered};
  ASSERT_EQ(3, normalized.ExemptKeys().size());
  EXPECT_EQ(
    "au", irs::ViewCast<char>(irs::bytes_view{normalized.ExemptKeys()[0].key}));
  EXPECT_FALSE(normalized.ExemptKeys()[0].prefix);
  EXPECT_EQ("auto", irs::ViewCast<char>(
                      irs::bytes_view{normalized.ExemptKeys()[1].key}));
  EXPECT_TRUE(normalized.ExemptKeys()[1].prefix);
  EXPECT_EQ("zeta", irs::ViewCast<char>(
                      irs::bytes_view{normalized.ExemptKeys()[2].key}));
  EXPECT_TRUE(normalized.ExemptKeys()[2].prefix);

  const Part open[] = {
    {Kind::Prefix, ToBytesView("auto")},
    {Kind::Wildcard, ToBytesView("%ska")},
    {Kind::Wildcard, ToBytesView("%ab%")},
  };
  const irs::RegexpAcceptor unconstrained{open};
  EXPECT_EQ("", suffix(unconstrained));
  EXPECT_TRUE(unconstrained.ExemptKeys().empty());
}

TEST_F(RegexpUtilsTest, part_without_suffix_is_exempt_by_its_literal_head) {
  using Part = irs::RegexpAcceptor::Part;
  using Kind = irs::RegexpAcceptor::PartKind;
  struct Case {
    std::string_view pattern;
    Kind kind;
    std::string_view key;
    bool prefix;
  };
  constexpr Case kCases[]{
    {"bur.*", Kind::Perl, "bur", true},
    {"bur.*", Kind::PosixEre, "bur", true},
    {"bur.*", Kind::PerlBytes, "bur", true},
    {"bur.*", Kind::PosixEreBytes, "bur", true},
    {"bur(?s).*", Kind::Perl, "bur", true},
    {"bur(?s).*", Kind::PerlBytes, "bur", true},
    {"bur.*?", Kind::Perl, "bur", true},
    {"bur.+", Kind::Perl, "bur", true},
    {"bur[0-9]*", Kind::Perl, "bur", true},
    {"bur[^x]*", Kind::Perl, "bur", true},
    {"b[u]r[0-9]?", Kind::Perl, "bur", true},
    {"a\\.b.*", Kind::Perl, "a.b", true},
    {"^bur.*", Kind::Perl, "bur", true},
    {"(?:^bur)(?s:.*)", Kind::Perl, "bur", true},
    {"[b]ur.*", Kind::Perl, "bur", true},
    {"\xC3\xA9t.*", Kind::Perl, "\xC3\xA9t", true},
    {"\xE9t.*", Kind::PerlBytes, "\xE9t", true},
    {"bur_%", Kind::Wildcard, "bur", true},
    {"bur_%", Kind::WildcardBytes, "bur", true},
    {"(bur).*", Kind::Perl, "bur", true},
    {"(bur|bus).*", Kind::Perl, "bu", true},
    {"bur", Kind::Perl, "bur", false},
    {"^bur$", Kind::Perl, "bur", false},
    {"b[u]r", Kind::PosixEre, "bur", false},
    {"", Kind::Perl, "", false},
    {".*", Kind::Perl, "", false},
    {"^.*", Kind::Perl, "", false},
    {"(?i)bur.*", Kind::Perl, "", false},
    {"[ab]ur.*", Kind::Perl, "", false},
  };
  for (const auto& c : kCases) {
    SCOPED_TRACE(testing::Message("Pattern: '")
                 << c.pattern << "', kind " << static_cast<int>(c.kind));
    const Part parts[]{
      {c.kind, ToBytesView(c.pattern)},
      {Kind::Wildcard, ToBytesView("%tion")},
    };
    const irs::RegexpAcceptor acceptor{parts};
    ASSERT_TRUE(acceptor.ok());
    if (c.key.empty()) {
      EXPECT_TRUE(acceptor.ExemptKeys().empty());
      EXPECT_TRUE(acceptor.RequiredSuffixes().empty());
      continue;
    }
    ASSERT_EQ(1, acceptor.RequiredSuffixes().size());
    EXPECT_EQ("tion", irs::ViewCast<char>(
                        irs::bytes_view{acceptor.RequiredSuffixes()[0]}));
    ASSERT_EQ(1, acceptor.ExemptKeys().size());
    EXPECT_EQ(c.key, irs::ViewCast<char>(
                       irs::bytes_view{acceptor.ExemptKeys()[0].key}));
    EXPECT_EQ(c.prefix, acceptor.ExemptKeys()[0].prefix);
  }

  const Part suffixed[]{
    {Kind::Perl, ToBytesView("bur.*ing")},
    {Kind::Wildcard, ToBytesView("%tion")},
  };
  const irs::RegexpAcceptor by_suffix{suffixed};
  EXPECT_EQ(2, by_suffix.RequiredSuffixes().size());
  EXPECT_TRUE(by_suffix.ExemptKeys().empty());

  const Part alternation[]{
    {Kind::Perl, ToBytesView("bur.*|x")},
    {Kind::Wildcard, ToBytesView("%tion")},
  };
  const irs::RegexpAcceptor by_branch{alternation};
  ASSERT_EQ(2, by_branch.ExemptKeys().size());
  EXPECT_EQ(
    "bur", irs::ViewCast<char>(irs::bytes_view{by_branch.ExemptKeys()[0].key}));
  EXPECT_TRUE(by_branch.ExemptKeys()[0].prefix);
  EXPECT_EQ(
    "x", irs::ViewCast<char>(irs::bytes_view{by_branch.ExemptKeys()[1].key}));
  EXPECT_FALSE(by_branch.ExemptKeys()[1].prefix);
}

TEST_F(RegexpUtilsTest, required_bytes) {
  const auto bytes = [](const irs::ByteSet& set) {
    std::string out;
    for (uint32_t b = 0; b != 256; ++b) {
      if (set.Contains(static_cast<irs::byte_type>(b))) {
        out.push_back(static_cast<char>(b));
      }
    }
    return out;
  };
  const auto perl = [&](std::string_view pattern) {
    return bytes(FromPerl(pattern).Bytes().required);
  };
  const auto wildcard = [&](std::string_view pattern) {
    return bytes(irs::RegexpAcceptor{irs::RegexpAcceptor::WildcardTag{},
                                     ToBytesView(pattern)}
                   .Bytes()
                   .required);
  };
  EXPECT_EQ("inot", wildcard("%tion"));
  EXPECT_EQ("inot", wildcard("%tion%"));
  EXPECT_EQ("abr", wildcard("b_r%a%"));
  EXPECT_EQ("", wildcard("%"));
  EXPECT_EQ("abc", perl("(ab)+c"));
  EXPECT_EQ("", perl("a|b"));
  EXPECT_EQ("a", perl("ab|ac"));
  EXPECT_EQ("y", perl("x{0,2}y"));
  EXPECT_EQ("xy", perl("x{1,2}y"));
  EXPECT_EQ("y", perl("x*y?y"));
  EXPECT_EQ("qz", perl("[q]z"));
  EXPECT_EQ("", perl("[ab]"));
  EXPECT_EQ("", perl("(?i)ab"));
  EXPECT_EQ("1", perl("(?i)a1"));
  EXPECT_EQ("", perl(".*"));
  EXPECT_EQ("\xB0\xB4\xD0", perl("\xD0\xB4\xD0\xB0"));

  using Part = irs::RegexpAcceptor::Part;
  using Kind = irs::RegexpAcceptor::PartKind;
  const Part parts[] = {
    {Kind::Prefix, ToBytesView("auto")},
    {Kind::Wildcard, ToBytesView("%ska")},
    {Kind::Term, ToBytesView("zeta")},
  };
  EXPECT_EQ("a", bytes(irs::RegexpAcceptor{parts}.Bytes().required));

  const std::shared_ptr<const irs::RegexpAcceptor> patterns[]{
    std::make_shared<const irs::RegexpAcceptor>(ToBytesView("a.*")),
    std::make_shared<const irs::RegexpAcceptor>(ToBytesView(".*b")),
  };
  EXPECT_EQ("ab", bytes(irs::RegexpConjunction{patterns}.Bytes().required));

  const auto description = irs::MakeParametricDescription(1, false);
  const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character> fuzzy{
    description, ToBytesView("x"), ToBytesView("aabc")};
  EXPECT_EQ("ax", bytes(fuzzy.Bytes().required));
  EXPECT_EQ("abx",
            bytes(irs::FuzzyConjunctionOf<
                    irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>{
              std::span{patterns}.last(1),
              std::make_shared<
                const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
                description, ToBytesView("x"), ToBytesView("aabc"))}
                    .Bytes()
                    .required));
  const auto inner = std::make_shared<
    const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
    description, ToBytesView("x"), ToBytesView("aabc"));
  EXPECT_EQ(
    "ax",
    bytes(irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>{inner}
            .Bytes()
            .required));
  EXPECT_EQ(
    "abx",
    bytes(irs::FuzzyConjunctionOf<
            irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>>{
      std::span{patterns}.last(1),
      std::make_shared<
        const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character>>(
        inner)}
            .Bytes()
            .required));
}

TEST_F(RegexpUtilsTest, required_bytes_hold_in_every_match) {
  constexpr std::string_view kAlphabet = "abxy01";
  std::vector<std::string> terms{""};
  for (size_t from = 0; terms.back().size() != 5;) {
    const size_t to = terms.size();
    for (size_t i = from; i != to; ++i) {
      for (const char c : kAlphabet) {
        terms.push_back(terms[i] + c);
      }
    }
    from = to;
  }
  for (const std::string_view pattern :
       {"(ab|ba)+x?", "a(b|x)y*", "(a|b)(a|b)0", "x{2,}|xa", "[ab]1+y",
        ".*a.*b.*", "(xy)*1", "a?b?x", "(?i)AB1", "(a1|1a)(y|y0)"}) {
    const auto a = FromPerl(pattern);
    ASSERT_TRUE(a.ok()) << pattern;
    const auto& required = a.Bytes().required;
    size_t hits = 0;
    for (const auto& term : terms) {
      if (!Accepts(a, term)) {
        continue;
      }
      ++hits;
      irs::ByteSet seen;
      irs::AddBytes(seen, ToBytesView(term));
      for (size_t i = 0; i != seen.words.size(); ++i) {
        EXPECT_EQ(required.words[i], required.words[i] & seen.words[i])
          << pattern << " " << term;
      }
    }
    EXPECT_NE(0, hits) << pattern;
  }

  const auto description = irs::MakeParametricDescription(1, false);
  const irs::BasicLevenshteinPrefixAcceptor<irs::TextUnit::Character> prefix{
    std::make_shared<
      const irs::BasicLevenshteinAcceptor<irs::TextUnit::Character>>(
      description, ToBytesView("x"), ToBytesView("aab1"))};
  const auto& required = prefix.Bytes().required;
  ASSERT_TRUE(required.Contains('a'));
  ASSERT_TRUE(required.Contains('x'));
  size_t hits = 0;
  for (const auto& term : terms) {
    if (!prefix.Matches(ToBytesView(term))) {
      continue;
    }
    ++hits;
    irs::ByteSet seen;
    irs::AddBytes(seen, ToBytesView(term));
    for (size_t i = 0; i != seen.words.size(); ++i) {
      EXPECT_EQ(required.words[i], required.words[i] & seen.words[i]) << term;
    }
  }
  EXPECT_NE(0, hits);
}

TEST_F(RegexpUtilsTest, dead_bytes) {
  struct Dead {
    std::string ascii;
    uint32_t high = 0;
    bool operator==(const Dead&) const = default;
  };
  const auto dead = [](const irs::ByteSet& set) {
    Dead out;
    for (uint32_t b = 0; b != 256; ++b) {
      if (set.Contains(static_cast<irs::byte_type>(b))) {
        if (b < 0x80) {
          out.ascii.push_back(static_cast<char>(b));
        } else {
          ++out.high;
        }
      }
    }
    return out;
  };
  const auto ascii_but = [](std::string_view kept) {
    std::string out;
    for (uint32_t b = 0; b != 0x80; ++b) {
      if (!kept.contains(static_cast<char>(b))) {
        out.push_back(static_cast<char>(b));
      }
    }
    return out;
  };
  constexpr uint32_t kLeads = 0xF4 - 0xC2 + 1;
  const auto perl = [&](std::string_view pattern) {
    return dead(FromPerl(pattern).Bytes().dead);
  };
  const auto wildcard = [&](std::string_view pattern) {
    return dead(irs::RegexpAcceptor{irs::RegexpAcceptor::WildcardTag{},
                                    ToBytesView(pattern)}
                  .Bytes()
                  .dead);
  };
  const auto bytes = [&](std::string_view pattern) {
    const irs::RegexpAcceptor::Part parts[]{
      {irs::RegexpAcceptor::PartKind::WildcardBytes, ToBytesView(pattern)}};
    return dead(irs::RegexpAcceptor{parts}.Bytes().dead);
  };
  EXPECT_EQ(Dead{}, wildcard("%tion"));
  EXPECT_EQ(Dead{}, wildcard("%nnec%"));
  EXPECT_EQ(Dead{}, wildcard("%a_b%"));
  EXPECT_EQ(Dead{}, wildcard("%tion_"));
  EXPECT_EQ(Dead{}, wildcard("%"));
  EXPECT_EQ((Dead{ascii_but(""), kLeads}), wildcard("conn%"));
  EXPECT_EQ(Dead{}, perl("(?s).*tion"));
  EXPECT_EQ(Dead{}, perl("(?s).*(card|visa).*"));
  EXPECT_EQ(Dead{"\n"}, perl(".*tion"));
  EXPECT_EQ((Dead{ascii_but("abcdefghijklmnopqrstuvwxyz"), kLeads}),
            perl("[a-z]+ms"));
  EXPECT_EQ((Dead{ascii_but(""), kLeads}), perl("c.che"));
  EXPECT_EQ(Dead{}, bytes("%tion"));
  EXPECT_EQ((Dead{ascii_but(""), 128}), bytes("ab%"));

  const auto conjunction = [&](std::string_view l, std::string_view r) {
    const std::shared_ptr<const irs::RegexpAcceptor> patterns[]{
      std::make_shared<const irs::RegexpAcceptor>(ToBytesView(l)),
      std::make_shared<const irs::RegexpAcceptor>(ToBytesView(r)),
    };
    return dead(irs::RegexpConjunction{patterns}.Bytes().dead);
  };
  EXPECT_EQ(Dead{}, conjunction("(?s).*a.*", "(?s).*b"));
  EXPECT_EQ(Dead{"\n"}, conjunction(".*a.*", "(?s).*b"));
  EXPECT_EQ((Dead{ascii_but("b"), kLeads}),
            conjunction("(?s).*a.*", "(?s)b.*"));
}

TEST_F(RegexpUtilsTest, an_automaton_dies_only_on_its_dead_bytes) {
  constexpr std::string_view kAlphabet[]{"a", "b", "x", "0", "\n", "\xD0\xB4"};
  std::vector<std::string> terms{""};
  for (size_t from = 0, length = 0; length != 5; ++length) {
    const size_t to = terms.size();
    for (size_t i = from; i != to; ++i) {
      for (const auto c : kAlphabet) {
        terms.push_back(absl::StrCat(terms[i], c));
      }
    }
    from = to;
  }
  for (const std::string_view pattern :
       {".*a.*", "(?s).*ab", "a.*", "(a|b)+0", ".*x?\xD0\xB4", "[^0]*",
        "(?s)(x\xD0\xB4)*.*", "^a|b$", "a\\b.*", "(?s).*\\bx", "[a-z]+0"}) {
    const auto a = FromPerl(pattern);
    ASSERT_TRUE(a.ok()) << pattern;
    const auto& dead = a.Bytes().dead;
    for (const auto& term : terms) {
      auto state = a.Start();
      for (const char c : term) {
        const auto b = static_cast<irs::byte_type>(c);
        const auto next = a.Step(state, b);
        if (!irs::RegexpAcceptor::Alive(next)) {
          EXPECT_TRUE(dead.Contains(b)) << pattern << " " << term;
          break;
        }
        state = next;
      }
    }
  }
}

TEST_F(RegexpUtilsTest, finite_language) {
  const auto literals = [](std::string_view pattern) {
    const auto a = FromPerl(pattern);
    EXPECT_TRUE(a.Finite()) << pattern;
    std::vector<std::string> out;
    for (const auto& literal : a.Literals()) {
      out.emplace_back(irs::ViewCast<char>(irs::bytes_view{literal}));
    }
    return out;
  };
  using Terms = std::vector<std::string>;
  EXPECT_EQ((Terms{"x", "y", "zz"}), literals("x|y|zz"));
  EXPECT_EQ((Terms{"gray", "grey"}), literals("gr[ae]y"));
  EXPECT_EQ((Terms{"abd", "acd", "ad"}), literals("a(b|c)?d"));
  EXPECT_EQ((Terms{"aa", "aaa"}), literals("a{2,3}"));
  EXPECT_EQ((Terms{"abab", "ac"}), literals("(?:ab){2}|ac"));
  EXPECT_EQ((Terms{"b", "\xD1\x8F"}), literals("b|\xD1\x8F|b"));
  EXPECT_EQ((Terms{""}), literals(""));
  for (std::string_view pattern :
       {"a.*", "(?i)ab", "^ab", "ab$", "a\\bb", "[a-z]{3}", "x+"}) {
    EXPECT_FALSE(FromPerl(pattern).Finite()) << pattern;
  }
  EXPECT_FALSE(
    irs::RegexpAcceptor(irs::RegexpAcceptor::WildcardTag{}, ToBytesView("ab|c"))
      .Finite());
}
