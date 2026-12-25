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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <iresearch/markdown/markdown_utils.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "connector/functions/markdown_render.h"
#include "docs/builder/docs_data.h"
#include "docs/docs_index_data.h"
#include "docs/docs_search.h"
#include "iresearch/utils/utf8_utils.hpp"

namespace sdb::docs {
namespace {

class DocsIndex : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    if (GetDocsIndex().empty()) {
      GTEST_SKIP() << "build carries no embedded documentation index";
    }
  }

  static duckdb::DatabaseInstance& Db() { return irs::Runtime::Get().Db(); }
};

TEST_F(DocsIndex, FindsExactPath) {
  const auto doc =
    FindByPath(Db(), "search/inverted-index.md#Index_types_and_CREATE_INDEX");
  ASSERT_TRUE(doc.has_value());
  EXPECT_EQ(doc->title, "Index types and CREATE INDEX");
  EXPECT_FALSE(doc->content.empty());
}

TEST_F(DocsIndex, PromotesPageToItsTitleRow) {
  const auto doc = FindByPath(Db(), "search/inverted-index.md");
  ASSERT_TRUE(doc.has_value());
  EXPECT_EQ(doc->path, "search/inverted-index.md#Index_types_and_CREATE_INDEX");
}

TEST_F(DocsIndex, UnknownPathIsEmpty) {
  EXPECT_FALSE(FindByPath(Db(), "no/such/page.md").has_value());
  EXPECT_FALSE(FindByPath(Db(), "").has_value());
}

TEST_F(DocsIndex, SignatureLookupFindsEveryOverload) {
  const auto hits = Lookup(Db(), "strptime");
  ASSERT_EQ(hits.size(), 2U);
  for (const auto& doc : hits) {
    EXPECT_TRUE(absl::StartsWithIgnoreCase(doc.title, "strptime("));
  }
}

TEST_F(DocsIndex, TitleWordPrefixFindsSuffixedHeadings) {
  const auto hits = Lookup(Db(), "date_part");
  ASSERT_FALSE(hits.empty());
}

TEST_F(DocsIndex, LookupIsCaseInsensitive) {
  EXPECT_FALSE(Lookup(Db(), "BM25").empty());
  EXPECT_FALSE(Lookup(Db(), "bm25").empty());
}

TEST_F(DocsIndex, UnknownNameHasNoHits) {
  EXPECT_TRUE(Lookup(Db(), "to_tsvector").empty());
}

TEST_F(DocsIndex, ListPrefixPagesOnlySkipsSections) {
  const auto pages =
    ListPrefix(Db(), "reference/sql/functions/search/", /*pages_only=*/true);
  const auto all =
    ListPrefix(Db(), "reference/sql/functions/search/", /*pages_only=*/false);
  EXPECT_LT(pages.size(), all.size());
  for (const auto& doc : pages) {
    EXPECT_LE(HeadingDepth(doc.path), 1U);
  }
}

TEST_F(DocsIndex, ListPrefixIsSortedAndScoped) {
  const auto hits = ListPrefix(Db(), "search/", /*pages_only=*/false);
  ASSERT_FALSE(hits.empty());
  EXPECT_TRUE(absl::c_is_sorted(
    hits, [](const Entry& l, const Entry& r) { return l.path < r.path; }));
  for (const auto& doc : hits) {
    EXPECT_TRUE(doc.path.starts_with("search/"));
  }
}

TEST_F(DocsIndex, ChildrenAreImmediateSectionsOnly) {
  const auto children = Children(
    Db(), "reference/sql/functions/search/scoring.md#Relevance_Scoring");
  ASSERT_FALSE(children.empty());
  for (const auto& doc : children) {
    EXPECT_EQ(HeadingDepth(doc.path), 2U);
  }
}

TEST_F(DocsIndex, CompletesSectionsAndPagePaths) {
  const auto sections = CompletePath(Db(), "reso", 40);
  ASSERT_FALSE(sections.empty());
  EXPECT_EQ(sections.front(), "resources");

  const auto pages = CompletePath(Db(), "reference/sql/functions/sea", 40);
  ASSERT_FALSE(pages.empty());
  for (const auto& page : pages) {
    EXPECT_TRUE(page.starts_with("reference/sql/functions/sea"));
    EXPECT_EQ(page.find('#'), std::string::npos);
  }
}

TEST_F(DocsIndex, CompletionRespectsItsLimit) {
  EXPECT_LE(CompletePath(Db(), "sql/", 5).size(), 5U);
}

TEST_F(DocsIndex, SearchRanksAndRespectsItsLimit) {
  std::string error;
  const auto hits = Search(Db(), "inverted index", 5, {}, error);
  EXPECT_TRUE(error.empty()) << error;
  ASSERT_FALSE(hits.empty());
  EXPECT_LE(hits.size(), 5U);
}

TEST_F(DocsIndex, SearchRejectsExclusion) {
  std::string error;
  const auto hits = Search(Db(), "+fox -red", 5, {}, error);
  EXPECT_TRUE(hits.empty());
  EXPECT_NE(error.find("exclusion"), std::string::npos) << error;
}

TEST_F(DocsIndex, SearchFallsBackToWordsWhenLuceneDoesNotParse) {
  for (const auto* query :
       {"@@ operator", "SELECT * FROM t WHERE body @@ 'fox'", "title:(fox"}) {
    std::string error;
    EXPECT_FALSE(Search(Db(), query, 5, {}, error).empty()) << query;
    EXPECT_TRUE(error.empty()) << query << ": " << error;
  }
}

TEST_F(DocsIndex, SearchReadsQuestionsAndPastedText) {
  std::string error;
  const auto pasted =
    Search(Db(), "Only one scorer function is allowed per inverted index", 5,
           {}, error);
  ASSERT_FALSE(pasted.empty());
  EXPECT_TRUE(pasted.front().path.starts_with(
    "reference/sql/functions/search/scoring.md"))
    << pasted.front().path;
  const auto question =
    Search(Db(), "how do I create an inverted index?", 3, {}, error);
  EXPECT_TRUE(absl::c_any_of(question, [](const Entry& entry) {
    return entry.path.starts_with("search/");
  }));
  EXPECT_TRUE(error.empty()) << error;
}

TEST_F(DocsIndex, SearchPutsTheNamedObjectFirst) {
  const auto objects = FindObjects(Db(), "date_trunc", {});
  ASSERT_FALSE(objects.empty());
  std::string error;
  const auto hits = Search(Db(), "date_trunc", 5, {}, error);
  ASSERT_FALSE(hits.empty());
  EXPECT_EQ(hits.front().path, objects.front().path);
}

TEST_F(DocsIndex, SearchFindsSymbolsAndSplitIdentifiers) {
  std::string error;
  const auto symbol = Search(Db(), "@@", 5, Content::Include, error);
  ASSERT_FALSE(symbol.empty());
  EXPECT_TRUE(symbol.front().content.contains("@@"));
  EXPECT_FALSE(Search(Db(), "max_threads", 5, {}, error).empty());
  EXPECT_TRUE(error.empty()) << error;
}

TEST_F(DocsIndex, SearchMatchesSymbolsInTextNotInMarkup) {
  std::string error;
  const auto hits = Search(Db(), "##", 5, Content::Include, error);
  ASSERT_FALSE(hits.empty());
  EXPECT_TRUE(absl::c_all_of(hits, [](const Entry& entry) {
    return entry.title.contains("##") ||
           duckdb::markdown_utils::MarkdownToText(entry.content).contains("##");
  }));
  EXPECT_TRUE(error.empty()) << error;
}

TEST_F(DocsIndex, SearchMatchesWordForms) {
  std::string error;
  const auto hits = Search(Db(), "how do I highlight matches", 3, {}, error);
  EXPECT_TRUE(absl::c_any_of(hits, [](const Entry& entry) {
    return entry.path.contains("highlighting.md");
  }));
}

TEST_F(DocsIndex, SearchKeepsAPossessiveWhole) {
  std::string error;
  const auto hits = Search(Db(), "map's", 50, Content::Include, error);
  ASSERT_FALSE(hits.empty());
  for (const auto& hit : hits) {
    EXPECT_TRUE(absl::StrContainsIgnoreCase(
      absl::StrCat(hit.title, " ", hit.breadcrumb, " ",
                   duckdb::markdown_utils::MarkdownToText(hit.content)),
      "map's"))
      << hit.path;
  }
  EXPECT_TRUE(error.empty()) << error;
}

TEST_F(DocsIndex, CallSyntaxNamesTheObject) {
  EXPECT_EQ(CallName("date_trunc(ts, 'day')"), "date_trunc");
  EXPECT_EQ(CallName("BM25("), "BM25");
  EXPECT_EQ(CallName("Calendar date (year)"), "Calendar date (year)");
  EXPECT_FALSE(FindObjects(Db(), "date_trunc()", {}).empty());
}

TEST_F(DocsIndex, ResolveLinkFollowsPagesAnchorsAndRelativeLinks) {
  const auto path = [](std::optional<Entry> entry) {
    return entry ? entry->path : std::string{};
  };
  EXPECT_EQ(
    path(ResolveLink(Db(), "reference/sql/functions/search/scoring.md")),
    "reference/sql/functions/search/scoring.md#Relevance_Scoring");
  const auto fuzzy = path(ResolveLink(
    Db(), "reference/sql/functions/search/full-text.md#ts_levenshtein"));
  EXPECT_TRUE(
    fuzzy.starts_with("reference/sql/functions/search/full-text.md#"));
  EXPECT_TRUE(fuzzy.contains("ts_levenshtein(")) << fuzzy;
  const auto settings = path(
    ResolveLink(Db(), "search/visibility-and-maintenance.md#session-settings"));
  EXPECT_TRUE(settings.ends_with("#Session_settings")) << settings;
  EXPECT_EQ(
    path(ResolveLink(
      Db(), "../../../../search/visibility-and-maintenance.md#session-settings",
      "reference/sql/functions/search/full-text.md#Full")),
    settings);
  EXPECT_EQ(path(ResolveLink(Db(), "./full-text.md#ts_levenshtein")), fuzzy);
  EXPECT_EQ(path(ResolveLink(Db(), "#session-settings",
                             "search/visibility-and-maintenance.md")),
            settings);
  EXPECT_FALSE(ResolveLink(Db(), "#session-settings").has_value());
  EXPECT_FALSE(ResolveLink(Db(), "no/such/page.md").has_value());
}

TEST_F(DocsIndex, ResolveLinkOpensSiteUrlsAndPathsWithoutExtension) {
  const auto path = [](std::optional<Entry> entry) {
    return entry ? entry->path : std::string{};
  };
  EXPECT_EQ(
    SiteRoute("https://serenedb.com/docs/sql/indexes/?tab=1#index-types"),
    "sql/indexes#index-types");
  EXPECT_EQ(SiteRoute("https://www.serenedb.com/docs"), "");
  EXPECT_EQ(SiteRoute("https://duckdb.org/docs/sql"),
            "https://duckdb.org/docs/sql");
  EXPECT_EQ(SiteRoute("search/inverted-index.md"), "search/inverted-index.md");
  EXPECT_EQ(path(ResolveLink(Db(), "https://serenedb.com/docs/sql/indexes/")),
            "search/inverted-index.md#Index_types_and_CREATE_INDEX");
  EXPECT_EQ(
    path(
      ResolveLink(Db(), "https://serenedb.com/docs/sql/indexes#index-types")),
    "search/inverted-index.md#Index_types_and_CREATE_INDEX#Index_Types");
  EXPECT_EQ(path(ResolveLink(
              Db(), "https://serenedb.com/docs/sql/functions/search/scoring")),
            "reference/sql/functions/search/scoring.md#Relevance_Scoring");
  EXPECT_EQ(path(ResolveLink(Db(), "https://serenedb.com/docs/sql/data_types")),
            "reference/sql/types/index.md#SQL_data_types_and_literals");
  EXPECT_EQ(path(ResolveLink(Db(), "sql/functions/search/scoring")),
            "reference/sql/functions/search/scoring.md#Relevance_Scoring");
  EXPECT_EQ(path(ResolveLink(Db(), "scoring.md")),
            "reference/sql/functions/search/scoring.md#Relevance_Scoring");
  EXPECT_FALSE(
    ResolveLink(Db(), "https://duckdb.org/docs/sql/indexes").has_value());
}

TEST_F(DocsIndex, ResolveLinkOpensMovedPagesAtTheirCurrentPath) {
  const auto path = [](std::optional<Entry> entry) {
    return entry ? entry->path : std::string{};
  };
  EXPECT_EQ(path(ResolveLink(
              Db(), "https://serenedb.com/docs/clients/langchain-serenedb")),
            "integrations/langchain/index.md");
  EXPECT_EQ(path(ResolveLink(Db(), "clients/langchain-serenedb/index.md")),
            "integrations/langchain/index.md");
  EXPECT_EQ(path(ResolveLink(
              Db(),
              "clients/langchain-serenedb/filtering.md#Metadata_Filtering#"
              "Filter_structure")),
            "integrations/langchain/filtering.md#Metadata_Filtering#Filter_"
            "structure");
  EXPECT_EQ(path(ResolveLink(
              Db(), "clients/langchain-serenedb/filtering#filter-structure")),
            "integrations/langchain/filtering.md#Metadata_Filtering#Filter_"
            "structure");
  EXPECT_EQ(
    path(ResolveLink(
      Db(),
      "https://serenedb.com/docs/clients/elasticsearch-api#authentication")),
    "integrations/elasticsearch-api.md#Elasticsearch_API#Authentication");
  EXPECT_EQ(path(ResolveLink(Db(), "clients/serene-docs-search.mdx")),
            "integrations/serene-docs-search.mdx#Serene_Docs_Search");
  EXPECT_FALSE(ResolveLink(Db(), "index.md").has_value());
  EXPECT_FALSE(ResolveLink(Db(), "clients/no-such-page").has_value());
  EXPECT_FALSE(GetRedirects().empty());
  for (const auto& redirect : GetRedirects()) {
    EXPECT_TRUE(FindByPath(Db(), redirect.to).has_value()) << redirect.to;
  }
}

TEST_F(DocsIndex, CandidatesSurviveATypo) {
  for (const auto* typo : {"tsvecto", "vacum", "hnws"}) {
    EXPECT_FALSE(Candidates(Db(), typo, 10).empty()) << typo;
  }
}

TEST_F(DocsIndex, NamesAreNotQuerySyntax) {
  EXPECT_FALSE(Candidates(Db(), "AND", 10).empty());
}

TEST_F(DocsIndex, ObjectsResolveByAlias) {
  const auto objects = FindObjects(Db(), "int8", {});
  EXPECT_TRUE(absl::c_any_of(objects, [](const Object& object) {
    return object.kind == "type" && object.name == "BIGINT";
  }));
}

TEST_F(DocsIndex, ObjectKindNarrowsTheLookup) {
  const auto types = FindObjects(Db(), "UUID", "type");
  ASSERT_FALSE(types.empty());
  EXPECT_TRUE(absl::c_all_of(
    types, [](const Object& object) { return object.kind == "type"; }));
  EXPECT_TRUE(FindObjects(Db(), "date_trunc", "type").empty());
}

TEST_F(DocsIndex, CompletesObjectNamesAndAliases) {
  const auto names = CompleteName(Db(), "date_tr", {}, 40);
  EXPECT_EQ(absl::c_count(names, "date_trunc"), 1);
  for (const auto& name : names) {
    EXPECT_TRUE(absl::StartsWithIgnoreCase(name, "date_tr")) << name;
  }
  EXPECT_TRUE(std::ranges::is_sorted(names, {}, [](const std::string& name) {
    return absl::AsciiStrToLower(name);
  }));
  EXPECT_TRUE(
    absl::c_linear_search(CompleteName(Db(), "int8", {}, 40), "INT8"));
}

TEST_F(DocsIndex, EmbeddedIndexCompressesItsText) {
  if (GetDocs().empty()) {
    GTEST_SKIP() << "build carries no documentation corpus";
  }
  size_t text = 0;
  for (const auto& doc : GetDocs()) {
    text += doc.content.size();
  }
  const auto files = GetDocsIndex();
  const auto columns = absl::c_find_if(
    files, [](const IndexFile& file) { return file.name.ends_with(".col"); });
  ASSERT_NE(columns, files.end());
  EXPECT_LT(columns->bytes.size() * 2, text);
}

TEST_F(DocsIndex, LayoutMustNameTheTermsOfEveryIndexedColumn) {
  const auto files = GetDocsIndex();
  const auto embedded = absl::c_find_if(
    files, [](const IndexFile& file) { return file.name == kLayoutFile; });
  ASSERT_NE(embedded, files.end());
  std::vector<std::string> lines = absl::StrSplit(
    std::string_view{reinterpret_cast<const char*>(embedded->bytes.data()),
                     embedded->bytes.size()},
    '\n');
  for (auto& line : lines) {
    if (line.starts_with("title ")) {
      line = line.substr(0, line.rfind(' '));
    }
  }
  auto layout = absl::StrJoin(lines, "\n");
  const IndexFile file{
    .name = kLayoutFile,
    .bytes = {reinterpret_cast<std::uint8_t*>(layout.data()), layout.size()}};
  try {
    CheckLayout({&file, 1});
    FAIL() << "a layout without the title terms was accepted";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string_view{e.what()}.find("names no terms for 'title'"),
              std::string_view::npos)
      << e.what();
  }
}

TEST_F(DocsIndex, NameCompletionHonoursKindAndLimit) {
  EXPECT_EQ(CompleteName(Db(), "", "setting", 5).size(), 5U);
  EXPECT_TRUE(CompleteName(Db(), "date_tr", "type", 40).empty());
}

TEST_F(DocsIndex, ObjectsComeBackWhole) {
  const auto types = FindObjects(Db(), "BIGINT", "type");
  ASSERT_EQ(types.size(), 1U);
  EXPECT_EQ(types[0].signature, "BIGINT");
  EXPECT_FALSE(types[0].summary.empty());
  EXPECT_TRUE(types[0].aliases.contains("INT8"));
  EXPECT_EQ(types[0].page, "reference/sql/types/index.md");
  EXPECT_TRUE(types[0].path.starts_with(types[0].page));
  EXPECT_TRUE(types[0].category.empty());

  const auto functions = FindObjects(Db(), "abs", "function");
  ASSERT_FALSE(functions.empty());
  EXPECT_EQ(functions[0].category, "numeric");
  EXPECT_FALSE(functions[0].breadcrumb.empty());
}

TEST_F(DocsIndex, ObjectsListInCatalogOrder) {
  const auto all = Objects(Db());
  ASSERT_FALSE(all.empty());
  EXPECT_TRUE(std::ranges::is_sorted(all, {}, [](const Object& object) {
    return std::tie(object.kind, object.name, object.signature, object.path);
  }));
  const auto types = Objects(Db(), "Type");
  ASSERT_FALSE(types.empty());
  EXPECT_EQ(static_cast<size_t>(absl::c_count_if(
              all, [](const Object& object) { return object.kind == "type"; })),
            types.size());
}

TEST(DocsPaths, HeadingDepthCountsUnescapedHashes) {
  EXPECT_EQ(HeadingDepth("page.md"), 0U);
  EXPECT_EQ(HeadingDepth("page.md#Title"), 1U);
  EXPECT_EQ(HeadingDepth("page.md#Title#Section"), 2U);
  EXPECT_EQ(HeadingDepth("page.md#A\\#B"), 1U);
}

TEST(DocsRender, ResolvesRelativeDocLinks) {
  const auto out = connector::RenderMarkdown(
    "see [dp](../../sql/functions/datepart.md)", 0, /*color=*/false,
    "sql/functions/timestamp.md#Timestamp_Functions");
  EXPECT_NE(out.find("sql/functions/datepart.md"), std::string::npos) << out;
}

TEST(DocsRender, ResolvesLinksFromSectionsWithSlashes) {
  const auto out = connector::RenderMarkdown(
    "see [arr](../../sql/data_types/array.md)", 0, /*color=*/false,
    "sql/data_types/index.md#Data_Types#Nested_/_Composite_Types");
  EXPECT_NE(out.find("(sql/data_types/array.md)"), std::string::npos) << out;
}

TEST(DocsRender, RejectsNonDocLinks) {
  const auto out =
    connector::RenderMarkdown("see [x](https://example.com/x)", 0,
                              /*color=*/false, "sql/functions/timestamp.md");
  EXPECT_EQ(out.find("example.com"), std::string::npos) << out;
}

TEST(DocsRender, PlainModeEmitsNoEscapes) {
  const auto out = connector::RenderMarkdown(
    "# Heading\n\ntext with `code`\n\n```sql\nSELECT 1;\n```\n", 80, false, {});
  EXPECT_NE(out.find("# Heading"), std::string::npos);
  EXPECT_EQ(out.find('\x1b'), std::string::npos);
}

TEST(DocsRender, ColorModeHighlightsSql) {
  const auto out =
    connector::RenderMarkdown("```sql\nSELECT 1;\n```\n", 80, true, {});
  EXPECT_NE(out.find('\x1b'), std::string::npos);
}

TEST(DocsRender, AdjacentSpansKeepSourceSpacing) {
  const auto out =
    connector::RenderMarkdown("a `code`, then **bold**.", 80, false, {});
  EXPECT_NE(out.find("a code, then bold."), std::string::npos);
}

TEST(DocsRender, WrapsToWidthAndZeroMeansNoWrap) {
  std::string paragraph;
  for (int i = 0; i < 40; ++i) {
    paragraph += "alpha beta gamma ";
  }
  const auto wrapped = connector::RenderMarkdown(paragraph, 40, false, {});
  for (size_t begin = 0; begin < wrapped.size();) {
    const auto end = std::min(wrapped.find('\n', begin), wrapped.size());
    EXPECT_LE(end - begin, 40U);
    begin = end + 1;
  }
  const auto unwrapped = connector::RenderMarkdown(paragraph, 0, false, {});
  EXPECT_EQ(std::ranges::count(unwrapped, '\n'), 1);
}

TEST(DocsRender, EscapedTextKeepsBlankLinesAndPunctuation) {
  EXPECT_EQ(connector::RenderMarkdown(
              connector::EscapeMarkdown("*not* markdown\n\nsee `.docs` [x]"), 8,
              false, {}),
            "*not*\nmarkdown\n\nsee\n`.docs`\n[x]\n");
  EXPECT_EQ(connector::RenderMarkdown(connector::EscapeMarkdown("one line"), 0,
                                      false, {}),
            "one line\n");
}

TEST(DocsRender, HardBreaksEndTheLine) {
  EXPECT_EQ(connector::RenderMarkdown("one\\\ntwo three", 80, false, {}),
            "one\ntwo three\n");
  EXPECT_EQ(connector::RenderMarkdown("one\\\ntwo", 0, false, {}),
            "one\ntwo\n");
  EXPECT_EQ(
    connector::RenderMarkdown("12. title\\\n    `.docs x`", 80, false, {}),
    "12. title\n    .docs x\n");
}

TEST(DocsRender, AbsoluteLinksRewritesRelativeLinksOutsideCode) {
  EXPECT_EQ(
    connector::AbsoluteLinks("see [x](./a.md#b), [y](#c) and "
                             "[z](https://e.com)\n```\n[k](./k.md)\n```",
                             "dir/page.md#Title"),
    "see [x](dir/a.md#b), [y](dir/page.md#c) and "
    "[z](https://e.com)\n```\n[k](./k.md)\n```");
}

TEST(DocsRender, AbsoluteLinksKeepsALinkTitle) {
  EXPECT_EQ(connector::AbsoluteLinks(
              "[t](#d \"#e\") then [u](./u.md#f \"#g\") and [v](#h)",
              "dir/page.md#Title"),
            "[t](dir/page.md#d \"#e\") then [u](dir/u.md#f \"#g\") and "
            "[v](dir/page.md#h)");
}

TEST(DocsRender, PunctuationStaysWithAnOverflowingCodeSpan) {
  EXPECT_EQ(connector::RenderMarkdown("say `aa bb cc dd`. next", 10, false, {}),
            "say aa bb cc dd.\nnext\n");
}

TEST(DocsRender, DeepNestingRendersFlat) {
  const auto quotes = connector::RenderMarkdown(
    std::string(200000, '>') + " deep", 80, false, {});
  EXPECT_NE(quotes.find("deep"), std::string::npos);
  const auto emphasis = connector::RenderMarkdown(
    std::string(100000, '*') + "deep" + std::string(100000, '*'), 80, false,
    {});
  EXPECT_NE(emphasis.find("deep"), std::string::npos);
}

TEST(DocsRender, ShallowNestingKeepsItsLayout) {
  const auto out = connector::RenderMarkdown(
    "> - one\n>   - **two [x](./x.md)**\n", 80, false, "a/b.md");
  EXPECT_NE(out.find(">   - two x (a/x.md)"), std::string::npos) << out;
}

TEST(DocsRender, LinkLabelPrecedesItsResolvedTarget) {
  const auto out = connector::RenderMarkdown(
    "see [`serenedb shell`](./serened-shell.md#x) now", 80, false,
    "clients/serened-psql.md");
  EXPECT_NE(out.find("see serenedb shell (clients/serened-shell.md) now"),
            std::string::npos);
}

TEST(DocsRender, NumbersLinksAndCollectsTheirTargets) {
  connector::MarkdownLinks links{.site = "https://example.org/docs/",
                                 .first = 3};
  const auto out = connector::RenderMarkdown(
    "see [psql](./serened-psql.md#options), [indexes](../sql/indexes/index.md),"
    " [psql again](./serened-psql.md#options) and [web](https://duckdb.org)",
    0, false, "clients/serened-shell.md", &links);
  EXPECT_NE(out.find("psql [3]"), std::string::npos) << out;
  EXPECT_NE(out.find("indexes [4]"), std::string::npos) << out;
  EXPECT_NE(out.find("psql again [3]"), std::string::npos) << out;
  EXPECT_NE(out.find("web [5]"), std::string::npos) << out;
  ASSERT_EQ(links.links.size(), 3U);
  EXPECT_EQ(links.links[0].label, "psql");
  EXPECT_EQ(links.links[0].page, "clients/serened-psql.md");
  EXPECT_EQ(links.links[0].anchor, "options");
  EXPECT_EQ(links.links[0].url,
            "https://example.org/docs/clients/serened-psql#options");
  EXPECT_EQ(links.links[1].url, "https://example.org/docs/sql/indexes");
  EXPECT_TRUE(links.links[2].page.empty());
  EXPECT_EQ(links.links[2].url, "https://duckdb.org");
}

TEST(DocsRender, ALinkTitleNamesTheAnchorOnTheSite) {
  connector::MarkdownLinks links{.site = "https://example.org/docs/"};
  const auto out = connector::RenderMarkdown(
    "[and](#Functions#a_\\&\\&_b \"#a--b-and\") and [or](./ops.md#a--b-or "
    "\"or\")",
    0, false, "sql/full-text.md#Functions", &links);
  EXPECT_NE(out.find("and [1] and or [2]"), std::string::npos) << out;
  ASSERT_EQ(links.links.size(), 2U);
  EXPECT_EQ(links.links[0].page, "sql/full-text.md");
  EXPECT_EQ(links.links[0].anchor, "Functions#a_&&_b");
  EXPECT_EQ(links.links[0].url,
            "https://example.org/docs/sql/full-text#a--b-and");
  EXPECT_EQ(links.links[1].page, "sql/ops.md");
  EXPECT_EQ(links.links[1].url, "https://example.org/docs/sql/ops#a--b-or");
}

TEST(DocsRender, ColorModeMakesLinksHyperlinks) {
  connector::MarkdownLinks links{.site = "https://example.org/docs/"};
  const auto out = connector::RenderMarkdown("see [web](https://duckdb.org)", 0,
                                             true, "a.md", &links);
  EXPECT_NE(out.find("\x1b]8;;https://duckdb.org\x1b\\"), std::string::npos);
  EXPECT_NE(out.find("\x1b]8;;\x1b\\"), std::string::npos);
  const auto plain = connector::RenderMarkdown("see [web](https://duckdb.org)",
                                               0, false, "a.md", &links);
  EXPECT_EQ(plain.find('\x1b'), std::string::npos);
}

TEST(DocsRender, TableCellsWrapInsteadOfTruncating) {
  const auto out = connector::RenderMarkdown(
    "| Function | Description |\n"
    "| --- | --- |\n"
    "| approx_count_distinct(x) | Calculates the approximate count of distinct "
    "elements using HyperLogLog. |\n",
    60, false, {});
  EXPECT_EQ(out.find("\xE2\x80\xA6"), std::string::npos);
  EXPECT_NE(out.find("approx_count_distinct(x)"), std::string::npos);
  EXPECT_NE(out.find("HyperLogLog."), std::string::npos);
}

std::string StripAnsi(std::string_view text) {
  std::string out;
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] == '\x1b' && i + 1 < text.size() && text[i + 1] == '[') {
      i += 2;
      while (i < text.size() && (text[i] < '@' || text[i] > '~')) {
        ++i;
      }
      continue;
    }
    if (text[i] == '\x1b' && i + 1 < text.size() && text[i + 1] == ']') {
      const auto end = text.find("\x1b\\", i + 2);
      i = end == std::string_view::npos ? text.size() : end + 1;
      continue;
    }
    out.push_back(text[i]);
  }
  return out;
}

TEST(DocsRender, HyperlinksKeepTableBordersAligned) {
  connector::MarkdownLinks links{.site = "https://example.org/docs/"};
  const auto out = connector::RenderMarkdown(
    "| Function | Description |\n"
    "| --- | --- |\n"
    "| [today()](./date.md#today) | Current date. |\n"
    "| now() | Same as [DuckDB](https://duckdb.org/docs/). |\n",
    80, true, "sql/functions/index.md", &links);
  EXPECT_NE(out.find("\x1b]8;;https://duckdb.org/docs/\x1b\\"),
            std::string::npos);
  std::vector<size_t> widths;
  for (const std::string_view line :
       absl::StrSplit(out, '\n', absl::SkipEmpty())) {
    widths.push_back(StripAnsi(line).size());
  }
  ASSERT_GT(widths.size(), 3U) << out;
  EXPECT_TRUE(absl::c_all_of(
    widths, [&](size_t width) { return width == widths.front(); }))
    << StripAnsi(out);
}

TEST(DocsRender, ColorTableBordersAlign) {
  const auto out = connector::RenderMarkdown(
    "| Function | Description |\n"
    "| --- | --- |\n"
    "| `date_add(`*`date`*`, `*`interval`*`)` | Add the `interval` to the "
    "date. |\n"
    "| [today()](#today) | Current date. |\n",
    80, true, {});
  std::vector<size_t> widths;
  for (const std::string_view line :
       absl::StrSplit(out, '\n', absl::SkipEmpty())) {
    widths.push_back(StripAnsi(line).size());
  }
  ASSERT_GT(widths.size(), 3U) << out;
  EXPECT_TRUE(absl::c_all_of(
    widths, [&](size_t width) { return width == widths.front(); }))
    << StripAnsi(out);
}

TEST(DocsRender, GluedPunctuationWrapsWithItsWord) {
  const auto out = connector::RenderMarkdown("aaaa `bbbbb`.", 10, false, {});
  EXPECT_NE(out.find("bbbbb."), std::string::npos) << out;
}

size_t InvalidUtf8At(std::string_view text) {
  const auto valid =
    irs::utf8_utils::ValidPrefixLength(text.data(), text.size());
  return valid == text.size() ? std::string_view::npos : valid;
}

void ExpectValidUtf8(std::string_view out, std::string_view path, bool color) {
  const auto bad = InvalidUtf8At(out);
  EXPECT_EQ(bad, std::string_view::npos)
    << path << " color=" << color << " at byte " << bad << ": ["
    << absl::CHexEscape(out.substr(bad > 40 ? bad - 40 : 0, 60)) << "]";
}

auto Pages() {
  return GetDocs() | std::views::filter([](const auto& doc) {
           return HeadingDepth(doc.path) <= 1;
         });
}

TEST(DocsRender, EveryEmbeddedPageRendersCleanly) {
  constexpr size_t kWidth = 100;
  for (const auto& doc : Pages()) {
    const auto out =
      connector::RenderMarkdown(doc.content, kWidth, false, doc.path);
    EXPECT_EQ(out.find('\x1b'), std::string::npos) << doc.path;
    if (!doc.content.empty()) {
      EXPECT_FALSE(out.empty()) << doc.path;
    }
    ExpectValidUtf8(out, doc.path, false);
    for (size_t begin = 0; begin < out.size();) {
      const auto end = std::min(out.find('\n', begin), out.size());
      const std::string_view line{out.data() + begin, end - begin};
      begin = end + 1;
      EXPECT_FALSE(line.starts_with(":::")) << doc.path << "\n" << line;
      const bool ascii_table =
        (line.starts_with("|") || line.starts_with("+")) &&
        absl::c_all_of(
          line, [](char c) { return static_cast<unsigned char>(c) < 0x80; });
      if (ascii_table) {
        EXPECT_LE(line.size(), kWidth) << doc.path << "\n" << line;
      }
    }
  }
}

TEST(DocsRender, EveryPageRendersValidUtf8InColor) {
  for (const auto& doc : Pages()) {
    ExpectValidUtf8(connector::RenderMarkdown(doc.content, 80, true, doc.path),
                    doc.path, true);
  }
}

}  // namespace
}  // namespace sdb::docs
