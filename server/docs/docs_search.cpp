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

#include "docs/docs_search.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/detail/lazy_bitset.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <limits>
#include <markdown_utils.hpp>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <tuple>
#include <utility>

#include "connector/functions/markdown_render.h"
#include "docs/docs_index_data.h"
#include "search/store_version.h"

namespace sdb::docs {
namespace {

constexpr std::string_view kIndexKey = "sdb_docs_index";
constexpr std::string_view kEllipsis = "\xE2\x80\xA6";
constexpr std::string_view kSpaces = " \t\n\v\f\r";

struct Column {
  irs::field_id stored = irs::field_limits::invalid();
  irs::field_id terms = irs::field_limits::invalid();
};

struct Layout {
  Column path;
  Column title;
  Column breadcrumb;
  Column content;
  Column content_text;

  std::array<irs::field_id, 3> Text() const noexcept {
    return {title.terms, breadcrumb.terms, content_text.terms};
  }
};

constexpr std::array<std::string_view, 9> kObjectColumns{
  "kind", "name", "signature", "summary",   "aliases",
  "path", "page", "category",  "breadcrumb"};

struct ObjectLayout {
  std::array<irs::field_id, kObjectColumns.size()> stored;
  irs::field_id names = irs::field_limits::invalid();
  irs::field_id kind = irs::field_limits::invalid();
};

class LayoutColumns {
 public:
  explicit LayoutColumns(std::span<const IndexFile> files) {
    const auto file = absl::c_find_if(
      files, [](const IndexFile& file) { return file.name == kLayoutFile; });
    if (file == files.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("the documentation index carries no ", kLayoutFile));
    }
    const std::string_view text{
      reinterpret_cast<const char*>(file->bytes.data()), file->bytes.size()};
    for (const std::string_view line :
         absl::StrSplit(text, '\n', absl::SkipEmpty())) {
      const std::vector<std::string_view> parts = absl::StrSplit(line, ' ');
      Column column;
      if (parts.size() < 2 || parts.size() > 3 ||
          (parts[1] != "-" && !absl::SimpleAtoi(parts[1], &column.stored)) ||
          (parts.size() == 3 && !absl::SimpleAtoi(parts[2], &column.terms))) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("malformed ", kLayoutFile, " line: ", line));
      }
      _columns.emplace(parts[0], column);
    }
  }

  irs::field_id Stored(std::string_view name) const {
    const auto id = Find(name).stored;
    if (!irs::field_limits::valid(id)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG(kLayoutFile, " names no column '", name, "'"));
    }
    return id;
  }

  irs::field_id Terms(std::string_view name) const {
    const auto id = Find(name).terms;
    if (!irs::field_limits::valid(id)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG(kLayoutFile, " names no terms for '", name, "'"));
    }
    return id;
  }

 private:
  Column Find(std::string_view name) const {
    const auto it = _columns.find(name);
    return it == _columns.end() ? Column{} : it->second;
  }

  irs::containers::FlatHashMap<std::string_view, Column> _columns;
};

Layout ReadLayout(std::span<const IndexFile> files) {
  const LayoutColumns columns{files};
  const auto both = [&](std::string_view name) {
    return Column{.stored = columns.Stored(name), .terms = columns.Terms(name)};
  };
  return {.path = both("path"),
          .title = both("title"),
          .breadcrumb = both("breadcrumb"),
          .content = {.stored = columns.Stored("content")},
          .content_text = {.terms = columns.Terms("content_text")}};
}

ObjectLayout ReadObjectLayout(std::span<const IndexFile> files) {
  const LayoutColumns columns{files};
  ObjectLayout layout;
  absl::c_transform(
    kObjectColumns, layout.stored.begin(),
    [&](std::string_view name) { return columns.Stored(name); });
  layout.names = columns.Terms("names");
  layout.kind = columns.Terms("kind");
  return layout;
}

std::vector<std::string_view> Aliases(std::string_view aliases) {
  std::vector<std::string_view> names;
  for (std::string_view alias : absl::StrSplit(aliases, ',')) {
    alias = absl::StripAsciiWhitespace(alias);
    if (!alias.empty()) {
      names.push_back(alias);
    }
  }
  return names;
}

bool OfKind(const Object& object, std::string_view kind) {
  return kind.empty() || absl::EqualsIgnoreCase(object.kind, kind);
}

void LoadIndex(duckdb::DatabaseInstance& db, duckdb::MemoryFileSystem& fs,
               std::span<const IndexFile> files,
               search::StoreVersion& version) {
  const auto root = absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "docs");
  for (const auto& file : files) {
    fs.AddFile(absl::StrCat(root, "/", file.name), file.bytes.data(),
               file.bytes.size());
  }
  const auto segments = absl::c_find_if(
    files, [](const IndexFile& file) { return file.name == kSegmentsFile; });
  if (segments == files.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("the documentation index carries no ", kSegmentsFile));
  }
  const auto directory = std::make_shared<const irs::SegmentDirectory>(
    db, fs, root, nullptr, std::make_shared<irs::HnswBases>(), /*pack=*/false);
  for (auto& segment : irs::OpenSegmentList(
         directory, {reinterpret_cast<const char*>(segments->bytes.data()),
                     segments->bytes.size()})) {
    version.entries.push_back(std::make_shared<const search::StoreEntry>(
      search::StoreEntry{.segment = std::move(segment)}));
  }
  version.SealView();
}

class EmbeddedIndex {
 public:
  EmbeddedIndex(duckdb::DatabaseInstance& db,
                std::span<const IndexFile> files) {
    LoadIndex(db, _fs, files, _version);
  }

  const search::StoreVersion& Version() const noexcept { return _version; }

 private:
  duckdb::MemoryFileSystem _fs;
  search::StoreVersion _version;
};

class DocsIndex final : public duckdb::ObjectCacheEntry {
 public:
  explicit DocsIndex(duckdb::DatabaseInstance& db)
    : _layout{ReadLayout(GetDocsIndex())},
      _object_layout{ReadObjectLayout(GetObjectsIndex())},
      _docs{db, GetDocsIndex()},
      _objects{db, GetObjectsIndex()} {}

  static std::string ObjectType() { return std::string{kIndexKey}; }
  std::string GetObjectType() final { return ObjectType(); }
  duckdb::optional_idx GetEstimatedCacheMemory() const final { return {}; }

  const search::StoreVersion& Docs() const noexcept { return _docs.Version(); }
  const Layout& Fields() const noexcept { return _layout; }
  const search::StoreVersion& Objects() const noexcept {
    return _objects.Version();
  }
  const ObjectLayout& ObjectFields() const noexcept { return _object_layout; }

 private:
  Layout _layout;
  ObjectLayout _object_layout;
  EmbeddedIndex _docs;
  EmbeddedIndex _objects;
};

irs::analysis::Tokenizer::ptr DocsTokenizer() {
  return irs::analysis::TextTokenizer::Make({});
}

duckdb::shared_ptr<DocsIndex> AcquireIndex(duckdb::DatabaseInstance& db) {
  if (GetDocsIndex().empty()) {
    return nullptr;
  }
  return db.GetObjectCache().GetOrCreate<DocsIndex>(kIndexKey, db);
}

template<typename Result, typename Body>
Result WithIndex(duckdb::DatabaseInstance& db, Result none, Body&& body) {
  const auto index = AcquireIndex(db);
  if (!index) {
    return none;
  }
  return body(*index);
}

irs::Filter::ptr Term(irs::field_id field, irs::DictRef dict,
                      std::string_view term) {
  auto filter = std::make_unique<irs::ByTerm>();
  *filter->mutable_field_id() = field;
  *filter->mutable_dict() = dict;
  filter->mutable_options()->term = irs::ViewCast<irs::byte_type>(term);
  return filter;
}

irs::Filter::ptr Prefix(irs::field_id field, irs::DictRef dict,
                        std::string_view prefix) {
  auto filter = std::make_unique<irs::ByPrefix>();
  *filter->mutable_field_id() = field;
  *filter->mutable_dict() = dict;
  filter->mutable_options()->term = irs::ViewCast<irs::byte_type>(prefix);
  return filter;
}

irs::Filter::ptr PathTerm(const Layout& layout, std::string_view path) {
  return Term(layout.path.terms, irs::StringLayout::kStrings, path);
}

irs::Filter::ptr PathPrefix(const Layout& layout, std::string_view prefix) {
  return Prefix(layout.path.terms, irs::StringLayout::kStrings, prefix);
}

using BlobReader = irs::ColumnReader::BlobPointReader;

const irs::ColumnReader& StoredColumn(const irs::SegmentView& segment,
                                      irs::field_id id) {
  const auto* column = segment.Column(id);
  if (!column) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("the documentation index has no stored column ", id));
  }
  return *column;
}

class BlobScanner {
 public:
  BlobScanner(const irs::SegmentColumns& store, const irs::ColumnReader& column,
              irs::TrackedAllocator<> alloc)
    : _ctx{store, alloc}, _column{&column}, _state{column.InitScan(_ctx)} {}

  irs::bytes_view FetchDoc(irs::doc_id_t doc) {
    const auto row = static_cast<uint64_t>(doc) - irs::doc_limits::min();
    if (row != _row) {
      if (const auto cursor = _column->GatherCursor(_state); row > cursor) {
        _column->Skip(_state, row - cursor);
      }
      duckdb::FlatVector::ValidityMutable(_buf).Reset();
      _column->Scan(_state, _buf, 1);
      _row = row;
    }
    if (duckdb::FlatVector::IsNull(_buf, 0)) {
      return {};
    }
    const auto& value = duckdb::FlatVector::GetData<duckdb::string_t>(_buf)[0];
    return {reinterpret_cast<const irs::byte_type*>(value.GetData()),
            value.GetSize()};
  }

 private:
  irs::ReadContext _ctx;
  const irs::ColumnReader* _column;
  irs::ColumnReader::ScanState _state;
  duckdb::Vector _buf{duckdb::LogicalType::BLOB, 1};
  uint64_t _row = std::numeric_limits<uint64_t>::max();
};

template<typename Reader>
class EntryFetcher {
 public:
  EntryFetcher(const irs::SegmentView& segment, const Layout& layout,
               Content content)
    : _path{segment.Base().Columns(), StoredColumn(segment, layout.path.stored),
            Allocator()},
      _title{segment.Base().Columns(),
             StoredColumn(segment, layout.title.stored), Allocator()},
      _breadcrumb{segment.Base().Columns(),
                  StoredColumn(segment, layout.breadcrumb.stored),
                  Allocator()} {
    if (content == Content::Include) {
      _content.emplace(segment.Base().Columns(),
                       StoredColumn(segment, layout.content.stored),
                       Allocator());
    }
  }

  std::string_view Path(irs::doc_id_t doc) {
    return irs::ViewCast<char>(_path.FetchDoc(doc));
  }

  std::optional<Entry> Fetch(irs::doc_id_t doc, irs::TrackedAllocator<> alloc) {
    const auto path = Path(doc);
    if (path.empty()) {
      return std::nullopt;
    }
    Entry entry{.path = irs::TrackedString{path, alloc},
                .title = Read(_title, doc, alloc),
                .breadcrumb = Read(_breadcrumb, doc, alloc),
                .content = irs::TrackedString{alloc}};
    if (_content) {
      entry.content = Read(*_content, doc, alloc);
    }
    return entry;
  }

 private:
  static irs::TrackedString Read(Reader& reader, irs::doc_id_t doc,
                                 irs::TrackedAllocator<> alloc) {
    return irs::TrackedString{irs::ViewCast<char>(reader.FetchDoc(doc)), alloc};
  }

  irs::TrackedAllocator<> Allocator() noexcept {
    return irs::TrackedAllocator<>{_budget};
  }

  irs::LocalBudget _budget;
  Reader _path;
  Reader _title;
  Reader _breadcrumb;
  std::optional<Reader> _content;
};

using EntryScanner = EntryFetcher<BlobScanner>;

class ObjectFetcher {
 public:
  ObjectFetcher(const irs::SegmentView& segment, const ObjectLayout& layout)
    : _columns(Open(segment, layout, irs::TrackedAllocator<>{_budget},
                    std::make_index_sequence<kObjectColumns.size()>{})) {}

  Object Fetch(irs::doc_id_t doc, irs::TrackedAllocator<> alloc) {
    const auto text = [&](size_t i) {
      return irs::TrackedString{irs::ViewCast<char>(_columns[i].FetchDoc(doc)),
                                alloc};
    };
    return {.kind = text(0),
            .name = text(1),
            .signature = text(2),
            .summary = text(3),
            .aliases = text(4),
            .path = text(5),
            .page = text(6),
            .category = text(7),
            .breadcrumb = text(8)};
  }

 private:
  using Columns = std::array<BlobScanner, kObjectColumns.size()>;

  template<size_t... I>
  static Columns Open(const irs::SegmentView& segment,
                      const ObjectLayout& layout, irs::TrackedAllocator<> alloc,
                      std::index_sequence<I...>) {
    return {BlobScanner{segment.Base().Columns(),
                        StoredColumn(segment, layout.stored[I]), alloc}...};
  }

  irs::LocalBudget _budget;
  Columns _columns;
};

template<typename MakeFetcher, typename Fn>
void ForEachMatchIn(const search::StoreVersion& reader,
                    const irs::Filter& filter, MakeFetcher&& make, Fn&& fn) {
  irs::QueryMemory query_memory;
  irs::PlanMemory plan_memory;
  for (const auto& segment : reader.Segments()) {
    query_memory.Rewind();
    plan_memory.Rewind();
    auto query = filter.PrepareSegment(segment, {.memory = query_memory});
    if (!query || irs::QueryBuilder::IsEmpty(*query)) {
      continue;
    }
    auto node =
      query->PlanFill({.memory = plan_memory}, irs::ScoreMergeType::Noop);
    if (!node) {
      continue;
    }
    const auto docs_count = segment.Docs();
    std::optional<irs::detail::LazyBitset> live;
    if (auto* folded = node->Folded()) {
      live.emplace(std::move(*folded), irs::MakeGenericDocsMask(segment));
    } else {
      live.emplace(plan_memory, std::move(node), docs_count,
                   irs::MakeGenericDocsMask(segment));
    }
    auto fetcher = make(segment);
    for (auto doc = live->Probe(irs::doc_limits::min());
         !irs::doc_limits::eof(doc); doc = live->Probe(doc + 1)) {
      fn(fetcher, doc);
    }
  }
}

template<typename Fn>
void ForEachMatch(const DocsIndex& index, const irs::Filter& filter,
                  Content content, Fn&& fn) {
  ForEachMatchIn(
    index.Docs(), filter,
    [&](const irs::SegmentView& segment) {
      return EntryScanner{segment, index.Fields(), content};
    },
    std::forward<Fn>(fn));
}

irs::TrackedVector<Object> MatchingObjects(const DocsIndex& index,
                                           const irs::Filter& filter,
                                           irs::TrackedAllocator<> alloc) {
  irs::TrackedVector<Object> objects{alloc};
  ForEachMatchIn(
    index.Objects(), filter,
    [&](const irs::SegmentView& segment) {
      return ObjectFetcher{segment, index.ObjectFields()};
    },
    [&](ObjectFetcher& fetcher, irs::doc_id_t doc) {
      objects.push_back(fetcher.Fetch(doc, alloc));
    });
  absl::c_sort(objects, [](const Object& lhs, const Object& rhs) {
    return std::tie(lhs.kind, lhs.name, lhs.signature, lhs.path) <
           std::tie(rhs.kind, rhs.name, rhs.signature, rhs.path);
  });
  return objects;
}

template<typename Keep>
irs::TrackedVector<Entry> CollectMatches(const DocsIndex& index,
                                         const irs::Filter& filter,
                                         Content content,
                                         irs::TrackedAllocator<> alloc,
                                         Keep keep) {
  irs::TrackedVector<Entry> out{alloc};
  ForEachMatch(index, filter, content,
               [&](EntryScanner& fetcher, irs::doc_id_t doc) {
                 if (!keep(fetcher.Path(doc))) {
                   return;
                 }
                 if (auto entry = fetcher.Fetch(doc, alloc)) {
                   out.push_back(std::move(*entry));
                 }
               });
  return out;
}

irs::TrackedVector<Entry> CollectMatches(const DocsIndex& index,
                                         const irs::Filter& filter,
                                         Content content,
                                         irs::TrackedAllocator<> alloc) {
  return CollectMatches(index, filter, content, alloc,
                        [](std::string_view) { return true; });
}

irs::TrackedVector<Entry> SortedByPath(irs::TrackedVector<Entry> hits) {
  absl::c_sort(hits, [](const Entry& lhs, const Entry& rhs) {
    return lhs.path < rhs.path;
  });
  return hits;
}

using Analyzed = irs::TrackedVector<irs::TrackedString>;

Analyzed Analyze(irs::analysis::Tokenizer& tokenizer, std::string_view text,
                 irs::TrackedAllocator<> alloc) {
  irs::ValueAnalyzer analyzer{alloc};
  irs::ValueTokens<> tokens{alloc};
  analyzer.Analyze(tokenizer, duckdb::string_t::Unsafe(text), tokens);
  Analyzed terms{alloc};
  terms.reserve(tokens.terms().size());
  for (const auto& term : tokens.terms()) {
    terms.emplace_back(term.AsView(), alloc);
  }
  return terms;
}

irs::Filter::ptr OptimizeScored(irs::Filter::ptr filter,
                                std::span<const irs::field_id> fields) {
  if (filter) {
    irs::OptimizeContext optimize_ctx;
    optimize_ctx.scored = true;
    optimize_ctx.analyzed_fields.insert(fields.begin(), fields.end());
    irs::Optimize(filter, optimize_ctx);
  }
  return filter;
}

std::string Escaped(std::string_view word) {
  std::string out;
  out.reserve(2 * word.size());
  for (const char c : word) {
    if (absl::ascii_isascii(static_cast<unsigned char>(c))) {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  return out;
}

template<typename Range>
std::string JoinEscaped(const Range& words) {
  return absl::StrJoin(words, " ", [](std::string* out, std::string_view word) {
    out->append(Escaped(word));
  });
}

std::string AnyWord(std::string_view text) {
  return JoinEscaped(
    absl::StrSplit(text, absl::ByAnyChar(kSpaces), absl::SkipEmpty()));
}

std::string Similar(std::string_view name) {
  return absl::StrJoin(
    absl::StrSplit(name, absl::ByAnyChar(kSpaces), absl::SkipEmpty()), " ",
    [](std::string* out, std::string_view word) {
      const auto term = Escaped(word);
      absl::StrAppend(out, term, "* ", term, "~1");
    });
}

class DocsFields final : public irs::ParserContext::FieldProvider {
 public:
  DocsFields(irs::analysis::Tokenizer& tokenizer, const Layout& layout)
    : _tokenizer{&tokenizer}, _layout{&layout} {}

  bool Resolve(std::string_view name,
               irs::ParserContext::Field& out) const final {
    if (name == "path") {
      out = {.id = _layout->path.terms, .tokenizer = &_keyword};
      return true;
    }
    const auto* column = name == "title"        ? &_layout->title
                         : name == "breadcrumb" ? &_layout->breadcrumb
                         : name == "content"    ? &_layout->content_text
                                                : nullptr;
    if (!column) {
      return false;
    }
    out = {.id = column->terms, .tokenizer = _tokenizer};
    return true;
  }

 private:
  irs::analysis::Tokenizer* _tokenizer;
  const Layout* _layout;
  mutable irs::KeywordTokenizer _keyword;
};

constexpr std::string_view kStopwords[] = {
  "a",     "an",   "and",   "are",   "as",    "at",   "be",     "by",   "can",
  "could", "do",   "does",  "for",   "from",  "get",  "how",    "i",    "if",
  "in",    "into", "is",    "it",    "its",   "let",  "make",   "me",   "my",
  "no",    "not",  "of",    "on",    "or",    "our",  "should", "so",   "than",
  "that",  "the",  "their", "then",  "there", "this", "to",     "use",  "using",
  "we",    "what", "when",  "where", "which", "why",  "will",   "with", "would",
  "yes",   "you",  "your"};

constexpr irs::score_t kPhraseBoost = 2;
constexpr irs::score_t kStemBoost = 1;

std::string_view Stem(std::string_view word) {
  constexpr std::string_view kSuffixes[] = {
    "ations", "ation", "ings", "ing", "ions", "ion", "ates",
    "ate",    "ies",   "es",   "ed",  "s",    "e"};
  for (const auto suffix : kSuffixes) {
    if (word.size() >= suffix.size() + 4 && word.ends_with(suffix)) {
      const auto stem = word.substr(0, word.size() - suffix.size());
      const auto last = static_cast<unsigned char>(stem.back());
      return absl::ascii_isalnum(last) || last >= 0x80 ? stem : word;
    }
  }
  return word;
}

bool LooksLikeLucene(std::string_view query) {
  if (query.find_first_of("\"*~^\\") != std::string_view::npos) {
    return true;
  }
  constexpr std::string_view kFieldPrefixes[] = {
    "title:", "breadcrumb:", "content:", "path:"};
  for (const std::string_view word :
       absl::StrSplit(query, absl::ByAnyChar(" \t\n"), absl::SkipEmpty())) {
    if (word == "AND" || word == "OR" || word == "NOT" ||
        word.starts_with('+') ||
        (word.size() > 1 && word.front() == '-' &&
         absl::ascii_isalpha(static_cast<unsigned char>(word[1]))) ||
        absl::c_any_of(kFieldPrefixes, [&](std::string_view prefix) {
          return word.starts_with(prefix);
        })) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<irs::BooleanFilter> Parse(
  std::string_view query, const DocsIndex& index,
  std::span<const irs::field_id> fields) {
  const auto tokenizer = DocsTokenizer();
  const DocsFields provider{*tokenizer, index.Fields()};
  auto root = std::make_unique<irs::BooleanFilter>();
  for (const auto field : fields) {
    auto branch = std::make_unique<irs::BooleanFilter>();
    auto& branch_ref = *branch;
    root->Add(std::move(branch), irs::Occur::Should);

    irs::ParserContext parser_ctx{branch_ref, field,
                                  irs::StringLayout::kStrings, *tokenizer};
    parser_ctx.fields = &provider;
    try {
      if (!irs::ParseQuery(parser_ctx, query)) {
        return nullptr;
      }
    } catch (const std::exception&) {
      return nullptr;
    }
  }
  root->SetMinShouldMatch(1);
  return root;
}

std::string Words(std::string_view text, irs::TrackedAllocator<> alloc) {
  const auto ordered = Analyze(*DocsTokenizer(), text, alloc);
  auto terms = ordered;
  absl::c_sort(terms);
  terms.erase(std::unique(terms.begin(), terms.end()), terms.end());
  auto kept = terms;
  std::erase_if(kept, [](std::string_view word) {
    return word.size() < 2 || absl::c_linear_search(kStopwords, word);
  });
  if (kept.empty()) {
    kept = std::move(terms);
  }
  auto query = JoinEscaped(kept);
  for (const auto& word : kept) {
    if (const auto stem = Stem(word); stem.size() >= 4) {
      absl::StrAppend(&query, " ", Escaped(stem), "*^", kStemBoost);
    }
  }
  if (ordered.size() >= 2) {
    absl::StrAppend(&query, " \"", JoinEscaped(ordered), "\"^", kPhraseBoost);
  }
  return query;
}

irs::Filter::ptr Compile(std::string_view query, const DocsIndex& index,
                         irs::TrackedAllocator<> alloc, std::string& error) {
  const auto fields = index.Fields().Text();
  if (LooksLikeLucene(query)) {
    if (auto root = Parse(query, index, fields)) {
      if (irs::ContainsNegation(*root)) {
        error =
          "exclusion (-term or NOT) is not supported here yet: the "
          "documentation is searched as three separate fields, so an "
          "exclusion would only apply to the field it matched in";
        return nullptr;
      }
      return OptimizeScored(std::move(root), fields);
    }
  }
  return OptimizeScored(Parse(Words(query, alloc), index, fields), fields);
}

irs::TrackedVector<Entry> RunScored(const DocsIndex& index,
                                    const irs::Filter& filter, size_t limit,
                                    Content content,
                                    irs::TrackedAllocator<> alloc) {
  const auto& version = index.Docs();
  const auto reader = version.Segments();
  const auto scorer = irs::BM25::Make({});
  const size_t capacity = std::max<size_t>(version.LiveDocs(), 1);
  irs::TrackedVector<irs::ScoreDoc> hits(capacity, alloc);
  const auto matched = irs::ExecuteTopK(reader, filter, *scorer, capacity,
                                        /*score_prune=*/true, std::span{hits});

  hits.resize(std::min<size_t>(matched, capacity));
  absl::c_sort(hits, [](const irs::ScoreDoc& lhs, const irs::ScoreDoc& rhs) {
    return std::tie(lhs.segment_idx, lhs.doc) <
           std::tie(rhs.segment_idx, rhs.doc);
  });

  std::vector<std::optional<EntryFetcher<BlobReader>>> fetchers(reader.size());
  const auto fetcher = [&](uint32_t segment) -> EntryFetcher<BlobReader>& {
    auto& slot = fetchers[segment];
    if (!slot) {
      slot.emplace(reader[segment], index.Fields(), content);
    }
    return *slot;
  };

  struct Ranked {
    irs::TrackedString path;
    const irs::ScoreDoc* hit;
  };
  irs::TrackedVector<Ranked> ranked{alloc};
  ranked.reserve(hits.size());
  for (const auto& hit : hits) {
    if (const auto path = fetcher(hit.segment_idx).Path(hit.doc);
        !path.empty()) {
      ranked.push_back({.path = irs::TrackedString{path, alloc}, .hit = &hit});
    }
  }
  absl::c_sort(ranked, [](const Ranked& lhs, const Ranked& rhs) {
    return std::tie(rhs.hit->score, lhs.path) <
           std::tie(lhs.hit->score, rhs.path);
  });
  if (ranked.size() > limit) {
    ranked.erase(ranked.begin() + static_cast<std::ptrdiff_t>(limit),
                 ranked.end());
  }

  irs::TrackedVector<Entry> out{alloc};
  out.reserve(ranked.size());
  for (const auto& [path, hit] : ranked) {
    if (auto entry = fetcher(hit->segment_idx).Fetch(hit->doc, alloc)) {
      entry->score = hit->score;
      out.push_back(std::move(*entry));
    }
  }
  return out;
}

std::optional<Entry> ExactPath(const DocsIndex& index, std::string_view path,
                               Content content, irs::TrackedAllocator<> alloc) {
  auto exact =
    CollectMatches(index, *PathTerm(index.Fields(), path), content, alloc,
                   [&](std::string_view found) { return found == path; });
  if (exact.empty()) {
    return std::nullopt;
  }
  return std::move(exact.front());
}

std::optional<Entry> PageEntry(const DocsIndex& index, std::string_view path,
                               Content content, irs::TrackedAllocator<> alloc) {
  if (auto exact = ExactPath(index, path, content, alloc)) {
    return exact;
  }
  const auto page = absl::StrCat(path, "#");
  auto titles = CollectMatches(index, *PathPrefix(index.Fields(), page),
                               content, alloc, [&](std::string_view found) {
                                 return found.find('#', page.size()) ==
                                        std::string_view::npos;
                               });
  if (titles.size() != 1) {
    return std::nullopt;
  }
  return std::move(titles.front());
}

std::string Slug(std::string_view title) {
  std::string slug;
  for (const auto c : title) {
    const auto byte = static_cast<unsigned char>(c);
    if (absl::ascii_isalnum(byte) || c == '-' || c == '_' || byte >= 0x80) {
      slug.push_back(absl::ascii_tolower(byte));
    } else if (c == ' ') {
      slug.push_back('-');
    }
  }
  return slug;
}

std::optional<irs::TrackedString> SectionForAnchor(
  const DocsIndex& index, std::string_view page, std::string_view anchor,
  irs::TrackedAllocator<> alloc) {
  if (anchor.empty()) {
    return std::nullopt;
  }
  const auto wanted = absl::AsciiStrToLower(anchor);
  const auto call = absl::StrCat(wanted, "(");
  std::optional<irs::TrackedString> best;
  int best_rank = 3;
  for (const auto& section : SortedByPath(CollectMatches(
         index, *PathPrefix(index.Fields(), absl::StrCat(page, "#")),
         Content::Omit, alloc))) {
    const auto slug = Slug(section.title);
    const auto title = absl::AsciiStrToLower(section.title);
    const int rank = slug == wanted                               ? 0
                     : title == wanted || title.starts_with(call) ? 1
                     : slug.starts_with(wanted)                   ? 2
                                                                  : 3;
    if (rank < best_rank) {
      best_rank = rank;
      best = section.path;
    }
  }
  return best;
}

std::optional<irs::TrackedString> OnlyPageNamed(const DocsIndex& index,
                                                std::string_view page,
                                                irs::TrackedAllocator<> alloc) {
  const auto file = absl::StrCat("/", page.substr(page.find_last_of('/') + 1));
  irs::TrackedVector<irs::TrackedString> pages{alloc};
  for (const auto& entry :
       CollectMatches(index, *PathPrefix(index.Fields(), ""), Content::Omit,
                      alloc, [&](std::string_view found) {
                        return found.substr(0, found.find('#')).ends_with(file);
                      })) {
    const std::string_view path{entry.path};
    irs::TrackedString owner{path.substr(0, path.find('#')), alloc};
    if (!absl::c_linear_search(pages, owner)) {
      pages.push_back(std::move(owner));
    }
  }
  if (pages.size() != 1) {
    return std::nullopt;
  }
  return std::move(pages.front());
}

irs::TrackedVector<Object> NamedObjects(const DocsIndex& index,
                                        std::string_view name,
                                        std::string_view kind,
                                        irs::TrackedAllocator<> alloc) {
  const auto wanted = absl::StripAsciiWhitespace(kind);
  auto found = MatchingObjects(
    index,
    *Term(index.ObjectFields().names, irs::StringListLayout::kStrings,
          absl::AsciiStrToLower(absl::StripAsciiWhitespace(CallName(name)))),
    alloc);
  std::erase_if(found,
                [&](const Object& object) { return !OfKind(object, wanted); });
  absl::c_sort(found, [](const Object& lhs, const Object& rhs) {
    return std::tie(lhs.kind, lhs.path, lhs.signature) <
           std::tie(rhs.kind, rhs.path, rhs.signature);
  });
  return found;
}

size_t Occurrences(std::string_view text, std::string_view needle) {
  size_t count = 0;
  for (auto at = text.find(needle); at != std::string_view::npos;
       at = text.find(needle, at + needle.size())) {
    ++count;
  }
  return count;
}

irs::TrackedVector<Entry> Literal(const DocsIndex& index, std::string_view text,
                                  size_t limit, Content content,
                                  irs::TrackedAllocator<> alloc) {
  const auto needle = absl::StripAsciiWhitespace(text);
  irs::TrackedVector<Entry> hits{alloc};
  if (needle.empty()) {
    return hits;
  }
  ForEachMatch(
    index, *PathPrefix(index.Fields(), ""), Content::Include,
    [&](EntryScanner& fetcher, irs::doc_id_t doc) {
      auto entry = fetcher.Fetch(doc, alloc);
      if (!entry) {
        return;
      }
      const auto in_title = Occurrences(entry->title, needle);
      if (in_title == 0 && !entry->content.contains(needle)) {
        return;
      }
      const auto in_body = Occurrences(
        duckdb::markdown_utils::MarkdownToText(std::string{entry->content}),
        needle);
      if (in_title + in_body > 0) {
        entry->score = static_cast<double>(10 * in_title + in_body);
        hits.push_back(std::move(*entry));
      }
    });
  absl::c_sort(hits, [](const Entry& lhs, const Entry& rhs) {
    return lhs.score != rhs.score ? lhs.score > rhs.score : lhs.path < rhs.path;
  });
  if (hits.size() > limit) {
    hits.erase(hits.begin() + static_cast<std::ptrdiff_t>(limit), hits.end());
  }
  if (content == Content::Omit) {
    for (auto& hit : hits) {
      hit.content.clear();
    }
  }
  return hits;
}

irs::TrackedVector<Entry> KnownFirst(const DocsIndex& index,
                                     std::string_view query,
                                     irs::TrackedVector<Entry> hits,
                                     size_t limit, Content content) {
  const auto alloc = hits.get_allocator();
  irs::TrackedVector<Entry> known{alloc};
  const auto listed = [&](std::string_view path) {
    return absl::c_any_of(
      known, [&](const Entry& entry) { return entry.path == path; });
  };
  for (const auto& object : NamedObjects(index, query, {}, alloc)) {
    if (listed(object.path)) {
      continue;
    }
    if (auto entry = ExactPath(index, object.path, content, alloc)) {
      known.push_back(std::move(*entry));
    }
  }
  if (known.empty()) {
    return hits;
  }
  const auto top = hits.empty() ? 1.0 : hits.front().score;
  for (auto& entry : known) {
    entry.score = top;
  }
  for (auto& hit : hits) {
    if (!listed(hit.path)) {
      known.push_back(std::move(hit));
    }
  }
  if (known.size() > limit) {
    known.erase(known.begin() + static_cast<std::ptrdiff_t>(limit),
                known.end());
  }
  return known;
}

}  // namespace

void CheckLayout(std::span<const IndexFile> files) { ReadLayout(files); }

std::string Markdown(const Entry& entry) {
  if (absl::StartsWith(absl::StripLeadingAsciiWhitespace(entry.content),
                       "# ")) {
    return std::string{entry.content};
  }
  return absl::StrCat("# ", entry.title, "\n\n", entry.content);
}

std::string Snippet(std::string_view text, size_t limit) {
  auto flat = absl::StrJoin(
    absl::StrSplit(text, absl::ByAnyChar(kSpaces), absl::SkipEmpty()), " ");
  const auto* begin = reinterpret_cast<const irs::byte_type*>(flat.data());
  const auto* end = begin + flat.size();
  const auto* cut = begin;
  for (size_t n = 0; n < limit && cut != end; ++n) {
    cut = irs::utf8_utils::Next(cut, end);
  }
  if (cut != end) {
    flat.resize(static_cast<size_t>(cut - begin));
    flat.append(kEllipsis);
  }
  return flat;
}

std::size_t HeadingDepth(std::string_view path) {
  std::size_t depth = 0;
  for (std::size_t i = 0; i < path.size(); ++i) {
    if (path[i] == '#' && (i == 0 || path[i - 1] != '\\')) {
      ++depth;
    }
  }
  return depth;
}

std::string_view CallName(std::string_view term) {
  const auto paren = term.find('(');
  if (paren == std::string_view::npos || paren == 0) {
    return term;
  }
  const auto name = absl::StripTrailingAsciiWhitespace(term.substr(0, paren));
  return absl::c_all_of(
           name,
           [](char c) {
             return absl::ascii_isalnum(static_cast<unsigned char>(c)) ||
                    c == '_' || c == '.';
           })
           ? name
           : term;
}

std::string SiteRoute(std::string_view link) {
  const auto scheme = link.find("://");
  if (scheme == std::string_view::npos) {
    return std::string{link};
  }
  auto rest = link.substr(scheme + 3);
  const auto end = std::min(rest.find_first_of("/?#"), rest.size());
  const auto host = absl::AsciiStrToLower(rest.substr(0, end));
  if (host != "serenedb.com" && !host.ends_with(".serenedb.com")) {
    return std::string{link};
  }
  rest = rest.substr(end);
  const auto hash = std::min(rest.find('#'), rest.size());
  std::vector<std::string_view> parts = absl::StrSplit(
    rest.substr(0, std::min(rest.find('?'), hash)), '/', absl::SkipEmpty());
  if (!parts.empty() && parts.front() == "docs") {
    parts.erase(parts.begin());
  }
  return absl::StrCat(absl::StrJoin(parts, "/"), rest.substr(hash));
}

std::optional<Entry> FindByPath(duckdb::DatabaseInstance& db,
                                irs::TrackedAllocator<> alloc,
                                std::string_view path) {
  if (path.empty()) {
    return std::nullopt;
  }
  return WithIndex(db, std::optional<Entry>{}, [&](const DocsIndex& index) {
    return PageEntry(index, path, Content::Include, alloc);
  });
}

std::optional<Entry> ResolveLink(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view link, std::string_view base,
                                 Content content) {
  const auto route = SiteRoute(absl::StripAsciiWhitespace(link));
  link = route;
  if (link.empty() || connector::IsExternal(link)) {
    return std::nullopt;
  }
  return WithIndex(
    db, std::optional<Entry>{},
    [&](const DocsIndex& index) -> std::optional<Entry> {
      if (auto exact = ExactPath(index, link, content, alloc)) {
        return exact;
      }
      for (auto parent = link.rfind('#');
           parent != std::string_view::npos && parent != link.find('#');
           parent = link.rfind('#', parent - 1)) {
        if (auto ancestor =
              ExactPath(index, link.substr(0, parent), content, alloc)) {
          return ancestor;
        }
      }
      const auto hash = link.find('#');
      const auto anchor = hash == std::string_view::npos
                            ? std::string_view{}
                            : link.substr(hash + 1);
      std::string page{link.substr(0, hash)};
      if (page.empty()) {
        page = base.substr(0, base.find('#'));
      } else if (auto resolved = connector::ResolveHref(base, page);
                 !resolved.empty()) {
        page = std::move(resolved);
      }
      if (page.empty()) {
        return std::nullopt;
      }
      const auto resolve = [&](std::string_view at) -> std::optional<Entry> {
        if (const auto section = SectionForAnchor(index, at, anchor, alloc)) {
          if (auto entry = ExactPath(index, *section, content, alloc)) {
            return entry;
          }
        }
        return PageEntry(index, at, content, alloc);
      };
      if (auto entry = resolve(page)) {
        return entry;
      }
      if (!page.ends_with(".md") && !page.ends_with(".mdx")) {
        const auto stem = absl::StripSuffix(page, "/");
        for (const std::string_view suffix :
             {".md", ".mdx", "/index.md", "/index.mdx"}) {
          if (auto entry = resolve(absl::StrCat(stem, suffix))) {
            return entry;
          }
        }
      }
      if (const auto only = OnlyPageNamed(index, page, alloc)) {
        return resolve(*only);
      }
      return std::nullopt;
    });
}

irs::TrackedVector<Entry> Lookup(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view name, Content content) {
  irs::TrackedVector<Entry> none{alloc};
  if (name.empty()) {
    return none;
  }
  return WithIndex(db, std::move(none), [&](const DocsIndex& index) {
    const irs::field_id title[] = {index.Fields().title.terms};
    const auto filter = Parse(AnyWord(name), index, title);
    if (!filter) {
      return irs::TrackedVector<Entry>{alloc};
    }
    const auto call = absl::StrCat(name, "(");
    const auto word = absl::StrCat(name, " ");
    const auto rank = [&](const Entry& entry) {
      if (absl::EqualsIgnoreCase(entry.title, name)) {
        return 0;
      }
      if (absl::StartsWithIgnoreCase(entry.title, call)) {
        return 1;
      }
      return absl::StartsWithIgnoreCase(entry.title, word) ? 2 : 3;
    };
    auto hits = CollectMatches(index, *filter, Content::Omit, alloc);
    if (hits.empty()) {
      return hits;
    }
    const auto best = std::ranges::min(hits | std::views::transform(rank));
    if (best == 3) {
      return irs::TrackedVector<Entry>{alloc};
    }
    std::erase_if(hits,
                  [&](const Entry& entry) { return rank(entry) != best; });
    if (content == Content::Include) {
      for (auto& hit : hits) {
        if (auto full = ExactPath(index, hit.path, content, alloc)) {
          hit = std::move(*full);
        }
      }
    }
    return SortedByPath(std::move(hits));
  });
}

irs::TrackedVector<Object> Objects(duckdb::DatabaseInstance& db,
                                   irs::TrackedAllocator<> alloc,
                                   std::string_view kind) {
  return WithIndex(
    db, irs::TrackedVector<Object>{alloc}, [&](const DocsIndex& index) {
      const auto field = index.ObjectFields().kind;
      const auto wanted =
        absl::AsciiStrToLower(absl::StripAsciiWhitespace(kind));
      constexpr auto kKinds = irs::StringLayout::kStrings;
      return MatchingObjects(index,
                             *(wanted.empty() ? Prefix(field, kKinds, "")
                                              : Term(field, kKinds, wanted)),
                             alloc);
    });
}

irs::TrackedVector<Object> FindObjects(duckdb::DatabaseInstance& db,
                                       irs::TrackedAllocator<> alloc,
                                       std::string_view name,
                                       std::string_view kind) {
  return WithIndex(db, irs::TrackedVector<Object>{alloc},
                   [&](const DocsIndex& index) {
                     return NamedObjects(index, name, kind, alloc);
                   });
}

std::vector<std::string> CompleteName(duckdb::DatabaseInstance& db,
                                      irs::TrackedAllocator<> alloc,
                                      std::string_view prefix,
                                      std::string_view kind, size_t limit,
                                      std::span<const std::string> extra) {
  return WithIndex(db, std::vector<std::string>{}, [&](const DocsIndex& index) {
    const auto wanted = absl::StripAsciiWhitespace(kind);
    std::vector<std::string> names;
    irs::containers::FlatHashSet<std::string> seen;
    const auto offer = [&](std::string_view name) {
      if (absl::StartsWithIgnoreCase(name, prefix) &&
          seen.insert(absl::AsciiStrToLower(name)).second) {
        names.emplace_back(name);
      }
    };
    for (const auto& object : MatchingObjects(
           index,
           *Prefix(index.ObjectFields().names, irs::StringListLayout::kStrings,
                   absl::AsciiStrToLower(prefix)),
           alloc)) {
      if (!OfKind(object, wanted)) {
        continue;
      }
      offer(object.name);
      absl::c_for_each(Aliases(object.aliases), offer);
    }
    absl::c_for_each(extra, offer);
    absl::c_stable_sort(
      names, [](const std::string& lhs, const std::string& rhs) {
        return absl::AsciiStrToLower(lhs) < absl::AsciiStrToLower(rhs);
      });
    if (names.size() > limit) {
      names.resize(limit);
    }
    return names;
  });
}

irs::TrackedVector<Entry> ListPrefix(duckdb::DatabaseInstance& db,
                                     irs::TrackedAllocator<> alloc,
                                     std::string_view prefix, bool pages_only,
                                     Content content) {
  return WithIndex(
    db, irs::TrackedVector<Entry>{alloc}, [&](const DocsIndex& index) {
      return SortedByPath(
        CollectMatches(index, *PathPrefix(index.Fields(), prefix), content,
                       alloc, [&](std::string_view path) {
                         return !pages_only || HeadingDepth(path) <= 1;
                       }));
    });
}

irs::TrackedVector<Entry> Children(duckdb::DatabaseInstance& db,
                                   irs::TrackedAllocator<> alloc,
                                   std::string_view path) {
  const auto depth = HeadingDepth(path);
  const auto page = absl::StrCat(path, "#");
  return WithIndex(
    db, irs::TrackedVector<Entry>{alloc}, [&](const DocsIndex& index) {
      return SortedByPath(
        CollectMatches(index, *PathPrefix(index.Fields(), page), Content::Omit,
                       alloc, [&](std::string_view found) {
                         return HeadingDepth(found) == depth + 1;
                       }));
    });
}

irs::TrackedVector<irs::TrackedString> CompletePath(
  duckdb::DatabaseInstance& db, irs::TrackedAllocator<> alloc,
  std::string_view prefix, size_t limit) {
  const auto paths = ListPaths(db, alloc, prefix);
  irs::TrackedVector<irs::TrackedString> out{alloc};
  const auto offer = [&](std::string_view candidate) {
    if (out.size() < limit && candidate.starts_with(prefix) &&
        absl::c_find(out, candidate) == out.end()) {
      out.emplace_back(candidate, alloc);
    }
  };
  if (!prefix.contains('/')) {
    for (const auto& path : paths) {
      offer(std::string_view{path}.substr(0, path.find('/')));
    }
  }
  for (const auto& path : paths) {
    offer(std::string_view{path}.substr(0, path.find('#')));
  }
  return out;
}

irs::TrackedVector<irs::TrackedString> ListPaths(duckdb::DatabaseInstance& db,
                                                 irs::TrackedAllocator<> alloc,
                                                 std::string_view prefix) {
  using Paths = irs::TrackedVector<irs::TrackedString>;
  return WithIndex(db, Paths{alloc}, [&](const DocsIndex& index) {
    Paths paths{alloc};
    ForEachMatch(index, *PathPrefix(index.Fields(), prefix), Content::Omit,
                 [&](EntryScanner& fetcher, irs::doc_id_t doc) {
                   paths.emplace_back(fetcher.Path(doc), alloc);
                 });
    absl::c_sort(paths);
    return paths;
  });
}

std::optional<Entry> EntryAt(duckdb::DatabaseInstance& db,
                             irs::TrackedAllocator<> alloc,
                             std::string_view path, Content content) {
  return WithIndex(db, std::optional<Entry>{}, [&](const DocsIndex& index) {
    return ExactPath(index, path, content, alloc);
  });
}

irs::TrackedVector<Entry> Search(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view query, size_t limit,
                                 Content content, std::string& error) {
  return WithIndex(
    db, irs::TrackedVector<Entry>{alloc}, [&](const DocsIndex& index) {
      irs::TrackedVector<Entry> hits{alloc};
      if (const auto filter = Compile(query, index, alloc, error)) {
        hits = RunScored(index, *filter, limit, content, alloc);
      } else if (error.empty()) {
        hits = Literal(index, query, limit, content, alloc);
      }
      if (hits.empty() && error.empty() && query.contains('_')) {
        const auto words = absl::StrReplaceAll(query, {{"_", " "}});
        if (const auto filter = Compile(words, index, alloc, error)) {
          hits = RunScored(index, *filter, limit, content, alloc);
        }
      }
      if (!error.empty()) {
        return hits;
      }
      return KnownFirst(index, query, std::move(hits), limit, content);
    });
}

irs::TrackedVector<Entry> Candidates(duckdb::DatabaseInstance& db,
                                     irs::TrackedAllocator<> alloc,
                                     std::string_view name, size_t limit) {
  return WithIndex(
    db, irs::TrackedVector<Entry>{alloc}, [&](const DocsIndex& index) {
      const auto query = Similar(name);
      const auto text = index.Fields().Text();
      const std::span<const irs::field_id> all{text};
      for (const auto fields : {all.first(1), all}) {
        if (const auto filter =
              OptimizeScored(Parse(query, index, fields), fields)) {
          if (auto hits =
                RunScored(index, *filter, limit, Content::Include, alloc);
              !hits.empty()) {
            return hits;
          }
        }
      }
      return irs::TrackedVector<Entry>{alloc};
    });
}

}  // namespace sdb::docs
