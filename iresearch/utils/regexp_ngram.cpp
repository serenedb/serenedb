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

#include "iresearch/utils/regexp_ngram.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utf8proc_wrapper.hpp>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/re2_memory.hpp"
#include "re2/regexp.h"

namespace irs {
namespace {

using Kind = GramNode::Kind;
using Runes = std::u32string_view;

constexpr size_t kMaxDepth = 256;
constexpr size_t kMaxVisits = 100000;
constexpr char32_t kEdge = re2::Runemax + 1;
constexpr byte_type kFirstByteNotInUtf8 = 0xF5;

GramNode Take(GramNode& node) noexcept {
  GramNode taken{std::move(node)};
  node.kind = Kind::All;
  node.literal = duckdb::string_t{uint32_t{0}};
  node.begin = false;
  node.end = false;
  return taken;
}

void FreeNode(TrackedAllocator<> alloc, GramNode& node) noexcept {
  for (auto& child : node.children) {
    FreeNode(alloc, child);
  }
  node.children.Free(alloc);
  containers::FreeString(alloc, node.literal);
  node.literal = duckdb::string_t{uint32_t{0}};
}

}  // namespace

bool operator==(const GramNode& lhs, const GramNode& rhs) noexcept {
  return lhs.kind == rhs.kind && lhs.literal.AsView() == rhs.literal.AsView() &&
         absl::c_equal(lhs.children, rhs.children) && lhs.begin == rhs.begin &&
         lhs.end == rhs.end;
}

GramQuery::GramQuery(GramQuery&& other) noexcept
  : _alloc{other._alloc}, _root{Take(other._root)} {}

GramQuery& GramQuery::operator=(GramQuery&& other) noexcept {
  if (this != &other) {
    FreeNode(_alloc, _root);
    std::destroy_at(&_root);
    std::construct_at(&_root, Take(other._root));
    _alloc = other._alloc;
  }
  return *this;
}

GramQuery::~GramQuery() { FreeNode(_alloc, _root); }

GramNode GramQuery::Release() && noexcept { return Take(_root); }

namespace {

struct TreeDeleter {
  void operator()(re2::Regexp* re) const noexcept { re->Decref(); }
};

using Tree = std::unique_ptr<re2::Regexp, TreeDeleter>;

Tree ParseTree(bytes_view pattern, RegexpSyntax syntax, bool bytes,
               TrackedAllocator<> alloc) {
  const absl::string_view sv{reinterpret_cast<const char*>(pattern.data()),
                             pattern.size()};
  const auto flags = static_cast<re2::Regexp::ParseFlags>(
    RegexpOptions(syntax, bytes, alloc).ParseFlags());
  re2::RegexpStatus status;
  const Tree parsed{re2::Regexp::Parse(sv, flags, &status)};
  if (!parsed) {
    return {};
  }
  return Tree{parsed->Simplify()};
}

class RuneSet {
  struct Item {
    uint32_t begin = 0;
    uint32_t size = 0;
  };

 public:
  class Iterator {
   public:
    Iterator(const RuneSet& set, const Item* item) noexcept
      : _set{&set}, _item{item} {}

    Runes operator*() const noexcept { return _set->View(*_item); }

    Iterator& operator++() noexcept {
      ++_item;
      return *this;
    }

    bool operator==(const Iterator& other) const noexcept {
      return _item == other._item;
    }

   private:
    const RuneSet* _set;
    const Item* _item;
  };

  explicit RuneSet(TrackedAllocator<> alloc) noexcept
    : _runes{alloc}, _items{alloc} {}

  static RuneSet One(TrackedAllocator<> alloc, Runes runes) {
    RuneSet set{alloc};
    set.push_back(runes);
    return set;
  }

  TrackedAllocator<> get_allocator() const noexcept {
    return TrackedAllocator<>{_runes.get_allocator()};
  }

  size_t size() const noexcept { return _items.size(); }
  bool empty() const noexcept { return _items.empty(); }

  Runes operator[](size_t i) const noexcept { return View(_items[i]); }

  Iterator begin() const noexcept { return {*this, _items.data()}; }
  Iterator end() const noexcept {
    return {*this, _items.data() + _items.size()};
  }

  void reserve(size_t items, size_t runes) {
    _items.reserve(items);
    _runes.reserve(runes);
  }

  void push_back(Runes runes) { PushJoined(runes, {}); }

  void PushJoined(Runes head, Runes tail) {
    const auto begin = _runes.size();
    _runes.insert(_runes.end(), head.begin(), head.end());
    _runes.insert(_runes.end(), tail.begin(), tail.end());
    _items.push_back({
      .begin = static_cast<uint32_t>(begin),
      .size = static_cast<uint32_t>(head.size() + tail.size()),
    });
  }

  void ExtendBack(char32_t rune) {
    SDB_ASSERT(!_items.empty() &&
               _items.back().begin + _items.back().size == _runes.size());
    _runes.push_back(rune);
    ++_items.back().size;
  }

  void clear() {
    _items.clear();
    _runes = TrackedVector<char32_t>{_runes.get_allocator()};
  }

  void Clean(bool suffix) {
    absl::c_sort(_items, [&](Item a, Item b) {
      const auto x = View(a);
      const auto y = View(b);
      return suffix ? std::lexicographical_compare(x.rbegin(), x.rend(),
                                                   y.rbegin(), y.rend())
                    : x < y;
    });
    _items.erase(std::ranges::unique(
                   _items, [&](Item a, Item b) { return View(a) == View(b); })
                   .begin(),
                 _items.end());
  }

  void Truncate(size_t len, bool suffix) noexcept {
    const auto kept = static_cast<uint32_t>(len);
    for (auto& item : _items) {
      if (item.size > kept) {
        if (suffix) {
          item.begin += item.size - kept;
        }
        item.size = kept;
      }
    }
  }

  void DropCovered(bool suffix) noexcept {
    size_t kept = 0;
    for (const auto item : _items) {
      const auto s = View(item);
      if (kept == 0 || !(suffix ? s.ends_with(View(_items[kept - 1]))
                                : s.starts_with(View(_items[kept - 1])))) {
        _items[kept++] = item;
      }
    }
    _items.resize(kept);
  }

 private:
  Runes View(Item item) const noexcept {
    return {_runes.data() + item.begin, item.size};
  }

  TrackedVector<char32_t> _runes;
  TrackedVector<Item> _items;
};

// What is known about the strings a subexpression matches: either the exact
// set, or sets their prefixes and suffixes are drawn from, plus a condition
// every match satisfies.
struct Info {
  explicit Info(TrackedAllocator<> alloc)
    : exact{alloc}, prefix{alloc}, suffix{alloc}, match{alloc} {}

  bool can_empty{false};
  bool has_exact{false};
  RuneSet exact;
  RuneSet prefix;
  RuneSet suffix;
  GramQuery match;
};

Info AnyMatch(TrackedAllocator<> alloc) {
  Info info{alloc};
  info.can_empty = true;
  info.prefix = RuneSet::One(alloc, {});
  info.suffix = RuneSet::One(alloc, {});
  return info;
}

Info AnyChar(TrackedAllocator<> alloc) {
  Info info{alloc};
  info.prefix = RuneSet::One(alloc, {});
  info.suffix = RuneSet::One(alloc, {});
  return info;
}

Info NoMatch(TrackedAllocator<> alloc) {
  Info info{alloc};
  info.match = GramQuery{alloc, Kind::None};
  return info;
}

Info EmptyString(TrackedAllocator<> alloc) {
  Info info{alloc};
  info.can_empty = true;
  info.has_exact = true;
  info.exact = RuneSet::One(alloc, {});
  return info;
}

GramQuery Leaf(containers::OwnedString literal, bool begin, bool end) noexcept {
  const auto alloc = literal.get_allocator();
  return {alloc, GramNode{
                   .kind = Kind::Literal,
                   .literal = std::move(literal).Release(),
                   .begin = begin,
                   .end = end,
                 }};
}

GramQuery Branch(TrackedAllocator<> alloc, Kind op,
                 std::span<GramNode* const> picked) {
  GramQuery out{alloc, GramNode{.kind = op}};
  auto& children = out->children;
  children.Reserve(alloc, picked.size());
  for (auto* node : picked) {
    children.emplace_back(alloc, Take(*node));
  }
  return out;
}

GramQuery Combine(Kind op, GramQuery a, GramQuery b) {
  SDB_ASSERT(op == Kind::And || op == Kind::Or);
  const auto absorbing = op == Kind::And ? Kind::None : Kind::All;
  const auto neutral = op == Kind::And ? Kind::All : Kind::None;
  if (a->kind == absorbing || b->kind == absorbing) {
    return GramQuery{a.get_allocator(), absorbing};
  }
  if (a->kind == neutral) {
    return b;
  }
  if (b->kind == neutral) {
    return a;
  }
  SDB_ASSERT(a.get_allocator() == b.get_allocator());
  TrackedVector<GramNode*> picked{
    TrackedAllocator<GramNode*>{a.get_allocator()}};
  const auto add = [&](GramNode& q) {
    if (absl::c_none_of(picked, [&](const GramNode* p) { return *p == q; })) {
      picked.push_back(&q);
    }
  };
  for (auto* q : {&a, &b}) {
    if ((*q)->kind != op) {
      add(**q);
      continue;
    }
    for (auto& child : (*q)->children) {
      add(child);
    }
  }
  if (picked.size() == 1) {
    return {a.get_allocator(), Take(*picked.front())};
  }
  return Branch(a.get_allocator(), op, picked);
}

size_t MinLen(const RuneSet& set) noexcept {
  size_t len = set.empty() ? 0 : set[0].size();
  for (const auto s : set) {
    len = std::min(len, s.size());
  }
  return len;
}

size_t MaxLen(const RuneSet& set) noexcept {
  size_t len = 0;
  for (const auto s : set) {
    len = std::max(len, s.size());
  }
  return len;
}

RuneSet Cross(const RuneSet& x, const RuneSet& y, bool suffix) {
  RuneSet out{x.get_allocator()};
  out.reserve(x.size() * y.size(), 0);
  for (const auto a : x) {
    for (const auto b : y) {
      out.PushJoined(a, b);
    }
  }
  out.Clean(suffix);
  return out;
}

RuneSet Union(RuneSet x, const RuneSet& y, bool suffix) {
  for (const auto s : y) {
    x.push_back(s);
  }
  x.Clean(suffix);
  return x;
}

bool IsSurrogate(re2::Rune rune) noexcept {
  return rune >= 0xD800 && rune <= 0xDFFF;
}

bool MayFold(re2::Rune rune) noexcept {
  return rune < 0x80 && absl::ascii_isalpha(static_cast<unsigned char>(rune));
}

containers::OwnedString Encode(Runes runes, byte_type boundary, bool bytes,
                               TrackedAllocator<> alloc) {
  containers::OwnedString out{alloc};
  for (const auto r : runes) {
    if (r == kEdge) {
      out.push_back(static_cast<char>(boundary));
      continue;
    }
    AppendRune(out, r, bytes);
  }
  return out;
}

size_t RuneLength(bytes_view utf8) noexcept {
  return static_cast<size_t>(absl::c_count_if(
    utf8, [](byte_type b) { return !duckdb::Utf8Proc::IsContinuation(b); }));
}

bool Latin1(re2::Regexp* re) noexcept {
  return (re->parse_flags() & re2::Regexp::Latin1) != 0;
}

size_t Leaves(const GramNode& query) noexcept {
  if (query.kind == Kind::Literal) {
    return 1;
  }
  size_t count = 0;
  for (const auto& child : query.children) {
    count += Leaves(child);
  }
  return count;
}

size_t Shortest(const GramNode& query) noexcept {
  if (query.kind == Kind::Literal) {
    return RuneLength(query.literal.AsBytesView());
  }
  if (query.children.empty()) {
    return 0;
  }
  auto len = std::numeric_limits<size_t>::max();
  for (const auto& child : query.children) {
    len = std::min(len, Shortest(child));
  }
  return len;
}

// Only an AND may lose children: that weakens the condition. An OR that does
// not fit becomes ALL.
GramQuery Prune(GramQuery query, size_t budget) {
  if (Leaves(*query) <= budget) {
    return query;
  }
  const auto alloc = query.get_allocator();
  if (query->kind != Kind::And) {
    return GramQuery{alloc};
  }
  auto& children = query->children;
  TrackedVector<size_t> shortest{TrackedAllocator<size_t>{alloc}};
  shortest.reserve(children.size());
  for (const auto& child : children) {
    shortest.push_back(Shortest(child));
  }
  TrackedVector<size_t> order(children.size(), TrackedAllocator<size_t>{alloc});
  absl::c_iota(order, size_t{0});
  absl::c_stable_sort(
    order, [&](size_t a, size_t b) { return shortest[a] > shortest[b]; });
  for (const auto i : order) {
    auto pruned = Prune(GramQuery{alloc, Take(children[i])}, budget);
    std::destroy_at(&children[i]);
    std::construct_at(&children[i], std::move(pruned).Release());
    budget -= Leaves(children[i]);
  }
  GramQuery out{alloc};
  for (auto& child : children) {
    out = Combine(Kind::And, std::move(out), GramQuery{alloc, Take(child)});
  }
  return out;
}

void Append(std::string& out, const GramNode& query) {
  switch (query.kind) {
    case Kind::All:
      out += "ALL";
      return;
    case Kind::None:
      out += "NONE";
      return;
    case Kind::Literal:
      out += '"';
      for (const auto c : query.literal.AsBytesView()) {
        if (c == '"' || c == '\\') {
          out += '\\';
          out += static_cast<char>(c);
        } else if (absl::ascii_isprint(c)) {
          out += static_cast<char>(c);
        } else {
          absl::StrAppend(&out, "\\x", absl::Hex(uint32_t{c}, absl::kZeroPad2));
        }
      }
      out += '"';
      return;
    case Kind::And:
    case Kind::Or:
      out += query.kind == Kind::And ? "And(" : "Or(";
      for (size_t i = 0; i != query.children.size(); ++i) {
        if (i != 0) {
          out += ", ";
        }
        Append(out, query.children[i]);
      }
      out += ')';
      return;
  }
}

// Cox's analysis ("Regular Expression Matching with a Trigram Index",
// google/codesearch index/regexp.go) over code points rather than bytes, with
// whole strings as leaves and both ends of the term spelled by the boundary.
class Extractor {
 public:
  Extractor(size_t gram_size, byte_type boundary, const GramQueryLimits& limits,
            bool bytes, TrackedAllocator<> alloc)
    : _n{gram_size},
      _boundary{boundary},
      _limits{limits},
      _bytes{bytes},
      _alloc{alloc} {}

  GramQuery Extract(re2::Regexp* root) {
    Concatenation pieces;
    Push(pieces, Edge());
    Pieces(root, 0, pieces);
    Push(pieces, Edge());
    auto info = ConcatAll(pieces);
    if (_poisoned) {
      return GramQuery{_alloc};
    }
    AddExact(info);
    return Prune(std::move(info.match), _limits.max_leaves);
  }

 private:
  struct Concatenation {
    std::optional<Info> folded;
    std::optional<Info> group;
  };

  Info Edge() const {
    Info info{_alloc};
    info.has_exact = true;
    info.exact = RuneSet::One(_alloc, {&kEdge, 1});
    return info;
  }

  Info Exact(RuneSet set) {
    Info info{_alloc};
    info.has_exact = true;
    info.exact = std::move(set);
    Simplify(info);
    return info;
  }

  Info Whole(re2::Regexp* re, size_t depth) {
    Concatenation pieces;
    Pieces(re, depth, pieces);
    return ConcatAll(pieces);
  }

  // Nested concatenations and literal runs are flattened into one
  // concatenation, so that `Push` sees every exact neighbour.
  void Pieces(re2::Regexp* re, size_t depth, Concatenation& pieces) {
    if (depth == kMaxDepth || ++_visits > kMaxVisits) {
      _poisoned = true;
    }
    if (_poisoned) {
      Push(pieces, AnyMatch(_alloc));
      return;
    }
    const bool fold = (re->parse_flags() & re2::Regexp::FoldCase) != 0;
    switch (re->op()) {
      case re2::kRegexpConcat:
        for (int i = 0; i != re->nsub(); ++i) {
          Pieces(re->sub()[i], depth + 1, pieces);
        }
        return;
      case re2::kRegexpLiteral: {
        const auto rune = re->rune();
        AppendLiteral({&rune, 1}, fold, pieces);
        return;
      }
      case re2::kRegexpLiteralString:
        AppendLiteral({re->runes(), static_cast<size_t>(re->nrunes())}, fold,
                      pieces);
        return;
      default:
        Push(pieces, Analyze(re, depth));
        return;
    }
  }

  Info Analyze(re2::Regexp* re, size_t depth) {
    switch (re->op()) {
      case re2::kRegexpNoMatch:
        return NoMatch(_alloc);
      // Assertions narrow the match without consuming a rune.
      case re2::kRegexpEmptyMatch:
      case re2::kRegexpBeginLine:
      case re2::kRegexpEndLine:
      case re2::kRegexpBeginText:
      case re2::kRegexpEndText:
      case re2::kRegexpWordBoundary:
      case re2::kRegexpNoWordBoundary:
        return EmptyString(_alloc);
      case re2::kRegexpCharClass:
        return Class(*re->cc());
      case re2::kRegexpAnyChar:
        return AnyChar(_alloc);
      // `\C` can stop inside a code point and shift the gram boundaries of
      // everything after it, so no gram of the pattern is required.
      case re2::kRegexpAnyByte:
        _poisoned = true;
        return AnyChar(_alloc);
      case re2::kRegexpAlternate: {
        auto info = Whole(re->sub()[0], depth + 1);
        for (int i = 1; i != re->nsub(); ++i) {
          info = Alternate(std::move(info), Whole(re->sub()[i], depth + 1));
        }
        return info;
      }
      case re2::kRegexpQuest:
        return Alternate(Whole(re->sub()[0], depth + 1), EmptyString(_alloc));
      case re2::kRegexpPlus: {
        auto info = Whole(re->sub()[0], depth + 1);
        if (info.has_exact) {
          info.prefix = info.exact;
          info.suffix = std::move(info.exact);
          info.exact.clear();
          info.has_exact = false;
        }
        Simplify(info);
        return info;
      }
      case re2::kRegexpCapture:
        return Whole(re->sub()[0], depth + 1);
      default:
        for (int i = 0; i != re->nsub(); ++i) {
          Whole(re->sub()[i], depth + 1);
        }
        return AnyMatch(_alloc);
    }
  }

  void AppendLiteral(std::span<const re2::Rune> runes, bool fold,
                     Concatenation& pieces) {
    RuneSet run{_alloc};
    const auto flush = [&] {
      if (!run.empty()) {
        Push(pieces, Exact(std::move(run)));
        run = RuneSet{_alloc};
      }
    };
    for (const auto rune : runes) {
      _poisoned = _poisoned || IsSurrogate(rune);
      if (fold && MayFold(rune)) {
        flush();
        Push(pieces, AsciiCases(rune));
      } else {
        if (run.empty()) {
          run.push_back({});
        }
        run.ExtendBack(static_cast<char32_t>(rune));
      }
    }
    flush();
  }

  // RE2 maps A-Z to a-z before comparing a folded ASCII byte, so the letter
  // matches its two cases and nothing else.
  Info AsciiCases(re2::Rune rune) {
    const auto c = static_cast<unsigned char>(rune);
    const auto lower = static_cast<char32_t>(absl::ascii_tolower(c));
    const auto upper = static_cast<char32_t>(absl::ascii_toupper(c));
    RuneSet set{_alloc};
    set.reserve(2, 2);
    set.push_back({&lower, 1});
    set.push_back({&upper, 1});
    return Exact(std::move(set));
  }

  Info Class(re2::CharClass& cc) {
    size_t size = 0;
    for (const auto& range : cc) {
      size += static_cast<size_t>(range.hi - range.lo) + 1;
    }
    if (size == 0) {
      return NoMatch(_alloc);
    }
    if (size > _limits.max_class) {
      return AnyChar(_alloc);
    }
    RuneSet set{_alloc};
    set.reserve(size, size);
    for (const auto& range : cc) {
      for (auto rune = range.lo; rune <= range.hi; ++rune) {
        _poisoned = _poisoned || IsSurrogate(rune);
        const auto r = static_cast<char32_t>(rune);
        set.push_back({&r, 1});
      }
    }
    return Exact(std::move(set));
  }

  // Exact neighbours are joined before the left fold: folding `.*` + `abc` +
  // edge would cut the suffix set to `bc` before the edge arrives.
  void Push(Concatenation& pieces, Info piece) {
    if (pieces.group && Joins(*pieces.group, piece)) {
      *pieces.group = Concat(std::move(*pieces.group), std::move(piece));
      return;
    }
    if (pieces.group) {
      Fold(pieces, std::move(*pieces.group));
    }
    pieces.group = std::move(piece);
  }

  void Fold(Concatenation& pieces, Info group) {
    if (pieces.folded) {
      *pieces.folded = Concat(std::move(*pieces.folded), std::move(group));
    } else {
      pieces.folded = std::move(group);
    }
  }

  Info ConcatAll(Concatenation& pieces) {
    if (!pieces.group) {
      return EmptyString(_alloc);
    }
    Fold(pieces, std::move(*pieces.group));
    return std::move(*pieces.folded);
  }

  bool Joins(const Info& x, const Info& y) const noexcept {
    return x.has_exact && y.has_exact &&
           x.exact.size() * y.exact.size() <= _limits.max_exact &&
           MaxLen(x.exact) + MaxLen(y.exact) <= _limits.max_exact_runes;
  }

  Info Concat(Info x, Info y) {
    Info xy{_alloc};
    xy.can_empty = x.can_empty && y.can_empty;
    xy.match = Combine(Kind::And, std::move(x.match), std::move(y.match));
    if (x.has_exact && y.has_exact) {
      xy.has_exact = true;
      xy.exact = Cross(x.exact, y.exact, false);
      Simplify(xy);
      return xy;
    }
    if (x.has_exact) {
      xy.prefix = Cross(x.exact, y.prefix, false);
    } else if (x.can_empty) {
      xy.prefix =
        Union(std::move(x.prefix), y.has_exact ? y.exact : y.prefix, false);
    } else {
      xy.prefix = std::move(x.prefix);
    }
    if (y.has_exact) {
      xy.suffix = Cross(x.suffix, y.exact, true);
    } else if (y.can_empty) {
      xy.suffix =
        Union(std::move(y.suffix), x.has_exact ? x.exact : x.suffix, true);
    } else {
      xy.suffix = std::move(y.suffix);
    }
    // A match crosses the seam: one of these strings is in it.
    if (!x.has_exact && !y.has_exact && x.suffix.size() <= _limits.max_set &&
        y.prefix.size() <= _limits.max_set &&
        MinLen(x.suffix) + MinLen(y.prefix) >= _n) {
      AndLiterals(xy.match, Cross(x.suffix, y.prefix, false));
    }
    Simplify(xy);
    return xy;
  }

  Info Alternate(Info x, Info y) {
    Info xy{_alloc};
    xy.can_empty = x.can_empty || y.can_empty;
    if (x.has_exact && y.has_exact) {
      xy.has_exact = true;
      xy.exact = Union(std::move(x.exact), y.exact, false);
    } else if (x.has_exact) {
      xy.prefix = Union(x.exact, y.prefix, false);
      xy.suffix = Union(x.exact, y.suffix, true);
      AddExact(x);
    } else if (y.has_exact) {
      xy.prefix = Union(std::move(x.prefix), y.exact, false);
      xy.suffix = Union(std::move(x.suffix), y.exact, true);
      AddExact(y);
    } else {
      xy.prefix = Union(std::move(x.prefix), y.prefix, false);
      xy.suffix = Union(std::move(x.suffix), y.suffix, true);
    }
    xy.match = Combine(Kind::Or, std::move(x.match), std::move(y.match));
    Simplify(xy);
    return xy;
  }

  // Unlike Cox, an exact set is not given up for being long enough to hold a
  // gram: `abcdef.*` keeps the whole prefix rather than its first gram.
  void Simplify(Info& info) {
    if (info.has_exact) {
      info.exact.Clean(false);
      if (info.exact.size() <= _limits.max_exact &&
          MaxLen(info.exact) <= _limits.max_exact_runes) {
        return;
      }
      AddExact(info);
      for (const auto s : info.exact) {
        const auto len = std::min(s.size(), _n - 1);
        info.prefix.push_back(s.substr(0, len));
        info.suffix.push_back(s.substr(s.size() - len));
      }
      info.exact.clear();
      info.has_exact = false;
    }
    SimplifySet(info, false);
    SimplifySet(info, true);
  }

  void SimplifySet(Info& info, bool suffix) {
    auto& set = suffix ? info.suffix : info.prefix;
    set.Clean(suffix);
    AndLiterals(info.match, set);
    for (size_t len = _n - 1;; --len) {
      set.Truncate(len, suffix);
      set.Clean(suffix);
      if (set.size() <= _limits.max_set || len == 0) {
        break;
      }
    }
    set.DropCovered(suffix);
  }

  void AndLiterals(GramQuery& match, const RuneSet& set) const {
    if (set.empty() || MinLen(set) < _n) {
      return;
    }
    GramQuery any{_alloc, Kind::None};
    for (const auto s : set) {
      any = Combine(Kind::Or, std::move(any),
                    Leaf(Encode(s, _boundary, _bytes, _alloc),
                         s.front() == kEdge, s.back() == kEdge));
    }
    match = Combine(Kind::And, std::move(match), std::move(any));
  }

  void AddExact(Info& info) const {
    if (info.has_exact) {
      AndLiterals(info.match, info.exact);
    }
  }

  size_t _n;
  byte_type _boundary;
  GramQueryLimits _limits;
  bool _bytes;
  TrackedAllocator<> _alloc;
  size_t _visits{0};
  bool _poisoned{false};
};

bool AnyButNewline(re2::Regexp* re) {
  return re->op() == re2::kRegexpCharClass &&
         re->cc()->size() == (Latin1(re) ? 0xFF : re2::Runemax) &&
         !re->cc()->Contains('\n');
}

class LikeShape {
 public:
  LikeShape(size_t gram_size, byte_type boundary, bool bytes,
            TrackedAllocator<> alloc)
    : _n{gram_size},
      _boundary{boundary},
      _bytes{bytes},
      _tokens{alloc},
      _spellings{alloc} {}

  std::optional<GramPlan> Extract(re2::Regexp* root,
                                  const GramQueryLimits& limits) {
    _limits = limits;
    if (!Collect(root, 0)) {
      return std::nullopt;
    }
    const auto boundary = static_cast<char>(_boundary);
    GramQuery required{_spellings.get_allocator()};
    bool has_parts = false;
    auto best = Started({}, false);
    const auto flush = [&](Piece& piece) {
      const auto first = piece.spellings[0].AsBytesView();
      if ((_bytes ? first.size() : RuneLength(first)) >= _n) {
        required =
          Combine(Kind::And, std::move(required), AnyOf(std::move(piece)));
        has_parts = true;
      } else if (best.spellings[0].GetSize() <= first.size()) {
        best = std::move(piece);
      }
    };
    bool exact = true;
    const std::array<char, 2> both_ends{boundary, boundary};
    auto piece =
      Started({both_ends.data(), _tokens.empty() ? both_ends.size() : 1}, true);
    piece.end = _tokens.empty();
    for (size_t i = 0; i != _tokens.size(); ++i) {
      const auto& token = _tokens[i];
      if (token.unit == Unit::Literal) {
        piece.end = i + 1 == _tokens.size();
        piece.spellings = Cross(View(piece.spellings), Spellings(i),
                                {&boundary, piece.end ? size_t{1} : size_t{0}},
                                _spellings.get_allocator());
        continue;
      }
      exact = exact && token.unit == Unit::Any && token.dot_nl &&
              (i == 0 || i + 1 == _tokens.size());
      flush(piece);
      piece = Started({}, false);
    }
    if (piece.end) {
      flush(piece);
    }
    GramPlan plan{.query = GramQuery{_spellings.get_allocator()},
                  .exact = exact};
    if (has_parts) {
      plan.query = Prune(std::move(required), limits.max_leaves);
    } else if (exact || !best.begin || best.spellings[0].GetSize() != 1) {
      SDB_ASSERT(best.spellings[0].GetSize() != 0);
      plan.query = AnyOf(std::move(best));
    }
    return plan;
  }

 private:
  struct Piece {
    explicit Piece(TrackedAllocator<> alloc) : spellings{alloc} {}

    containers::TrackedStrings spellings;
    bool begin{false};
    bool end{false};
  };

  enum class Unit : uint8_t {
    Literal,
    One,
    Any,
  };

  struct Token {
    Unit unit;
    bool dot_nl{false};
    uint32_t end{0};
  };

  Piece Started(std::string_view spelling, bool begin) const {
    Piece piece{_spellings.get_allocator()};
    piece.begin = begin;
    piece.spellings.push_back(spelling);
    return piece;
  }

  static std::span<const duckdb::string_t> View(
    const containers::TrackedStrings& strings) noexcept {
    return {strings.begin(), strings.end()};
  }

  static containers::TrackedStrings Cross(
    std::span<const duckdb::string_t> heads,
    std::span<const duckdb::string_t> tails, std::string_view suffix,
    TrackedAllocator<> alloc) {
    containers::TrackedStrings out{alloc};
    out.reserve(heads.size() * tails.size());
    for (const auto& head : heads) {
      for (const auto& tail : tails) {
        containers::OwnedString joined{alloc};
        auto* data =
          joined.Extend(head.GetSize() + tail.GetSize() + suffix.size());
        std::memcpy(data, head.GetData(), head.GetSize());
        data += head.GetSize();
        std::memcpy(data, tail.GetData(), tail.GetSize());
        if (!suffix.empty()) {
          std::memcpy(data + tail.GetSize(), suffix.data(), suffix.size());
        }
        out.push_back(std::move(joined));
      }
    }
    return out;
  }

  static GramQuery AnyOf(Piece piece) {
    piece.spellings.SortUnique();
    GramQuery any{piece.spellings.get_allocator(), Kind::None};
    for (size_t i = 0; i != piece.spellings.size(); ++i) {
      any = Combine(Kind::Or, std::move(any),
                    Leaf(piece.spellings.Take(i), piece.begin, piece.end));
    }
    return any;
  }

  std::span<const duckdb::string_t> Spellings(size_t i) const noexcept {
    const size_t begin = i == 0 ? 0 : _tokens[i - 1].end;
    return {_spellings.begin() + begin, _spellings.begin() + _tokens[i].end};
  }

  bool Collect(re2::Regexp* re, size_t depth) {
    if (depth == kMaxDepth) {
      return false;
    }
    switch (re->op()) {
      case re2::kRegexpConcat:
        for (int i = 0; i != re->nsub(); ++i) {
          if (!Collect(re->sub()[i], depth + 1)) {
            return false;
          }
        }
        return true;
      case re2::kRegexpCapture:
        return Collect(re->sub()[0], depth + 1);
      case re2::kRegexpEmptyMatch:
        return true;
      case re2::kRegexpBeginText:
        return _tokens.empty();
      case re2::kRegexpEndText:
        _end = true;
        return true;
      case re2::kRegexpLiteral: {
        const auto rune = re->rune();
        return Literal(re, {&rune, 1});
      }
      case re2::kRegexpLiteralString:
        return Literal(re, {re->runes(), static_cast<size_t>(re->nrunes())});
      case re2::kRegexpAnyChar:
        return Wildcard(Unit::One, true);
      case re2::kRegexpCharClass:
        return AnyButNewline(re) ? Wildcard(Unit::One, false) : Class(re);
      case re2::kRegexpStar:
      case re2::kRegexpPlus: {
        auto* sub = re->sub()[0];
        const bool dot_nl = sub->op() == re2::kRegexpAnyChar;
        if (!dot_nl && !AnyButNewline(sub)) {
          return false;
        }
        if (re->op() == re2::kRegexpPlus && !Wildcard(Unit::One, dot_nl)) {
          return false;
        }
        return Wildcard(Unit::Any, dot_nl);
      }
      default:
        return false;
    }
  }

  bool Literal(re2::Regexp* re, std::span<const re2::Rune> runes) {
    const bool fold = (re->parse_flags() & re2::Regexp::FoldCase) != 0;
    size_t run = 0;
    for (size_t i = 0; i != runes.size(); ++i) {
      if (!fold || !MayFold(runes[i])) {
        continue;
      }
      const auto c = static_cast<unsigned char>(runes[i]);
      const std::array<re2::Rune, 2> cases{absl::ascii_tolower(c),
                                           absl::ascii_toupper(c)};
      if (!Sequence(runes.subspan(run, i - run)) || !Append(cases)) {
        return false;
      }
      run = i + 1;
    }
    return Sequence(runes.subspan(run));
  }

  bool Class(re2::Regexp* re) {
    TrackedVector<re2::Rune> runes{_spellings.get_allocator()};
    for (const auto& range : *re->cc()) {
      if (runes.size() + static_cast<size_t>(range.hi - range.lo) >=
          _limits.max_class) {
        return false;
      }
      for (auto rune = range.lo; rune <= range.hi; ++rune) {
        runes.push_back(rune);
      }
    }
    return Append(runes);
  }

  size_t LiteralFirst() {
    if (_tokens.empty() || _tokens.back().unit != Unit::Literal) {
      _spellings.push_back(std::string_view{});
      _tokens.push_back({
        .unit = Unit::Literal,
        .end = static_cast<uint32_t>(_spellings.size()),
      });
    }
    return _tokens.size() == 1 ? 0 : _tokens[_tokens.size() - 2].end;
  }

  bool Sequence(std::span<const re2::Rune> runes) {
    if (runes.empty()) {
      return true;
    }
    if (_end || absl::c_any_of(runes, IsSurrogate)) {
      return false;
    }
    const size_t first = LiteralFirst();
    if (_spellings.size() - first > _limits.max_exact) {
      return false;
    }
    containers::OwnedString tail{_spellings.get_allocator()};
    for (auto rune : runes) {
      AppendRune(tail, rune, _bytes);
    }
    for (size_t i = first; i != _spellings.size(); ++i) {
      _spellings.AppendTo(i, tail.View());
    }
    return true;
  }

  bool Append(std::span<const re2::Rune> runes) {
    if (runes.size() == 1) {
      return Sequence(runes);
    }
    if (_end) {
      return false;
    }
    const size_t first = LiteralFirst();
    if ((_spellings.size() - first) * runes.size() > _limits.max_exact) {
      return false;
    }
    containers::TrackedStrings tails{_spellings.get_allocator()};
    tails.reserve(runes.size());
    for (auto rune : runes) {
      if (IsSurrogate(rune)) {
        return false;
      }
      containers::OwnedString tail{tails.get_allocator()};
      AppendRune(tail, rune, _bytes);
      tails.push_back(std::move(tail));
    }
    auto crossed = Cross({_spellings.begin() + first, _spellings.end()},
                         View(tails), {}, _spellings.get_allocator());
    _spellings.Truncate(first);
    _spellings.Append(std::move(crossed));
    _tokens.back().end = static_cast<uint32_t>(_spellings.size());
    return true;
  }

  bool Wildcard(Unit unit, bool dot_nl) {
    if (_end) {
      return false;
    }
    _tokens.push_back({
      .unit = unit,
      .dot_nl = dot_nl,
      .end = static_cast<uint32_t>(_spellings.size()),
    });
    return true;
  }

  size_t _n;
  byte_type _boundary;
  bool _bytes;
  TrackedVector<Token> _tokens;
  containers::TrackedStrings _spellings;
  GramQueryLimits _limits;
  bool _end{false};
};

}  // namespace

re2::RE2::Options RegexpOptions(RegexpSyntax syntax, bool bytes,
                                TrackedAllocator<> alloc) {
  re2::RE2::Options options;
  options.set_log_errors(false);
  options.set_max_mem(int64_t{256} << 20);
  options.set_memory(Re2Memory(alloc));
  if (syntax == RegexpSyntax::PosixEre) {
    options.set_posix_syntax(true);
    options.set_one_line(true);
  }
  if (bytes) {
    options.set_encoding(re2::RE2::Options::EncodingLatin1);
  }
  return options;
}

GramPlan ExtractGramQuery(bytes_view pattern, RegexpSyntax syntax,
                          size_t gram_size, byte_type boundary,
                          const GramQueryLimits& limits, bool bytes,
                          TrackedAllocator<> alloc) {
  SDB_ASSERT(gram_size != 0);
  SDB_ASSERT(boundary >= kFirstByteNotInUtf8);
  const auto tree = ParseTree(pattern, syntax, bytes, alloc);
  if (!tree) {
    return {.query = GramQuery{alloc, Kind::None}};
  }
  if (auto plan = LikeShape{gram_size, boundary, bytes, alloc}.Extract(
        tree.get(), limits)) {
    return *std::move(plan);
  }
  return {.query = Extractor{gram_size, boundary, limits, bytes, alloc}.Extract(
            tree.get())};
}

size_t LeafCount(const GramQuery& query) noexcept { return Leaves(*query); }

std::string ToString(const GramQuery& query) {
  std::string out;
  Append(out, *query);
  return out;
}

}  // namespace irs
