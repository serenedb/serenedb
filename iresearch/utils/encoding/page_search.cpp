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

#include "iresearch/utils/encoding/page_search.hpp"

#include <algorithm>
#include <bit>

namespace irs::encoding {
namespace {

bool Has(const PageSearch::Mask& mask, size_t bit) noexcept {
  return (mask[bit / 64] >> bit % 64 & 1) != 0;
}

void Add(PageSearch::Mask& mask, size_t bit) noexcept {
  mask[bit / 64] |= uint64_t{1} << bit % 64;
}

}  // namespace

PageSearch::Look PageSearch::LookAt(const byte_type* page, size_t texts,
                                    const PieceTable& table,
                                    const PieceSearch& search) {
  if (search.Nowhere()) {
    return Look::Nowhere;
  }
  if (search.Everywhere()) {
    return Look::Everywhere;
  }
  const PageCodes stored{page, texts};
  const size_t count = stored.Count();
  auto* const codes = RoomFor(_codes, count + kCodeChunk + 64);
  for (size_t chunk = 0; chunk * kCodeChunk < count; ++chunk) {
    table.Codes().Unpack(stored[chunk], stored.CodesIn(chunk),
                         codes + chunk * kCodeChunk);
  }
  constexpr size_t kBits = CodeSet::kTogether;
  _words = (count + kBits - 1) / kBits;
  auto* const wanted = RoomFor(_wanted, _words);
  search.Find(codes, count, wanted);
  size_t some = 0;
  for (size_t word = 0; word != _words; ++word) {
    some += static_cast<size_t>(std::popcount(wanted[word]));
  }
  if (some == 0) {
    return Look::Nowhere;
  }
  if (some > count / kBits) {
    return Look::Everywhere;
  }
  _page.emplace(Page{.bytes = page,
                     .stored = stored,
                     .search = search,
                     .codes = codes,
                     .count = count,
                     .of_nodes = stored.CodesBefore(stored.Head().nodes)});
  _ends_in_nodes.reset();
  _node_sizes.reset();
  _passing = 0;
  return NextThatMatters(0) < count ? Look::Somewhere : Look::Nowhere;
}

size_t PageSearch::NextThatMatters(size_t from) noexcept {
  const auto& page = *_page;
  constexpr size_t kBits = CodeSet::kTogether;
  for (size_t word = from / kBits; word != _words; ++word) {
    uint32_t bits = _wanted[word];
    if (word == from / kBits) {
      bits &= ~uint32_t{0} << from % kBits;
    }
    for (; bits != 0; bits &= bits - 1) {
      const size_t at =
        word * kBits + static_cast<size_t>(std::countr_zero(bits));
      if (at < page.count && Matters(page, at)) {
        return at;
      }
    }
  }
  return page.count;
}

bool PageSearch::Judge(std::span<const uint32_t> sizes, Mask& found) {
  const auto& page = *_page;
  _parts.Open(page.bytes, sizes);
  _holding = {};
  _judged = {};
  Part next{};
  for (size_t at = NextThatMatters(0); at != page.count;
       at = NextThatMatters(next.code)) {
    const auto part = PartOf(page, next, at);
    Judged own;
    if (part.part < _parts.nodes) {
      own = JudgeNode(page, part);
      if (own.open != 0) {
        return false;
      }
    } else {
      const size_t text = part.part - _parts.nodes;
      const size_t parent = _parts.NodeOfRun(_parts.RunOf(text));
      own = JudgePart(page, part, OpenBefore(page, part, parent));
      if (own.found) {
        Add(found, text);
      }
    }
    next = {.part = std::min(part.part + 1, _parts.count - 1),
            .code = std::max(own.end, at + 1)};
  }
  PassOn(found);
  return page.search.Exact() || (found[0] | found[1]) == 0;
}

uint32_t PageSearch::NodeSizes(const Page& page) noexcept {
  if (!_node_sizes) {
    _node_sizes = page.stored.NodeSizes();
  }
  return *_node_sizes;
}

uint32_t PageSearch::OpenInNodes(const Page& page) noexcept {
  if (!_ends_in_nodes) {
    uint32_t ends = 0;
    for (size_t at = 0; at != page.of_nodes; ++at) {
      ends |= page.MarkAt(at).ends;
    }
    _ends_in_nodes = ends;
  }
  return *_ends_in_nodes | _passing;
}

bool PageSearch::Goes(const Page& page, size_t at, uint32_t open,
                      bool from_start) noexcept {
  uint32_t bytes = 0;
  for (; open != 0 && at != page.count; ++at) {
    const auto mark = page.MarkAt(at);
    if ((open & mark.finishes) != 0) {
      return true;
    }
    open = (open & mark.rests) << mark.size;
    bytes += mark.size;
    if (open != 0 && at < page.of_nodes &&
        (!from_start || (NodeSizes(page) >> bytes & 1) != 0)) {
      _passing |= open;
      if ((open & page.search.WantedEnds()) != 0) {
        return true;
      }
    }
  }
  return false;
}

bool PageSearch::Matters(const Page& page, size_t at) noexcept {
  const auto mark = page.MarkAt(at);
  const bool in_node = at < page.of_nodes;
  if ((mark.finishes & PieceSearch::kWithin) != 0 ||
      (in_node && (mark.ends & page.search.WantedEnds()) != 0) ||
      Goes(page, at + 1, mark.ends, false)) {
    return true;
  }
  if (mark.rests == 0) {
    return false;
  }
  const uint32_t before = at == 0 ? 0U : page.MarkAt(at - 1).ends;
  if (Goes(page, at, before & mark.rests, false)) {
    return true;
  }
  return page.of_nodes != 0 && (in_node || Goes(page, at, mark.rests, true)) &&
         Goes(page, at, OpenInNodes(page) & mark.rests, true);
}

PageSearch::Part PageSearch::PartOf(const Page& page, const Part& from,
                                    size_t code) const noexcept {
  const auto& ends = _parts.ends;
  auto [part, first] = from;
  for (size_t next = (part / kAnchorParts + 1) * kAnchorParts;
       next < _parts.count; next += kAnchorParts) {
    const size_t before = page.stored.CodesBefore(next);
    if (before > code) {
      break;
    }
    part = next;
    first = before;
  }
  uint32_t byte = ends[part];
  for (size_t at = first; at != code; ++at) {
    byte += page.MarkAt(at).size;
  }
  while (part + 1 != _parts.count && ends[part + 1] <= byte) {
    ++part;
  }
  while (byte > ends[part] && code != first) {
    byte -= page.MarkAt(--code).size;
  }
  return {part, code};
}

size_t PageSearch::FirstCode(const Page& page, size_t part) const noexcept {
  const size_t anchor = part / kAnchorParts * kAnchorParts;
  size_t code = page.stored.CodesBefore(anchor);
  for (uint32_t byte = _parts.ends[anchor];
       byte < _parts.ends[part] && code != page.count; ++code) {
    byte += page.MarkAt(code).size;
  }
  return code;
}

PageSearch::Judged PageSearch::JudgePart(const Page& page, const Part& part,
                                         uint32_t open) const noexcept {
  const uint32_t end = _parts.ends[part.part + 1];
  open |= PieceSearch::kWithin;
  uint32_t found = 0;
  size_t code = part.code;
  for (uint32_t byte = _parts.ends[part.part]; byte < end && code != page.count;
       ++code) {
    const auto mark = page.MarkAt(code);
    found |= open & mark.finishes;
    open = (open & mark.rests) << mark.size | mark.ends | PieceSearch::kWithin;
    byte += mark.size;
  }
  return {code, open & ~PieceSearch::kWithin, found != 0};
}

PageSearch::Judged PageSearch::JudgeNode(const Page& page, const Part& node) {
  const auto own =
    JudgePart(page, node, OpenBefore(page, node, _parts.ParentOf(node.part)));
  _open[node.part] = own.open;
  Add(_judged, node.part);
  if (own.found) {
    Add(_holding, node.part);
  }
  return own;
}

uint32_t PageSearch::OpenBefore(const Page& page, const Part& part,
                                size_t parent) {
  const bool empty = _parts.ends[part.part] == _parts.ends[part.part + 1];
  if (parent == 0 || (!empty && page.MarkAt(part.code).rests == 0)) {
    return 0;
  }
  const size_t node = parent - 1;
  if (!Has(_judged, node)) {
    JudgeNode(page, {node, FirstCode(page, node)});
  }
  return _open[node];
}

void PageSearch::PassOn(Mask& found) noexcept {
  if ((_holding[0] | _holding[1]) == 0) {
    return;
  }
  for (size_t node = 0; node != _parts.nodes; ++node) {
    const size_t parent = _parts.ParentOf(node);
    if (parent != 0 && Has(_holding, parent - 1)) {
      Add(_holding, node);
    }
  }
  size_t text = 0;
  for (size_t run = 0; run != _parts.runs; ++run) {
    const size_t parent = _parts.NodeOfRun(run);
    const size_t end = _parts.run_ends[run];
    if (parent != 0 && Has(_holding, parent - 1)) {
      for (; text != end; ++text) {
        Add(found, text);
      }
    }
    text = end;
  }
}

}  // namespace irs::encoding
