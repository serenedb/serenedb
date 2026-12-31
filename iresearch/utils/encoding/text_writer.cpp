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

#include "iresearch/utils/encoding/text_writer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kLeastText = 512;
inline constexpr size_t kUnitBytes = size_t{1} << 17;
inline constexpr double kLeastSample = 1 << 16;
inline constexpr double kMostSample = 1 << 22;
inline constexpr size_t kPartStep = 37;
inline constexpr size_t kLanes = 4;
inline constexpr size_t kRunsAtOnce = 16;
inline constexpr size_t kLeastRun = 512;
inline constexpr size_t kMostRun = 16384;
inline constexpr size_t kAhead = 8;
inline constexpr uint32_t kCodeBits = kCodeSpace - 1;
inline constexpr double kRawShare = 0.97;
inline constexpr size_t kLeastShaped = 4;

size_t DropEnds(byte_type* text, size_t size) noexcept {
  size_t kept = 0;
  for (size_t at = 0; at != size; ++at) {
    if (text[at] != kTextEnd) {
      text[kept++] = text[at];
    } else if (kept != 0 && text[kept - 1] != kTextEnd) {
      text[kept++] = kTextEnd;
    }
  }
  if (kept != 0 && text[kept - 1] != kTextEnd) {
    text[kept++] = kTextEnd;
  }
  return kept;
}

template<typename Used>
void SortByCount(std::vector<Used>& used) {
  std::vector<uint64_t> keys(used.size());
  absl::c_transform(used, keys.begin(), [](const Used& piece) {
    return uint64_t{~piece.count} << 32 | piece.code;
  });
  absl::c_sort(keys);
  absl::c_transform(keys, used.begin(), [](uint64_t key) {
    return Used{static_cast<uint32_t>(~key >> 32), static_cast<uint32_t>(key)};
  });
}

}  // namespace

void TextWriter::Share(const TextInput& input, const SharePrices& prices) {
  if (input.shared.empty()) {
    _beginnings.nodes.clear();
    _beginnings.runs.assign(1, {static_cast<uint32_t>(input.texts.size()), 0});
    return;
  }
  SDB_ASSERT(input.shared.size() == input.texts.size());
  _shared.assign(input.shared.begin(), input.shared.end());
  for (size_t i = 0; i < _shared.size(); i += kPageTexts) {
    _shared[i] = 0;
  }
  _finder.Find(_shared, prices, _beginnings);
}

size_t TextWriter::MeasurePages(std::span<const std::string_view> texts) {
  const auto& [nodes, runs] = _beginnings;
  _measured.resize(PagesOf(texts.size()));
  size_t all = 0;
  auto node = static_cast<uint32_t>(nodes.size());
  uint32_t run = 0;
  for (size_t page = 0; page != _measured.size(); ++page) {
    const size_t end = std::min(texts.size(), (page + 1) * kPageTexts);
    auto& measured = _measured[page];
    measured.nodes_end = node;
    size_t bytes = 0;
    const auto add = [&](size_t size) IRS_FORCE_INLINE {
      bytes += size + (size != 0 ? 1 : 0);
    };
    for (; node != 0 && nodes[node - 1].first < end; --node) {
      const auto& own = nodes[node - 1];
      add(own.bytes - _beginnings.BytesOf(own.parent));
    }
    measured.nodes = measured.nodes_end - node;
    for (size_t i = page * kPageTexts; i != end;) {
      while (runs[run].end <= i) {
        ++run;
      }
      if (i == page * kPageTexts) {
        measured.run = run;
      }
      const size_t shared = _beginnings.BytesOf(runs[run].node);
      for (const size_t stop = std::min<size_t>(end, runs[run].end); i != stop;
           ++i) {
        add(texts[i].size() - shared);
      }
    }
    measured.bytes = bytes;
    all += bytes;
  }
  return all;
}

size_t TextWriter::TakeSample(std::span<const std::string_view> texts,
                              double share) {
  const auto& [nodes, runs] = _beginnings;
  const size_t all = MeasurePages(texts);
  const auto wanted = std::clamp(static_cast<double>(all) * share, kLeastSample,
                                 kMostSample);
  const double taken = std::min(1.0, wanted / static_cast<double>(all + 1));
  auto& [bytes, ends, order] = _sample;
  ends.clear();
  size_t size = 0;
  for (size_t page = 0; page != _measured.size(); ++page) {
    const auto& measured = _measured[page];
    const auto most = static_cast<size_t>(
      std::ceil(static_cast<double>(measured.bytes) * taken));
    const size_t first = page * kPageTexts;
    const size_t parts =
      measured.nodes + std::min(texts.size() - first, kPageTexts);
    const size_t begin = size;
    size_t here = 0;
    uint32_t run = measured.run;
    size_t at = page * kPartStep % parts;
    for (size_t i = 0; i != parts && here < most; ++i) {
      std::string_view text;
      if (at < measured.nodes) {
        const auto& own = nodes[measured.nodes_end - 1 - at];
        text = texts[own.first].substr(0, own.bytes);
        text.remove_prefix(_beginnings.BytesOf(own.parent));
      } else {
        const size_t row = first + at - measured.nodes;
        while (runs[run].end <= row) {
          ++run;
        }
        text = texts[row];
        text.remove_prefix(_beginnings.BytesOf(runs[run].node));
      }
      if (++at == parts) {
        at = 0;
        run = measured.run;
      }
      if (text.empty()) {
        continue;
      }
      if (size + text.size() + kTextSlack > bytes.size()) {
        bytes.resize(2 * bytes.size() + text.size() + kTextSlack);
      }
      auto* const to = bytes.data() + size;
      std::memcpy(to, text.data(), text.size());
      to[text.size()] = kTextEnd;
      size += _holds_ends ? DropEnds(to, text.size()) : text.size() + 1;
      here += text.size() + 1;
    }
    if (size != begin) {
      ends.push_back(static_cast<uint32_t>(size));
    }
  }
  bytes.resize(size + kTextSlack);
  std::memset(bytes.data() + size, kTextEnd, kTextSlack);
  const size_t chunks = ends.size();
  size_t step = static_cast<size_t>(static_cast<double>(chunks) * 0.618034) | 1;
  while (chunks != 0 && std::gcd(step, chunks) != 1) {
    ++step;
  }
  order.resize(chunks);
  for (size_t i = 0, at = 0; i != chunks; ++i, at = (at + step) % chunks) {
    order[i] = static_cast<uint32_t>(at);
  }
  return all;
}

size_t TextWriter::Stage(std::span<const std::string_view> texts,
                         size_t& page) {
  const auto& nodes = _beginnings.nodes;
  const size_t pages = PagesOf(texts.size());
  size_t staged = 0;
  const auto add = [&](std::string_view text) {
    _parts.push_back({static_cast<uint32_t>(text.size()), 0});
    if (text.empty()) {
      return;
    }
    auto* const to = _staged.data() + staged;
    std::memcpy(to, text.data(), text.size());
    if (_holds_ends) {
      staged += TakeEndsOut(to, text.size());
      return;
    }
    to[text.size()] = kTextEnd;
    staged += text.size() + 1;
  };
  for (; page != pages && staged < kUnitBytes; ++page) {
    const size_t first = page * kPageTexts;
    const size_t end = std::min(texts.size(), first + kPageTexts);
    const uint32_t after =
      page == 0 ? static_cast<uint32_t>(nodes.size()) : _pages.back().node;
    uint32_t node = after;
    size_t room = 0;
    while (node != 0 && nodes[node - 1].first < end) {
      --node;
      room += nodes[node].bytes + 1;
    }
    for (size_t i = first; i != end; ++i) {
      room += texts[i].size() + 1;
    }
    if (staged + room + kTextSlack > _staged.size()) {
      _staged.resize(std::max(staged + room + kTextSlack, 2 * _staged.size()));
    }
    for (uint32_t i = node; i != after; ++i) {
      const auto& own = nodes[i];
      add(texts[own.first].substr(0, own.bytes)
            .substr(_beginnings.BytesOf(own.parent)));
    }
    const auto run = static_cast<uint32_t>(_runs.size());
    for (size_t i = first; i != end;) {
      while (_beginnings.runs[_open_run].end <= i) {
        ++_open_run;
      }
      const auto& open = _beginnings.runs[_open_run];
      const size_t stop = std::min<size_t>(end, open.end);
      const uint32_t shared = _beginnings.BytesOf(open.node);
      _runs.push_back({static_cast<uint32_t>(stop - first),
                       open.node == 0 ? 0 : open.node - node});
      for (; i != stop; ++i) {
        if (i + kAhead < texts.size()) {
          __builtin_prefetch(texts[i + kAhead].data() + shared);
        }
        add(texts[i].substr(shared));
      }
    }
    _pages.push_back(
      {node, after - node, run, static_cast<uint32_t>(_runs.size()) - run});
  }
  std::memset(_staged.data() + staged, kTextEnd, kTextSlack);
  return staged;
}

size_t TextWriter::TakeEndsOut(byte_type* text, size_t size) {
  const auto part = static_cast<uint32_t>(_parts.size() - 1);
  size_t kept = 0;
  for (size_t at = 0; at != size;) {
    const auto* const found = static_cast<const byte_type*>(
      std::memchr(text + at, kTextEnd, size - at));
    size_t end = found ? static_cast<size_t>(found - text) : size;
    if (end != at) {
      std::memmove(text + kept, text + at, end - at);
      kept += end - at;
      text[kept++] = kTextEnd;
      at = end;
    }
    while (end != size && end - at != kLongestPiece && text[end] == kTextEnd) {
      ++end;
    }
    if (end != at) {
      _ends.push_back({part, static_cast<uint32_t>(at),
                       static_cast<uint32_t>(end - at)});
      at = end;
    }
  }
  return kept;
}

void TextWriter::Parse(size_t bytes) {
  const auto* const text = _staged.data();
  const size_t run_bytes =
    std::clamp<size_t>(bytes / (8 * kLanes), kLeastRun, kMostRun);
  for (size_t from = 0; from != bytes;) {
    _parsing.clear();
    const size_t begin = from;
    while (from != bytes && _parsing.size() != kRunsAtOnce) {
      const size_t least = std::min(from + run_bytes, bytes) - 1;
      const auto* const end = static_cast<const byte_type*>(
                                std::memchr(text + least, kTextEnd,
                                            bytes - least)) +
                              1;
      _parsing.push_back({text + from, end, nullptr, nullptr});
      from = static_cast<size_t>(end - text);
    }
    auto* const codes = RoomFor(_parsed, from - begin + 16);
    for (auto& run : _parsing) {
      run.begin = run.out = codes + (run.at - text - begin);
    }
    _learner.Parse(_parsing);
    Compact();
  }
}

void TextWriter::Compact() {
  using Codes = simd::Vec<uint16_t, 16>;
  size_t room = _code_count + 16;
  for (const auto& run : _parsing) {
    room += static_cast<size_t>(run.out - run.begin);
  }
  if (room > _codes.size()) {
    _codes.resize(std::max(room, 2 * _codes.size()));
  }
  auto* out = _codes.data() + _code_count;
  const auto* begin = out;
  for (const auto& run : _parsing) {
    for (const auto* code = run.begin; code < run.out;) {
      const auto block = simd::Load<Codes>(code);
      const uint32_t last =
        simd::MoveMask(std::bit_cast<simd::I16x16>(block) < 0);
      simd::Store(out, block & static_cast<uint16_t>(kCodeBits));
      const auto taken = last == 0 ? 16 : std::countr_zero(last) + 1;
      out += taken;
      code += taken;
      if (last != 0) {
        _filled.push_back(static_cast<uint32_t>(out - begin));
        begin = out;
      }
    }
  }
  _code_count = static_cast<size_t>(out - _codes.data());
}

void TextWriter::CountParts() {
  size_t next = 0;
  for (auto& part : _parts) {
    part.pieces = part.bytes == 0 ? 0 : _filled[next++];
  }
  SDB_ASSERT(next == _filled.size());
}

bool TextWriter::Cut(std::span<const std::string_view> texts,
                     const TextConfig& config, const PiecePool& pool) {
  _pages.clear();
  _runs.clear();
  _parts.clear();
  _filled.clear();
  _ends.clear();
  _open_run = 0;
  _code_count = 0;
  const size_t all = TakeSample(texts, config.learn.share);
  if (pool.Size() == 0) {
    _learner.Start(_sample, all);
  } else {
    _learner.Continue(pool.Latest(), _sample, all, config.learn);
  }
  for (size_t page = 0; page != PagesOf(texts.size());) {
    Parse(Stage(texts, page));
  }
  NameUnseen();
  if (_holds_ends) {
    PutEndsBack();
  } else {
    CountParts();
  }
  return _code_count != 0;
}

void TextWriter::NameUnseen() {
  const std::span codes{_codes.data(), _code_count};
  _named.Clear();
  if (absl::c_none_of(codes,
                      [](uint16_t code) { return code >= kUnseenBytes; })) {
    return;
  }
  const auto known = static_cast<uint32_t>(_learner.Pieces().Size());
  std::array<uint16_t, 256> names{};
  for (auto& code : codes) {
    if (code < kUnseenBytes) {
      continue;
    }
    auto& name = names[code - kUnseenBytes];
    if (name == 0) {
      name = static_cast<uint16_t>(
        known + 1 +
        _named.Add(PieceOf(static_cast<byte_type>(code - kUnseenBytes)), 1));
    }
    code = name - 1;
  }
}

void TextWriter::PutEndsBack() {
  Piece ends;
  std::memset(&ends, kTextEnd, sizeof(ends));
  const auto known = static_cast<uint32_t>(_learner.Pieces().Size());
  std::array<uint32_t, kLongestPiece + 1> names{};
  ScratchVector<uint16_t> codes(_code_count + _ends.size() + 16);
  auto* out = codes.data();
  const auto* from = _codes.data();
  const auto* filled = _filled.data();
  const auto take = [&](PagePart& part) {
    const uint32_t pieces = *filled++;
    out = std::copy_n(from, pieces, out);
    from += pieces;
    part.pieces += pieces;
  };
  auto next = _ends.begin();
  for (uint32_t i = 0; i != _parts.size(); ++i) {
    auto& part = _parts[i];
    uint32_t at = 0;
    for (; next != _ends.end() && next->part == i; ++next) {
      if (next->at != at) {
        take(part);
      }
      auto& name = names[next->size];
      if (name == 0) {
        name = known + _named.Add(ends, next->size);
      }
      *out++ = static_cast<uint16_t>(name);
      ++part.pieces;
      at = next->at + next->size;
    }
    if (at != part.bytes) {
      take(part);
    }
  }
  _code_count = static_cast<size_t>(out - codes.data());
  _codes = std::move(codes);
}

TextWriter::CodeBits TextWriter::CountUses() {
  _uses.assign(_learner.Pieces().Size() + _named.Size(), 0);
  for (const uint16_t code : std::span{_codes.data(), _code_count}) {
    ++_uses[code];
  }
  _used.clear();
  const auto all = static_cast<double>(_code_count);
  double least = 0;
  for (uint32_t code = 0; code != _uses.size(); ++code) {
    if (_uses[code] != 0) {
      _used.push_back({_uses[code], code});
      least += _uses[code] * std::log2(all / _uses[code]);
    }
  }
  return {all * static_cast<double>(std::bit_width(_used.size() - 1)), least};
}

void TextWriter::Number(const TextConfig& config, const CodeBits& bits,
                        PiecePool& pool) {
  const double most = config.binned * bits.fixed;
  _book.SetFixed(_used.size());
  SortByCount(_used);
  if (_used.size() > kMostBins && bits.least < most) {
    std::vector<uint32_t> counts(_used.size());
    absl::c_transform(_used, counts.begin(),
                      [](const Used& used) { return used.count; });
    CodeBook binned;
    if (binned.SetBins(counts) < most) {
      _book = binned;
    }
  }
  const auto& learned = _learner.Pieces();
  PieceList pieces;
  pieces.bytes.reserve(_used.size());
  pieces.sizes.reserve(_used.size());
  for (const auto& used : _used) {
    const bool known = used.code < learned.Size();
    const auto& from = known ? learned : _named;
    const size_t at = known ? used.code : used.code - learned.Size();
    pieces.Add(from.bytes[at], from.sizes[at]);
  }
  std::vector<uint32_t> ids(_used.size());
  PieceList fresh;
  std::vector<uint32_t> fresh_ranks;
  for (uint32_t rank = 0; rank != ids.size(); ++rank) {
    const uint32_t place = _learner.PlaceInKnown(_used[rank].code);
    if (place != PieceLearner::kFresh) {
      ids[rank] = pool.LatestIds()[place];
    } else {
      fresh.Add(pieces.bytes[rank], pieces.sizes[rank]);
      fresh_ranks.push_back(rank);
    }
  }
  std::vector<uint32_t> fresh_ids(fresh.Size());
  pool.Add(fresh, fresh_ids);
  for (size_t i = 0; i != fresh_ids.size(); ++i) {
    ids[fresh_ranks[i]] = fresh_ids[i];
  }
  _classes.assign(pool.Size(), 0);
  for (size_t rank = 0; rank != ids.size(); ++rank) {
    _classes[ids[rank]] = static_cast<uint8_t>(
      _book.BinOf(static_cast<uint16_t>(rank)) + 1);
  }
  std::array<uint16_t, kMostBins + 1> next{};
  for (size_t bin = 0; bin != _book.Bins(); ++bin) {
    next[bin + 1] = _book.FirstCode(bin);
  }
  _code_of.resize(pool.Size());
  for (size_t id = 0; id != _classes.size(); ++id) {
    if (_classes[id] != 0) {
      _code_of[id] = next[_classes[id]]++;
    }
  }
  _final.resize(_uses.size());
  for (size_t rank = 0; rank != ids.size(); ++rank) {
    _final[_used[rank].code] = _code_of[ids[rank]];
  }
  pool.SetLatest(std::move(pieces), std::move(ids));
}

void TextWriter::WriteSizes(TextForm form,
                            std::span<const std::string_view> texts,
                            Buffer& out) {
  out.push_back(static_cast<byte_type>(form));
  std::vector<uint64_t> bytes;
  bytes.reserve(PagesOf(texts.size()) + 1);
  std::vector<uint32_t> sizes(texts.size());
  uint64_t end = 0;
  for (size_t i = 0; i != texts.size(); ++i) {
    if (i % kPageTexts == 0) {
      bytes.push_back(end);
    }
    sizes[i] = static_cast<uint32_t>(texts[i].size());
    end += texts[i].size();
  }
  bytes.push_back(end);
  WritePackedLine(bytes, out);
  _numbers.Write<uint32_t>({.values = sizes}, out);
}

size_t TextWriter::WriteRaw(std::span<const std::string_view> texts,
                            size_t bytes, Buffer& out) {
  WriteSizes(TextForm::Raw, texts, out);
  const size_t front = out.size();
  auto* to = Grow(out, bytes);
  for (const auto text : texts) {
    std::memcpy(to, text.data(), text.size());
    to += text.size();
  }
  return front;
}

size_t TextWriter::WritePieces(std::span<const std::string_view> texts,
                               const PiecePool& pool, Buffer& out) {
  WriteSizes(TextForm::Pieces, texts, out);
  const size_t front = out.size();
  WriteVarint(pool.Size(), [&](byte_type byte) { out.push_back(byte); });
  _numbers.Write<uint8_t>({.values = _classes}, out);
  _book.Write(out);
  _data.clear();
  std::vector<uint64_t> starts{0};
  starts.reserve(_pages.size() + 1);
  std::vector<uint32_t> parents;
  const auto* parts = _parts.data();
  auto* codes = _codes.data();
  for (size_t page = 0; page != _pages.size(); ++page) {
    const auto& [node, node_count, run, run_count] = _pages[page];
    const size_t in_page =
      std::min(kPageTexts, texts.size() - page * kPageTexts);
    parents.clear();
    for (uint32_t i = 0; i != node_count; ++i) {
      const uint32_t parent = _beginnings.nodes[node + i].parent;
      parents.push_back(parent == 0 ? 0 : parent - node);
    }
    const std::span in_parts{parts, node_count + in_page};
    size_t count = 0;
    for (const auto& part : in_parts) {
      count += part.pieces;
    }
    for (size_t i = 0; i != count; ++i) {
      codes[i] = _final[codes[i]];
    }
    WriteTextPage({.parents = parents,
                   .runs = std::span{_runs}.subspan(run, run_count),
                   .parts = in_parts,
                   .codes = {codes, count}},
                  _book, _data);
    starts.push_back(_data.size());
    parts += in_parts.size();
    codes += count;
  }
  WritePackedLine(starts, out);
  out.insert(out.end(), _data.begin(), _data.end());
  return front;
}

size_t TextWriter::WriteFields(const TextInput& input, const TextShape& shape,
                               const TextConfig& config, PiecePool& pool,
                               Buffer& out) {
  const auto texts = input.texts;
  WriteSizes(TextForm::Fields, texts, out);
  const size_t front = out.size();
  const auto& others = _fields.others;
  std::vector<uint8_t> any(others.empty() ? 0 : texts.size());
  std::vector<std::string_view> rest;
  std::vector<uint32_t> shared;
  size_t bytes = 0;
  size_t behind = 0;
  for (const uint32_t other : others) {
    any[other] = 1;
    rest.push_back(texts[other]);
    bytes += texts[other].size();
    if (!input.shared.empty()) {
      const auto between = input.shared.subspan(behind, other + 1 - behind);
      shared.push_back(rest.size() == 1 ? 0 : *absl::c_min_element(between));
      behind = other + 1;
    }
  }
  WriteRowSet(others, texts.size(), out);
  WriteShape(shape, out);
  for (size_t i = 0; i != shape.fields.size(); ++i) {
    auto& values = _fields.fields[i];
    for (const uint32_t other : others) {
      values[other] = other == 0 ? 0 : values[other - 1];
    }
    if (shape.fields[i].Narrow()) {
      const std::vector<uint32_t> narrow{values.begin(), values.end()};
      _numbers.Write<uint32_t>({.values = narrow, .any = any}, out);
    } else {
      _numbers.Write<uint64_t>({.values = values, .any = any}, out);
    }
  }
  if (!rest.empty()) {
    Write({.texts = rest,
           .shared = shared,
           .bytes = bytes,
           .holds_ends = input.holds_ends},
          config, pool, out);
  }
  return front;
}

size_t TextWriter::Write(const TextInput& input, const TextConfig& config,
                         PiecePool& pool, Buffer& out) {
  const auto texts = input.texts;
  const auto bytes = input.bytes;
  SDB_ASSERT(!texts.empty());
  _holds_ends = input.holds_ends;
  if (bytes < kLeastText) {
    return WriteRaw(texts, bytes, out);
  }
  if (const auto shape = config.shapes ? ShapeOf(texts) : std::nullopt;
      shape &&
      ReadFields(*shape, texts, texts.size() / kLeastShaped, _fields)) {
    return WriteFields(input, *shape, config, pool, out);
  }
  Share(input, config.prices);
  if (!Cut(texts, config, pool)) {
    return WriteRaw(texts, bytes, out);
  }
  const auto bits = CountUses();
  if (std::min(bits.fixed, bits.least) >
      kRawShare * 8 * static_cast<double>(bytes)) {
    return WriteRaw(texts, bytes, out);
  }
  Number(config, bits, pool);
  return WritePieces(texts, pool, out);
}

}  // namespace irs::encoding
