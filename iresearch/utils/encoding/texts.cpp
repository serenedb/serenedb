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

#include "iresearch/utils/encoding/texts.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <span>

#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kCopyStep = 32;

void Copy(const char* from, size_t size, char* to) noexcept {
  for (size_t at = 0; at < size; at += kCopyStep) {
    std::memcpy(to + at, from + at, kCopyStep);
  }
}

void EndsOf(std::span<const uint32_t> sizes, uint32_t* ends,
            uint32_t most = std::numeric_limits<uint32_t>::max()) noexcept {
  uint32_t end = 0;
  ends[0] = 0;
  for (size_t i = 0; i != sizes.size(); ++i) {
    end += std::min(sizes[i], most);
    ends[i + 1] = end;
  }
}

}  // namespace

struct Texts::Others {
  std::span<const uint16_t> In(size_t block) {
    if (block != listed) {
      listed = block;
      const auto& place = places.At(block);
      before = place.before;
      count = places->List(block, place, rows.data());
    }
    return {rows.data(), count};
  }

  std::string_view Read(size_t text) {
    if (const size_t wanted = text / kPageTexts; wanted != page) {
      page = wanted;
      texts.Read(page, RoomFor(bytes, texts.BytesIn(page) + kReadRoom),
                 ends.data());
    }
    const size_t at = text % kPageTexts;
    return {bytes.data() + ends[at], ends[at + 1] - ends[at]};
  }

  RowSetWalk places;
  size_t listed = ~size_t{0};
  size_t before = 0;
  size_t count = 0;
  std::array<uint16_t, kListRoom> rows;
  Texts texts;
  size_t page = ~size_t{0};
  ScratchVector<char> bytes;
  std::array<uint32_t, kPageTexts + 1> ends;
};

Texts::Texts() = default;
Texts::Texts(Texts&&) noexcept = default;
Texts::~Texts() = default;

void Texts::OpenSizes(PartCursor& in, size_t texts) {
  _size = texts;
  _form = static_cast<TextForm>(in.ReadByte());
  CheckPart(_form <= TextForm::Fields);
  _bytes.Open(in, Pages() + 1);
  _sizes.emplace(OpenNumbers<uint32_t>(in, texts));
}

void Texts::OpenTexts(PartCursor& in, const PoolView& pool,
                      PieceTables* tables) {
  if (_form == TextForm::Raw) {
    _data = in.Take(Bytes());
    return;
  }
  if (_form == TextForm::Fields) {
    OpenFields(in, pool);
    return;
  }
  _visible = in.ReadVarint();
  if (_visible > pool.Size()) [[unlikely]] {
    PartErrors::Throw("its pool of pieces is incomplete");
  }
  _pool = &pool;
  _tables = tables;
  _kinds = OpenNumbers<uint8_t>(in, _visible);
  _codes.Open(in);
  _starts.Open(in, Pages() + 1);
  _data = in.Take(_starts[Pages()]);
}

void Texts::OpenFields(PartCursor& in, const PoolView& pool) {
  RowSetWalk others;
  others.Open(in, _size);
  _fields.Open(in, _size);
  if (others->Size() != 0) {
    _others = std::make_unique<Others>();
    _others->places = others;
    _others->texts.OpenSizes(in, others->Size());
    _others->texts.OpenTexts(in, pool);
  }
}

void Texts::ReadFields(size_t page, char* out, uint32_t* ends, size_t bytes) {
  const std::span sizes{Sizes(page), TextsIn(page)};
  const size_t size = _fields.BeginningFor(bytes);
  EndsOf(sizes, ends,
         static_cast<uint32_t>(std::min<size_t>(
           std::max(size, bytes), std::numeric_limits<uint32_t>::max())));
  const size_t first = page * kPageTexts;
  const auto others =
    _others ? _others->In(first / kBlockRows) : std::span<const uint16_t>{};
  const size_t from = first % kBlockRows;
  auto other = std::lower_bound(others.begin(), others.end(), from);
  const auto end = std::lower_bound(other, others.end(), from + sizes.size());
  if (other == end) {
    _fields.Read(first, sizes.size(), size, out);
    return;
  }
  auto* const flat = RoomFor(_one, sizes.size() * size + 2 * kCopyStep);
  _fields.Read(first, sizes.size(), size, flat);
  size_t next = _others->before + static_cast<size_t>(other - others.begin());
  size_t done = 0;
  for (; other != end; ++other) {
    const size_t at = *other - from;
    Copy(flat + done * size, (at - done) * size, out + ends[done]);
    const auto text = _others->Read(next++);
    Copy(text.data(), ends[at + 1] - ends[at], out + ends[at]);
    done = at + 1;
  }
  Copy(flat + done * size, (sizes.size() - done) * size, out + ends[done]);
}

std::string_view Texts::ReadField(size_t text) {
  if (_others && _others->places->Contains(text)) {
    return _others->texts.ReadOne(_others->places->Rank(text));
  }
  auto* const out = RoomFor(_one, _fields.TextSize() + kCopyStep);
  _fields.ReadOne(text, out);
  return {out, _fields.TextSize()};
}

std::optional<PieceSearch> Texts::SearchFor(
  std::shared_ptr<const NeedleMarks> needle) {
  if (_form != TextForm::Pieces || needle->Everywhere()) {
    return std::nullopt;
  }
  return std::optional<PieceSearch>{std::in_place, std::move(needle), Table()};
}

bool Texts::Find(size_t page, const PieceSearch& search,
                 PageSearch::Mask& found) {
  found = {};
  const auto look =
    Search().LookAt(_data + _starts[page], TextsIn(page), Table(), search);
  return look == PageSearch::Look::Nowhere ||
         (look == PageSearch::Look::Somewhere &&
          Search().Judge({Sizes(page), TextsIn(page)}, found));
}

const PieceTable& Texts::Table() {
  if (_table) {
    return *_table;
  }
  if (_tables) {
    _table = _tables->FindTable();
    _table_was_kept = _table != nullptr;
  }
  if (!_table) {
    ScratchVector<uint8_t> classes(BlocksOf(_visible) * kBlockRows);
    for (size_t block = 0; block != BlocksOf(_visible); ++block) {
      _kinds->Read(block, classes.data() + block * kBlockRows);
    }
    auto table = std::make_shared<PieceTable>();
    table->Build(*_pool, {classes.data(), _visible}, _codes);
    _table = std::move(table);
    if (_tables) {
      _tables->Keep(_table);
    }
  }
  return *_table;
}

const PieceRows& Texts::Rows() {
  if (_rows) {
    return *_rows;
  }
  if (_tables) {
    _rows = _tables->FindRows();
  }
  if (!_rows) {
    auto rows = std::make_shared<PieceRows>();
    rows->Build(*_pool, Table());
    _rows = std::move(rows);
    if (_tables) {
      _tables->Keep(_rows);
    }
  }
  return *_rows;
}

PageSearch& Texts::Search() {
  if (!_page_search) {
    _page_search = std::make_unique<PageSearch>();
  }
  return *_page_search;
}

void Texts::EndsIn(size_t page, uint32_t* ends) {
  EndsOf({Sizes(page), TextsIn(page)}, ends);
}

const char* Texts::Stored(size_t page, uint32_t* ends) {
  const char* const texts = PlainAt(page);
  if (texts) {
    EndsIn(page, ends);
  }
  return texts;
}

bool Texts::IsAscii(size_t page) {
  if (_form != TextForm::Pieces) {
    return false;
  }
  if (!_non_ascii) {
    const auto codes = Table().NonAscii();
    auto& found = _non_ascii.emplace();
    found.any = !codes.empty();
    found.many = codes.size() > Table().Size() / 16;
    if (found.any && !found.many) {
      found.codes.Set(codes);
    }
  }
  return !_non_ascii->any ||
         (!_non_ascii->many &&
          !Search().Holds(_data + _starts[page], TextsIn(page), Table(),
                          _non_ascii->codes));
}

void Texts::Read(size_t page, char* out, uint32_t* ends, size_t bytes) {
  if (const char* const texts = Stored(page, ends)) {
    std::memcpy(out, texts, BytesIn(page));
    return;
  }
  if (_form == TextForm::Fields) {
    ReadFields(page, out, ends, bytes);
    return;
  }
  _pages.Read(_data + _starts[page], {Sizes(page), TextsIn(page)}, _codes,
              Rows(), out, ends);
}

LoneTexts& Texts::FindEach(std::span<const uint32_t> texts) {
  if (!_lone) {
    _lone = std::make_unique<LoneTexts>();
  }
  auto& lone = *_lone;
  lone.Clear();
  for (const size_t text : texts) {
    const size_t page = text / kPageTexts;
    lone.Add(_data + _starts[page], TextsIn(page), text % kPageTexts);
    (*_sizes)->Prefetch(text / kBlockRows, text % kBlockRows);
  }
  for (size_t i = 0; i != texts.size(); ++i) {
    const auto window = lone.Window(i);
    const size_t page = texts[i] / kPageTexts;
    const size_t first = (page * kPageTexts + window.first) % kBlockRows;
    std::array<uint32_t, kAnchorParts> sizes;
    _sizes->Pick(
      texts[i] / kBlockRows, window.count,
      [&](size_t k) IRS_FORCE_INLINE { return first + k; },
      [&](size_t k, uint32_t size) IRS_FORCE_INLINE { sizes[k] = size; });
    lone.Open(i, sizes.data(), _codes);
  }
  const auto& table = Table();
  lone.Find(table, _rows || _table_was_kept ? &Rows() : nullptr,
            _pool->Bytes());
  return lone;
}

std::string_view Texts::ReadOne(size_t text) {
  const char* const texts = Plain();
  if (!texts && _form == TextForm::Fields) {
    return ReadField(text);
  }
  if (!texts) {
    const auto wanted = static_cast<uint32_t>(text);
    return FindEach({&wanted, 1}).Read(0);
  }
  const size_t page = text / kPageTexts;
  const size_t at = text % kPageTexts;
  const auto* const sizes = Sizes(page);
  size_t start = _bytes[page];
  for (size_t i = 0; i != at; ++i) {
    start += sizes[i];
  }
  return {texts + start, sizes[at]};
}

void Texts::Describe(std::string& out) {
  if (_form == TextForm::Raw) {
    out += "raw(";
    (*_sizes)->Describe(out);
    out += ")";
    return;
  }
  if (_form == TextForm::Fields) {
    _fields.Describe(out);
    if (_others) {
      absl::StrAppend(&out, "+", _others->texts.Size(), "(");
      _others->texts.Describe(out);
      out += ")";
    }
    return;
  }
  absl::StrAppend(&out, "pieces", Table().Size());
  if (_codes.Binned()) {
    absl::StrAppend(&out, "coded", _codes.Bins());
  }
}

}  // namespace irs::encoding
