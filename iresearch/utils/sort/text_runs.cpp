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

#include "iresearch/utils/sort/text_runs.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/text_words.hpp"

namespace irs {
namespace {

uint32_t SharedFrom(std::string_view a, std::string_view b,
                    size_t known) noexcept {
  return static_cast<uint32_t>(
    ordering::SharedBytes(a, b, known, std::min(a.size(), b.size())));
}

template<typename Item>
class TextMerger {
 public:
  struct Cursor {
    const char* at;
    const Item* item;
    const Item* end;

    std::string_view Text() const noexcept { return {at, item->size}; }
  };

  explicit TextMerger(std::vector<Cursor> cursors)
    : _cursors{std::move(cursors)},
      _leaves{std::bit_ceil(_cursors.size())},
      _losers(_leaves) {
    std::vector<Contender> winners(2 * _leaves);
    for (uint32_t i = 0; i != _leaves; ++i) {
      winners[_leaves + i] = {.run = i < _cursors.size() ? i : kNoRun,
                              .shared = 0};
    }
    for (size_t node = _leaves - 1; node != 0; --node) {
      auto winner = winners[2 * node];
      _losers[node] = winners[2 * node + 1];
      Play(winner, _losers[node]);
      winners[node] = winner;
    }
    _winner = winners[1];
  }

  template<typename Take>
  void Run(size_t count, Take&& take) {
    for (size_t i = 0; i != count; ++i) {
      auto& cursor = _cursors[_winner.run];
      take(*cursor.item, cursor.Text(), _winner.shared);
      cursor.at += cursor.item->size;
      ++cursor.item;
      size_t node = (_leaves + _winner.run) / 2;
      if (cursor.item == cursor.end) {
        _winner.run = kNoRun;
      } else {
        _winner.shared = cursor.item->shared;
      }
      for (; node != 0; node /= 2) {
        Play(_winner, _losers[node]);
      }
    }
  }

 private:
  static constexpr uint32_t kNoRun = ~uint32_t{0};

  struct Contender {
    uint32_t run = kNoRun;
    uint32_t shared = 0;
  };

  IRS_FORCE_INLINE void Play(Contender& winner, Contender& loser) noexcept {
    if (loser.run == kNoRun) {
      return;
    }
    if (winner.run == kNoRun || winner.shared < loser.shared) {
      std::swap(winner, loser);
      return;
    }
    if (winner.shared != loser.shared) {
      return;
    }
    const auto a = _cursors[winner.run].Text();
    const auto b = _cursors[loser.run].Text();
    const uint32_t shared = SharedFrom(a, b, winner.shared);
    const bool stays =
      shared == a.size() ||
      (shared != b.size() && static_cast<unsigned char>(a[shared]) <
                               static_cast<unsigned char>(b[shared]));
    if (!stays) {
      std::swap(winner, loser);
    }
    loser.shared = shared;
  }

  std::vector<Cursor> _cursors;
  size_t _leaves;
  std::vector<Contender> _losers;
  Contender _winner;
};

}  // namespace

void TextRuns::Clear() noexcept {
  _used = 0;
  _texts = 0;
  _bytes = 0;
}

void TextRuns::Add(std::span<duckdb::string_t> texts, uint32_t first_id) {
  if (texts.empty()) {
    return;
  }
  if (_used == _runs.size()) {
    _runs.emplace_back();
  }
  auto& run = _runs[_used++];
  size_t bytes = 0;
  const auto rows = _sorting.Start(texts.size());
  for (size_t i = 0; i != texts.size(); ++i) {
    rows[i].row = i;
    bytes += texts[i].GetSize();
  }
  const auto order = SortTexts(texts.data(), _sorting, texts.size());
  run.items.clear();
  run.items.reserve(texts.size());
  run.bytes.resize(bytes);
  auto* to = run.bytes.data();
  std::string_view last;
  for (const auto& item : order) {
    auto& text = texts[item.row];
    const auto view = text.AsView();
    const auto size = static_cast<uint32_t>(view.size());
    run.items.push_back({
      .id = first_id + static_cast<uint32_t>(item.row),
      .size = size,
      .shared = SharedFrom(last, view, 0),
    });
    std::memcpy(to, view.data(), size);
    last = {to, size};
    if (!text.IsInlined()) {
      text = {to, size};
    }
    to += size;
  }
  _texts += texts.size();
  _bytes += bytes;
}

void TextRuns::Merge(Merged& merged) const {
  merged.ids.resize(_texts);
  merged.texts.resize(_texts);
  merged.shared.resize(_texts);
  if (_texts == 0) {
    return;
  }
  size_t rank = 0;
  const auto take = [&](const Item& item, std::string_view text,
                        uint32_t shared) IRS_FORCE_INLINE {
    merged.ids[rank] = item.id;
    merged.texts[rank] = text;
    merged.shared[rank] = shared;
    ++rank;
  };
  using Merger = TextMerger<Item>;
  std::vector<Merger::Cursor> cursors;
  for (const auto& run : std::span{_runs}.first(_used)) {
    cursors.push_back({run.bytes.data(), run.items.data(),
                       run.items.data() + run.items.size()});
  }
  Merger{std::move(cursors)}.Run(_texts, take);
}

}  // namespace irs
