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

#include "iresearch/utils/encoding/piece_learner.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <numeric>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kTextPerPiece = 512;
inline constexpr size_t kSamplePerPiece = 256;
inline constexpr size_t kTextPerPair = 8;
inline constexpr size_t kLookBack = size_t{1} << 16;
inline constexpr size_t kLookedForSingles = size_t{1} << 16;
inline constexpr size_t kWorthLooking = 8;
inline constexpr uint32_t kFreshRoom = 8192;
inline constexpr double kLeastSaving = 0.02;
inline constexpr double kLongPiecesOften = 0.08;
inline constexpr double kLengthBytes = 5.0 / 8;
inline constexpr uint32_t kSpare = 128;
inline constexpr uint32_t kSpread = 4;
inline constexpr uint32_t kMostSpread = 8192;
inline constexpr uint32_t kLeastPieces = 512;
inline constexpr uint32_t kLeastBits = 9;
inline constexpr uint32_t kShortPiece = 15;
inline constexpr uint32_t kQuiteLong = 12;

constexpr uint32_t CodeOf(uint32_t number) noexcept {
  return number & (kCodeSpace - 1);
}

constexpr uint32_t LimitFor(uint32_t pieces) noexcept {
  return std::min(pieces - std::min(kSpare, pieces / 32),
                  kUnseenBytes - kLongestPiece);
}

uint32_t PiecesFor(size_t text) noexcept {
  return std::clamp<uint32_t>(
    std::bit_ceil(static_cast<uint32_t>(text / kTextPerPiece) + 1),
    kLeastPieces, kCodeSpace);
}

}  // namespace

void PairCounts::Clear(size_t pairs) {
  const auto lines = std::bit_ceil(std::max<size_t>(pairs / 16, 16));
  _lines.resize(lines);
  std::memset(static_cast<void*>(_lines.data()), 0, lines * sizeof(Line));
  _shift = 64 - static_cast<unsigned>(std::countr_zero(lines));
}

IRS_FORCE_INLINE inline uint16_t* PairCounts::Add(const Place& place) noexcept {
  using Tags = simd::Vec<uint16_t, 16>;
  auto& line = *place.line;
  const auto tags = simd::Load<Tags>(line.tags.data());
  const auto usable = simd::MoveMask(std::bit_cast<simd::I8x32>(
                        (tags == place.tag) | (tags == uint16_t{0}))) |
                      uint32_t{1} << 30;
  const auto way = static_cast<size_t>(std::countr_zero(usable)) / 2;
  auto& count = line.counts[way];
  const uint16_t before = line.tags[way] == place.tag ? count : 0;
  line.tags[way] = place.tag;
  count = static_cast<uint16_t>(before + (before != 0xFFFF ? 1 : 0));
  return &count;
}

class PieceLearner::Pace {
 public:
  Pace(uint32_t room, uint64_t budget) noexcept
    : _room{room},
      _budget{budget},
      _window{budget / kLooks + 1},
      _interval{std::max<uint32_t>(room / kLooks, 8)},
      _next{_window},
      _next_created{_interval} {}

  explicit Pace(uint32_t threshold) noexcept
    : _next{~uint64_t{0}}, _next_created{~uint32_t{0}}, _threshold{threshold} {}

  uint32_t Threshold() const noexcept { return _threshold; }

  IRS_FORCE_INLINE void Read(uint32_t bytes) noexcept {
    _position += bytes;
    if (_position >= _next) [[unlikely]] {
      Look();
    }
  }

  IRS_FORCE_INLINE void Created() noexcept {
    if (++_created >= _next_created) [[unlikely]] {
      Look();
    }
  }

 private:
  static constexpr uint32_t kLeast = 2;
  static constexpr uint32_t kLooks = 64;

  IRS_NO_INLINE void Look() noexcept {
    const double recent =
      static_cast<double>(_created - _created_at) /
      static_cast<double>(std::max<uint64_t>(_position - _position_at, 1));
    const double wanted =
      static_cast<double>(_room > _created ? _room - _created : 1) /
      static_cast<double>(_budget > _position ? _budget - _position : 1);
    if (recent > 2 * wanted) {
      ++_threshold;
    } else if (2 * recent < wanted && _threshold > kLeast) {
      --_threshold;
    }
    _created_at = _created;
    _position_at = _position;
    _next = _position + _window;
    _next_created = _created + _interval;
  }

  uint32_t _room = 0;
  uint64_t _budget = 0;
  uint64_t _window = 0;
  uint32_t _interval = 0;
  uint64_t _next;
  uint32_t _next_created;
  uint32_t _threshold = kLeast;
  uint64_t _position = 0;
  uint64_t _position_at = 0;
  uint32_t _created = 0;
  uint32_t _created_at = 0;
};

void PieceLearner::AddSingles(const PieceList& known) {
  std::array<bool, 256> seen{};
  size_t looked = 0;
  for (size_t i = 0; i != _sample->order.size() && looked < kLookedForSingles;
       ++i) {
    const auto chunk = _sample->Chunk(i);
    for (const byte_type byte : chunk) {
      seen[byte] = true;
    }
    looked += chunk.size();
  }
  for (size_t code = 0; code != known.Size(); ++code) {
    if (known.sizes[code] == 1) {
      seen[known.bytes[code][0]] = true;
    }
  }
  seen[kTextEnd] = false;
  _pieces.Clear();
  _parents.clear();
  _places.clear();
  for (uint32_t byte = 0; byte != 256; ++byte) {
    const uint32_t code = seen[byte]
                            ? _pieces.Add(PieceOf(static_cast<byte_type>(byte)), 1)
                            : kUnseenBytes + byte;
    _singles[byte] = Match::Of(code, 1);
  }
  _single_count = static_cast<uint32_t>(_pieces.Size());
  _finder.Clear();
  _finder.SetSingles(_singles);
}

void PieceLearner::SizeFor(uint32_t pieces) noexcept {
  _capacity = pieces;
  _limit = LimitFor(pieces);
  _finder.SizeFor(std::max(pieces, std::min(pieces * kSpread, kMostSpread)));
}

void PieceLearner::Start(const TextSample& sample, size_t text_bytes) {
  _sample = &sample;
  SizeFor(PiecesFor(text_bytes));
  AddSingles({});
  _long_pieces = !sample.ends.empty();
  if (sample.ends.empty()) {
    return;
  }
  Merge(text_bytes, true);
  if (!_long_pieces) {
    DropLongPieces();
  }
}

void PieceLearner::Continue(const PieceList& known, const TextSample& sample,
                            size_t text_bytes, const LearnConfig& config) {
  _sample = &sample;
  SizeFor(std::min(
    std::bit_ceil(static_cast<uint32_t>(known.Size()) + PiecesFor(text_bytes)),
    kCodeSpace));
  AddSingles(known);
  const uint32_t room = std::min(kFreshRoom, _capacity / 2);
  const uint32_t most = _limit > room ? _limit - room : 0;
  size_t quite_long = 0;
  _long_pieces = false;
  for (size_t code = 0; code != known.Size() && _pieces.Size() < most; ++code) {
    const uint32_t size = known.sizes[code];
    if (size > 1 && known.bytes[code][0] != kTextEnd &&
        _finder.Insert(known.bytes[code], size,
                       static_cast<uint32_t>(_pieces.Size())) ==
          Inserted::Yes) {
      _pieces.Add(known.bytes[code], size);
      _places.push_back(static_cast<uint32_t>(code));
      _long_pieces = _long_pieces || size > kShortPiece;
      quite_long += size >= kQuiteLong ? 1 : 0;
    }
  }
  _long_pieces =
    _long_pieces || static_cast<double>(quite_long) >=
                      kLongPiecesOften * static_cast<double>(_pieces.Size());
  if (sample.ends.empty()) {
    return;
  }
  _parents.assign(_pieces.Size() - _single_count, {});
  _pairs.Clear(sample.bytes.size() / kTextPerPair);
  Pace pace{config.least};
  _next = 0;
  MergeChunks(sample.order.size(), pace);
}

void PieceLearner::ParseSample(size_t wanted) {
  _codes.resize(_sample->bytes.size());
  _runs.clear();
  size_t taken = 0;
  for (size_t i = 0; i != _sample->order.size() && taken < wanted; ++i) {
    const auto chunk = _sample->Chunk(i);
    auto* const to = _codes.data() + (chunk.data() - _sample->bytes.data());
    _runs.push_back({chunk.data(), chunk.data() + chunk.size(), to, to});
    taken += chunk.size();
  }
  Parse(_runs);
}

void PieceLearner::Merge(size_t text, bool first) {
  size_t chunks = 0;
  size_t budget = 0;
  while (chunks != _sample->order.size() &&
         budget < kSamplePerPiece * _capacity) {
    budget += _sample->Chunk(chunks++).size();
  }
  _pairs.Clear(budget / kTextPerPair);
  Pace pace{_limit - static_cast<uint32_t>(_pieces.Size()), budget};
  _next = 0;
  if (first) {
    MergeChunks(chunks / 8, pace);
    _long_pieces = MergeChunks(chunks / 4, pace) >= kLongPiecesOften;
    if (budget / 2 >= kWorthLooking * kLookBack) {
      MergeChunks(chunks / 2, pace);
      if (MergeSmaller(text, _capacity / 4)) {
        return;
      }
    }
  }
  MergeChunks(chunks, pace);
  if (first) {
    MergeSmaller(text, _capacity / 2);
  }
}

bool PieceLearner::MergeSmaller(size_t text, uint32_t most) {
  if (_pieces.Size() <= kLeastPieces) {
    return false;
  }
  const uint32_t fitting = uint32_t{1} << FittingBits(text);
  if (fitting > most) {
    return false;
  }
  SizeFor(fitting);
  AddSingles({});
  Merge(text, false);
  return true;
}

uint32_t PieceLearner::FittingBits(size_t text) {
  ParseSample(kLookBack);
  _uses.assign(kCodeSpace, 0);
  _uses_apart.assign(kCodeSpace, 0);
  size_t looked = 1;
  for (size_t i = 0; i != _runs.size(); ++i) {
    const auto& run = _runs[i];
    const auto read = static_cast<size_t>(
      run.end - (_sample->bytes.data() + (run.begin - _codes.data())));
    looked += i % 2 == 0 ? 0 : read;
    auto& uses = i % 2 == 0 ? _uses : _uses_apart;
    for (const auto* code = run.begin; code != run.out; ++code) {
      ++uses[CodeOf(*code)];
    }
  }
  const auto pieces = static_cast<uint32_t>(_pieces.Size());
  std::array<uint32_t, 256> used_so_often{};
  for (uint32_t code = _single_count; code != pieces; ++code) {
    _uses[code] = std::min<uint32_t>(_uses[code], used_so_often.size() - 1);
    ++used_so_often[_uses[code]];
  }
  const double scale = static_cast<double>(text) / static_cast<double>(looked);
  const auto now = static_cast<uint32_t>(std::bit_width(pieces - 1));
  double least_cost = 0;
  uint32_t best = now;
  _parts.resize(pieces);
  for (uint32_t bits = now; bits >= std::max(kLeastBits, now - 3); --bits) {
    uint32_t room =
      std::min(pieces, LimitFor(uint32_t{1} << bits)) - _single_count;
    uint32_t often = used_so_often.size();
    while (often != 0 && used_so_often[often - 1] <= room) {
      room -= used_so_often[--often];
    }
    uint64_t numbers = 0;
    double table = 0;
    for (uint32_t code = 0; code != pieces; ++code) {
      const uint32_t uses = _uses[code];
      bool kept = code < _single_count || uses >= often;
      if (!kept && uses + 1 == often && room != 0) {
        --room;
        kept = true;
      }
      if (kept) {
        _parts[code] = 1;
        table += _pieces.sizes[code] + kLengthBytes;
      } else {
        const auto [left, right] = _parents[code - _single_count];
        _parts[code] = _parts[left] + _parts[right];
      }
      numbers += uint64_t{_uses_apart[code]} * _parts[code];
    }
    const double cost =
      static_cast<double>(numbers) * scale * bits / 8 + table;
    if (bits == now) {
      least_cost = cost * (1 - kLeastSaving);
    } else if (cost <= least_cost) {
      least_cost = cost;
      best = bits;
    }
  }
  return best;
}

double PieceLearner::MergeChunks(size_t chunks, Pace& pace) {
  return _long_pieces ? MergeChunksOf<true>(chunks, pace)
                      : MergeChunksOf<false>(chunks, pace);
}

template<bool kFar>
double PieceLearner::MergeChunksOf(size_t chunks, Pace& pace) {
  constexpr size_t kStreams = 8;
  constexpr uint32_t kMost = kFar ? kLongestPiece : kShortPiece;
  constexpr uint32_t kBorder = Match::Of(0, kLongestPiece + 1);
  struct Stream {
    const byte_type* at;
    const byte_type* end;
    PairCounts::Place pair;
    uint32_t left;
    uint32_t right;
    uint32_t last;
    bool joins;
  };
  PairCounts::Line nowhere{};
  std::array<Stream, kStreams> streams;
  size_t numbers = 1;
  size_t long_ones = 0;
  const auto long_share = [&] {
    return static_cast<double>(long_ones) / static_cast<double>(numbers);
  };
  const auto take = [&](Stream& stream) {
    if (_next >= chunks || _pieces.Size() == _limit) {
      return false;
    }
    const auto chunk = _sample->Chunk(_next++);
    stream.at = chunk.data();
    stream.end = chunk.data() + chunk.size();
    return true;
  };
  size_t active = 0;
  while (active != kStreams && take(streams[active])) {
    auto& stream = streams[active++];
    stream.pair = {&nowhere, 1};
    stream.last = kBorder;
    stream.joins = false;
  }
  while (active != 0) {
    numbers += active;
    for (size_t s = 0; s < active; ++s) {
      auto& stream = streams[s];
      auto* const count = PairCounts::Add(stream.pair);
      if (stream.joins && *count >= pace.Threshold()) [[unlikely]] {
        *count = 0;
        if (const uint32_t both = Create(stream.left, stream.right);
            both != 0) {
          stream.last = stream.last == kBorder ? kBorder : both;
          pace.Created();
          if (_pieces.Size() == _limit) {
            return long_share();
          }
        }
      }
      const uint32_t left = stream.last;
      const uint32_t right = _finder.Find<kFar>(stream.at);
      const uint32_t size = Match::Size(right);
      long_ones += size > kShortPiece ? 1 : 0;
      stream.joins = Match::Size(left) + size <= kMost;
      stream.left = left;
      stream.right = right;
      stream.pair = _pairs.PlaceOf(Match::Code(left), Match::Code(right));
      stream.pair.line = stream.joins ? stream.pair.line : &nowhere;
      __builtin_prefetch(stream.pair.line, 1);
      const auto* const at = stream.at + size;
      const bool ends = *at == kTextEnd;
      stream.at = at + (ends ? 1 : 0);
      stream.last = ends ? kBorder : right;
      pace.Read(size + (ends ? 1 : 0));
      if (stream.at >= stream.end && !take(stream)) [[unlikely]] {
        streams[s] = streams[--active];
        --s;
      }
    }
  }
  return long_share();
}

uint32_t PieceLearner::Create(uint32_t left, uint32_t right) {
  const uint32_t a = Match::Code(left);
  const uint32_t b = Match::Code(right);
  if (a >= kUnseenBytes || b >= kUnseenBytes) {
    return 0;
  }
  const uint32_t size = Match::Size(left) + Match::Size(right);
  const auto piece =
    JoinPieces(_pieces.bytes[a], Match::Size(left), _pieces.bytes[b]);
  const auto code = static_cast<uint32_t>(_pieces.Size());
  if (_finder.Insert(piece, size, code) != Inserted::Yes) {
    return 0;
  }
  _pieces.Add(piece, size);
  _parents.push_back({a, b});
  return Match::Of(code, size);
}

void PieceLearner::DropLongPieces() noexcept {
  for (auto& size : _pieces.sizes) {
    size = size > kShortPiece ? 0 : size;
  }
}

}  // namespace irs::encoding
