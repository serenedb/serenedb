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

#include "iresearch/utils/encoding/piece_finder.hpp"

namespace irs::encoding {
namespace {

template<typename IsFree, typename IsSame, typename MatchAt, typename MoveUp,
         typename Put>
Inserted InsertInOrder(uint32_t ways, uint32_t match, IsFree&& is_free,
                       IsSame&& is_same, MatchAt&& match_at, MoveUp&& move_up,
                       Put&& put) {
  uint32_t at = 0;
  for (; at != ways && !is_free(at); ++at) {
    if (is_same(at)) {
      return Inserted::Known;
    }
  }
  if (at == ways) {
    return Inserted::NoRoom;
  }
  for (; at != 0; --at) {
    const auto before = ReadAs<uint32_t>(match_at(at - 1));
    if (Match::Size(before) >= Match::Size(match)) {
      break;
    }
    move_up(at);
    WriteAs(match_at(at), before);
  }
  put(at);
  WriteAs(match_at(at), match);
  return Inserted::Yes;
}

constexpr uint64_t LowBytes(uint64_t word, uint32_t bytes) noexcept {
  return bytes == 0 ? 0 : word & ~uint64_t{0} >> (64 - 8 * bytes);
}

}  // namespace

void PieceFinder::Clear() {
  auto* const arena = _arena.data();
  for (size_t slot = 0; slot <= _threes_mask; slot += 8) {
    WriteAs(arena + kThrees + slot, kFreeThree);
  }
  for (size_t line = 0; line <= _mids_mask; line += 64) {
    for (const size_t key : Mid::kKeys) {
      WriteAs(arena + kMids + line + 8 * key, kFreeMid);
    }
  }
  for (size_t line = 0; line <= _longs_mask; line += 64) {
    for (size_t way = 0; way != Long::kWays; ++way) {
      WriteAs(arena + kLongs + line + 8 * way, kFreeLow);
      WriteAs(arena + kLongs + line + 32 + 8 * way, kFreeHigh);
    }
  }
  std::memset(arena + kFars, kTextEnd, size_t{_fars_mask} + 64);
}

void PieceFinder::SetSingles(std::span<const uint32_t, 256> singles) {
  for (size_t second = 0; second != 256; ++second) {
    std::memcpy(_arena.data() + singles.size_bytes() * second, singles.data(),
                singles.size_bytes());
  }
}

Inserted PieceFinder::Insert(const Piece& piece, uint32_t size, uint32_t code) {
  const uint32_t match = Match::Of(code, size);
  const auto low = simd::Load<uint64_t>(&piece);
  const auto high = ReadAs<uint64_t>(
    reinterpret_cast<const byte_type*>(&piece) + sizeof(uint64_t));
  if (size == 2) {
    auto* const slot = _arena.data() + 4 * (low & 0xFFFF);
    if (Match::Size(ReadAs<uint32_t>(slot)) == 2) {
      return Inserted::Known;
    }
    WriteAs(slot, match);
    return Inserted::Yes;
  }
  if (size == 3) {
    return AddThree(low, match);
  }
  if (size < 8) {
    return AddMid(low, match);
  }
  if (size < 16) {
    return AddLong(low, high, match);
  }
  return AddFar(piece, low, high, match);
}

Inserted PieceFinder::AddThree(uint64_t low, uint32_t match) {
  auto* const slot = _arena.data() + kThrees + ThreeSlot(_threes_mask, low);
  const auto key = static_cast<uint32_t>(low << 8);
  if (ReadAs<uint64_t>(slot) != kFreeThree) {
    return ReadAs<uint32_t>(slot + 4) == key ? Inserted::Known
                                             : Inserted::NoRoom;
  }
  WriteAs(slot, uint64_t{key} << 32 | match);
  return Inserted::Yes;
}

Inserted PieceFinder::AddMid(uint64_t low, uint32_t match) {
  const uint32_t size = Match::Size(match);
  const uint64_t key = LowBytes(low, size) | uint64_t{64 - 8 * size} << 56;
  auto* const arena = _arena.data();
  const size_t line = MidLine(_mids_mask, low);
  const auto key_at = [&](uint32_t i) {
    return arena + kMids + line + 8 * Mid::kKeys[i];
  };
  return InsertInOrder(
    Mid::kWays, match,
    [&](uint32_t i) { return ReadAs<uint64_t>(key_at(i)) == kFreeMid; },
    [&](uint32_t i) { return ReadAs<uint64_t>(key_at(i)) == key; },
    [&](uint32_t i) { return arena + MidMatch(line, Mid::kRanks[i]); },
    [&](uint32_t i) { WriteAs(key_at(i), ReadAs<uint64_t>(key_at(i - 1))); },
    [&](uint32_t i) { WriteAs(key_at(i), key); });
}

Inserted PieceFinder::AddLong(uint64_t low, uint64_t high, uint32_t match) {
  const uint32_t kept = Match::Size(match) - 8;
  const uint64_t key = LowBytes(high, kept) | uint64_t{64 - 8 * kept} << 56;
  auto* const arena = _arena.data();
  const size_t line = LongLine(_longs_mask, MixEight(low));
  const auto low_at = [&](uint32_t i) {
    return arena + kLongs + line + 8 * i;
  };
  return InsertInOrder(
    Long::kWays, match,
    [&](uint32_t i) { return ReadAs<uint64_t>(low_at(i)) == kFreeLow; },
    [&](uint32_t i) {
      return ReadAs<uint64_t>(low_at(i)) == low &&
             ReadAs<uint64_t>(low_at(i) + 32) == key;
    },
    [&](uint32_t i) { return arena + LongMatch(line, i); },
    [&](uint32_t i) {
      WriteAs(low_at(i), ReadAs<uint64_t>(low_at(i - 1)));
      WriteAs(low_at(i) + 32, ReadAs<uint64_t>(low_at(i - 1) + 32));
    },
    [&](uint32_t i) {
      WriteAs(low_at(i), low);
      WriteAs(low_at(i) + 32, key);
    });
}

Inserted PieceFinder::AddFar(const Piece& piece, uint64_t low, uint64_t high,
                             uint32_t match) {
  auto* const arena = _arena.data();
  const size_t line = FarLine(_fars_mask, MixEight(low), high);
  Piece key = piece;
  key[31] = static_cast<uint8_t>(32 - Match::Size(match));
  const auto key_at = [&](uint32_t i) {
    return arena + kFars + line + 32 * i;
  };
  return InsertInOrder(
    kFarWays, match, [&](uint32_t i) { return *key_at(i) == kTextEnd; },
    [&](uint32_t i) { return std::memcmp(key_at(i), &key, sizeof(key)) == 0; },
    [&](uint32_t i) { return arena + FarMatch(line, i); },
    [&](uint32_t i) { std::memcpy(key_at(i), key_at(i - 1), sizeof(key)); },
    [&](uint32_t i) { WriteAs(key_at(i), key); });
}

template<size_t kLanes>
void PieceFinder::Parse(std::span<ParseRun> runs, bool far) const {
  const auto parse = [&]<bool kFar> {
    constexpr size_t kReach = kFar ? kLongestPiece : 15;
    const auto view = ViewOf();
    const auto step = [&](const byte_type*& at,
                          uint16_t& out) IRS_FORCE_INLINE {
      const uint32_t match = Find<kFar>(view, at);
      at += Match::Size(match);
      const bool last = *at == kTextEnd;
      out = static_cast<uint16_t>(Match::Code(match) | uint32_t{last} << 15);
      at += last ? 1 : 0;
    };
    const auto finish = [&](ParseRun& run) {
      while (run.at < run.end) {
        step(run.at, *run.out++);
      }
    };
    if (runs.size() < kLanes) {
      for (auto& run : runs) {
        finish(run);
      }
      return;
    }
    std::array<const byte_type*, kLanes> at;
    std::array<const byte_type*, kLanes> end;
    std::array<uint16_t*, kLanes> out;
    std::array<ParseRun*, kLanes> run;
    size_t next = 0;
    const auto take = [&](size_t lane) {
      run[lane] = &runs[next++];
      at[lane] = run[lane]->at;
      end[lane] = run[lane]->end;
      out[lane] = run[lane]->out;
    };
    const auto complete = [&](size_t lane) {
      run[lane]->at = at[lane];
      run[lane]->out = out[lane];
      finish(*run[lane]);
    };
    for (size_t lane = 0; lane != kLanes; ++lane) {
      take(lane);
    }
    while (true) {
      size_t room = std::numeric_limits<size_t>::max();
      for (size_t lane = 0; lane != kLanes; ++lane) {
        if (static_cast<size_t>(end[lane] - at[lane]) <= kReach) {
          complete(lane);
          if (next == runs.size()) {
            for (size_t other = 0; other != kLanes; ++other) {
              if (other != lane) {
                complete(other);
              }
            }
            return;
          }
          take(lane);
        }
        room = std::min(room, static_cast<size_t>(end[lane] - at[lane]));
      }
      const size_t steps = room / (kReach + 1);
      auto here = at;
      const auto to = out;
      for (size_t i = 0; i != steps; ++i) {
#pragma clang loop unroll(full)
        for (size_t lane = 0; lane != kLanes; ++lane) {
          step(here[lane], to[lane][i]);
        }
      }
      for (size_t lane = 0; lane != kLanes; ++lane) {
        at[lane] = here[lane];
        out[lane] += steps;
      }
    }
  };
  if (far) {
    parse.template operator()<true>();
  } else {
    parse.template operator()<false>();
  }
}

template void PieceFinder::Parse<4>(std::span<ParseRun> runs, bool far) const;

}  // namespace irs::encoding
