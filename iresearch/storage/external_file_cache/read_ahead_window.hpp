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

#pragma once

#include <type_traits>

#include "iresearch/storage/external_file_cache/external_file_cache.hpp"

namespace duckdb {

//! Whether the user of a reader says where it is at every step (Advance), on
//! top of what the reader sees itself
enum class ReadAheadSteps : uint8_t {
  //! It does not: it reads the bytes in order, and the reader sees a read run
  //! through the end of a block
  NONE,
  //! It does, and may skip bytes: more is asked for while it reads more than it
  //! skips
  SKIPPING,
  //! It does, and reads in every block up to the end it named: a seek of its
  //! into the next block goes on like a
  //! read through the end of the block before
  SCANNING,
};

struct DoublingRefill {
  idx_t run = 0;
  idx_t skipped = 0;
  idx_t window = 0;
  idx_t asked = 0;
  idx_t first_window = 0;
};

template<idx_t BYTES_P, idx_t STEP_P>
struct SteppedRefill {
  static_assert(STEP_P > 0 && STEP_P <= BYTES_P);
  static constexpr idx_t BYTES = BYTES_P;
  static constexpr idx_t STEP = STEP_P;
};

//! The bytes of a file asked for ahead of a reader that reads it in order. Each
//! time the reader comes within half a window of the end of what was asked, the
//! next window is asked for, twice the one before, never past the offset the
//! reader stops at. Everything that reads ahead of a sequence of reads keeps
//! one: a request sized by guesses of several kinds is asked for several times,
//! or past what its reader reads
template<typename REFILL = DoublingRefill>
class ReadAheadWindow {
  static constexpr bool DOUBLING = std::is_same_v<REFILL, DoublingRefill>;

 public:
  //! Starts a window of [first] bytes at [at] for a reader that reads no
  //! further than [stop_p]
  void Arm(idx_t at, idx_t stop_p, idx_t first) noexcept
    requires DOUBLING
  {
    last = at;
    end = at;
    stop = stop_p;
    refill = REFILL();
    refill.first_window = first;
    refill.window = first;
  }
  //! The offset no window passes
  idx_t Stop() const noexcept { return stop; }
  void Until(idx_t stop_p) noexcept { stop = stop_p; }

  //! The user of [reader] is at [at], where it reads next: counts what it read
  //! and what it skipped since its step before, and asks the reader's file for
  //! the next window once the user is within half of it of the end of what was
  //! asked, unless it skipped more than it read. A step of a page or more that
  //! lands past what was asked starts over there and, in a mapped file whose
  //! page there is not in memory, asks the first window from there at once: the
  //! user went to where it reads next, as a reader of a list sent to the block
  //! it needs does, and reads on from there
  template<typename READER>
  [[gnu::always_inline]] void Advance(const READER& reader, idx_t at) noexcept
    requires DOUBLING
  {
    const auto from = last;
    if (at > from) {
      const auto gap = at - from;
      (gap < PageResidency::kPageSize ? refill.run : refill.skipped) += gap;
    }
    last = at;
    if (at + refill.window / 2 >= end && end < stop) [[unlikely]] {
      Step(*reader.File().get(), from, at);
    }
  }
  void Landed(idx_t at) noexcept
    requires DOUBLING
  {
    if (at >= end && at >= last + PageResidency::kPageSize) {
      last = at;
      StartOver(at);
    }
  }
  //! The reader is at [at] and reads on in order, which its caller knows: the
  //! bytes to ask for now, [least] or more unless the reader stops before,
  //! growing up to [max]; none until the reader is within half of the window
  //! asked last of its end
  [[gnu::always_inline]] FileRange Extend(idx_t at, idx_t max,
                                          idx_t least = 0) noexcept
    requires DOUBLING
  {
    if (at + refill.asked / 2 < end || end >= stop) [[likely]] {
      return {};
    }
    return Next(at, max, least);
  }
  [[gnu::always_inline]] FileRange Follow(idx_t begin, idx_t at) noexcept
    requires(!DOUBLING)
  {
    if (begin < last || begin > end) {
      end = begin;
    }
    last = begin;
    const idx_t target = stop - at > REFILL::BYTES ? at + REFILL::BYTES : stop;
    if (target >= end + REFILL::STEP || (target == stop && target > end)) {
      return Take(end, target - end);
    }
    return {};
  }
  //! The reader went to [at], out of its order: nothing counts as asked behind
  //! it, and its next window is [first] bytes at most
  void Restart(idx_t at, idx_t first) noexcept
    requires DOUBLING
  {
    end = std::min(end, at);
    refill.window = std::min(refill.window, first);
    refill.asked = 0;
  }
  //! The reader went on past bytes it left unread: its next window is half as
  //! large, [first] bytes or more
  void Halve(idx_t first) noexcept
    requires DOUBLING
  {
    refill.window = std::max(first, refill.window / 2);
  }
  //! The bytes from [at] on were not asked for, the bytes in flight being at
  //! their budget: they are asked for again, by a window that starts over from
  //! the least size its reader asks for, and no step asks before that
  void Rewind(idx_t at) noexcept
    requires DOUBLING
  {
    end = at;
    refill.asked = 0;
    refill.window = 0;
  }

 private:
  FileRange Take(idx_t from, idx_t size) noexcept {
    size = std::min(size, stop - from);
    end = from + size;
    return {from, size};
  }
  [[gnu::noinline]] void Step(const InputFile& file, idx_t from,
                              idx_t at) noexcept {
    if (at >= end && at >= from + PageResidency::kPageSize) {
      Land(file, at);
    } else {
      Grow(file, at);
    }
  }
  void Land(const InputFile& file, idx_t at) noexcept {
    StartOver(at);
    if (file.IsMapped() && !file.IsResident(at, 1)) {
      Ask(file, Next(at, InputFile::MAX_HINT, 0));
    }
  }
  void StartOver(idx_t at) noexcept {
    end = at;
    refill.run = 0;
    refill.skipped = 0;
    refill.window = refill.first_window;
    refill.asked = 0;
  }
  void Ask(const InputFile& file, FileRange range) noexcept {
    if (range.size == 0) {
      return;
    }
    if (const auto asked = file.ReadAhead(range.offset, range.size, 0);
        asked < range.offset + range.size) {
      Rewind(asked);
    }
  }
  FileRange Next(idx_t at, idx_t max, idx_t least) noexcept {
    const auto from = std::max(at, end);
    if (from >= stop) {
      return {};
    }
    const auto size = std::max(refill.window, least);
    const auto range = Take(from, size);
    refill.asked = range.size;
    refill.window = std::min(2 * size, max);
    return range;
  }
  void Grow(const InputFile& file, idx_t at) noexcept {
    if (refill.window == 0 || refill.run < PageResidency::kPageSize ||
        2 * refill.run < refill.skipped) {
      return;
    }
    auto max = InputFile::MAX_HINT;
    if (!file.IsMapped()) {
      // a window larger than a mapped file's is asked for as late as a reader
      // asks for its own (Extend): asked earlier, it shares the requests in
      // flight with the reads a query waits for
      if (refill.window > InputFile::MAX_HINT && at + refill.asked / 2 < end) {
        return;
      }
      max = ExternalFileCache::MAX_READ_AHEAD;
    }
    Ask(file, Next(at, max, 0));
  }

 private:
  //! Where the reader's user was at its last step
  idx_t last = 0;
  //! The end of the bytes asked for so far
  idx_t end = 0;
  idx_t stop = 0;
  [[no_unique_address]] REFILL refill;
};

}  // namespace duckdb
