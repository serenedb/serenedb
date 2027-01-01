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

#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <type_traits>

#include "iresearch/search/bitset/window.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

inline constexpr double kUnknownShare = 1.0;

struct TableFilter {
  static constexpr uint32_t kRun = 2048;
  static constexpr uint32_t kCounted = 1 << 17;

  virtual ~TableFilter() = default;

  virtual doc_id_t Live(doc_id_t doc) = 0;

  virtual bool Foldable() const noexcept = 0;

  virtual uint64_t CountAndClear(doc_id_t base, uint64_t* mask,
                                 uint32_t words) = 0;

  virtual uint32_t Narrow(doc_id_t* docs, score_t* scores, uint32_t n) = 0;

  virtual uint32_t Narrow(doc_id_t base, const uint64_t* in, uint64_t* out,
                          score_t* scores, uint32_t words) = 0;

  virtual uint32_t CountRun(doc_id_t first, uint32_t count) {
    std::array<doc_id_t, kRun> docs;
    uint32_t total = 0;
    for (uint32_t done = 0; done != count;) {
      const auto rows = std::min(kRun, count - done);
      std::iota(docs.data(), docs.data() + rows, first);
      total += Narrow(docs.data(), nullptr, rows);
      first += static_cast<doc_id_t>(rows);
      done += rows;
    }
    return total;
  }

  virtual void Rewind() {}

  virtual bool ReadsPoints() const noexcept { return false; }

  virtual double Share() const = 0;

  virtual bool Admits(doc_id_t doc) {
    Rewind();
    return Narrow(&doc, nullptr, 1) == 1;
  }
};

struct TableAxis : BoolAxis {};

template<typename P = NoPins, typename Make>
auto WithTable(TableFilter* table, Make&& make) {
  return Resolve<TableAxis, P>(table != nullptr, [&]<bool HasTable> {
    if constexpr (HasTable) {
      return make(table);
    } else {
      return make(utils::Empty{});
    }
  });
}

template<typename Table>
class Narrowing {
 public:
  static constexpr bool kTable = !std::is_same_v<Table, utils::Empty>;

  explicit Narrowing(Table table) noexcept : _table{table} {}

  IRS_FORCE_INLINE doc_id_t Live(doc_id_t doc) const {
    if constexpr (kTable) {
      return _table->Live(doc);
    } else {
      return doc;
    }
  }

  IRS_FORCE_INLINE bool Skip(doc_id_t& min) const {
    if constexpr (kTable) {
      for (;;) {
        const auto live = _table->Live(min);
        if (live == min) {
          return true;
        }
        if (doc_limits::eof(live)) {
          return false;
        }
        min = live;
      }
    } else {
      return true;
    }
  }

  IRS_FORCE_INLINE uint32_t Run(doc_id_t* docs, score_t* scores,
                                uint32_t n) const {
    if constexpr (kTable) {
      return _table->Narrow(docs, scores, n);
    } else {
      return n;
    }
  }

  IRS_FORCE_INLINE uint32_t CountRun(doc_id_t first, uint32_t count) const {
    if constexpr (kTable) {
      return _table->CountRun(first, count);
    } else {
      return count;
    }
  }

  template<typename Fill>
  IRS_FORCE_INLINE uint32_t Emit(doc_id_t* docs, score_t* scores,
                                 Fill&& fill) const {
    if constexpr (kTable) {
      for (;;) {
        const auto wrote = fill();
        if (wrote == 0) {
          return 0;
        }
        if (const auto kept = _table->Narrow(docs, scores, wrote); kept != 0) {
          return kept;
        }
      }
    } else {
      return fill();
    }
  }

  IRS_FORCE_INLINE void Window(doc_id_t base, const uint64_t* in, uint64_t* out,
                               score_t* scores, uint32_t words) const {
    if constexpr (kTable) {
      _table->Narrow(base, in, out, scores, words);
    }
  }

  IRS_FORCE_INLINE uint64_t CountAndClear(doc_id_t base, uint64_t* mask,
                                          uint32_t words) const {
    if constexpr (kTable) {
      return _table->CountAndClear(base, mask, words);
    } else {
      return detail::CountAndClear(mask, words);
    }
  }

  IRS_FORCE_INLINE uint64_t Count(doc_id_t base, uint64_t* mask,
                                  uint32_t words) const {
    if constexpr (kTable) {
      return _table->CountAndClear(base, mask, words);
    } else {
      return static_cast<uint32_t>(CountBits(mask, words));
    }
  }

 private:
  [[no_unique_address]] Table _table;
};

}  // namespace irs::detail
