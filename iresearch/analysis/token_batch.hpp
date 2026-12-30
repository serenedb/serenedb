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

#include <bit>
#include <span>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"

namespace duckdb {

class ArenaAllocator;

}  // namespace duckdb
namespace irs {

struct TokenTraits {
  bool unique = false;
  bool keyword = false;
  bool explicit_pos = false;
  bool offsets = false;
  bool store = false;
  bool stable = false;
  bool keeps_ascii = false;

  bool operator==(const TokenTraits&) const = default;
};

enum class TokenLayout : uint8_t {
  Terms = 0,
  TermsPos = 1,
  TermsPosOffs = 2,
};

struct LayoutAxis : EnumAxis<TokenLayout> {
  template<typename Visitor>
  IRS_FORCE_INLINE static constexpr decltype(auto) Dispatch(TokenLayout layout,
                                                            Visitor&& visit) {
    switch (layout) {
      case TokenLayout::Terms:
        return visit.template operator()<TokenLayout::Terms>();
      case TokenLayout::TermsPos:
        return visit.template operator()<TokenLayout::TermsPos>();
      case TokenLayout::TermsPosOffs:
        return visit.template operator()<TokenLayout::TermsPosOffs>();
    }
    std::unreachable();
  }
};

template<>
struct AxisFor<TokenLayout> {
  using Type = LayoutAxis;
};

struct BlockTraits {
  bool ascii = false;
};

struct FillCtx {
  TokenLayout layout = TokenLayout::Terms;
  BlockTraits traits{};
};

struct BatchCtx {
  BlockTraits traits{};
  duckdb::ArenaAllocator& arena;
  uint64_t* valid = nullptr;
};

struct DocRun {
  doc_id_t doc;
  uint32_t ntokens;
};

struct DocRuns : std::span<const DocRun> {
  bool tail_open = false;
};

struct TokenBatch {
  static constexpr size_t kCapacity = 1024;
  static constexpr size_t kValidWords = kCapacity / 64;

  duckdb::string_t terms[kCapacity];
  uint32_t pos[kCapacity];
  uint32_t offs_start[kCapacity];
  uint32_t offs_end[kCapacity];
  uint32_t count = 0;

  bool Full() const noexcept { return count == kCapacity; }

  std::span<const duckdb::string_t> Terms() const noexcept {
    return {terms, count};
  }
};

IRS_FORCE_INLINE inline bool IsValid(const uint64_t* valid,
                                     uint32_t i) noexcept {
  return ((valid[i >> 6] >> (i & 63)) & 1) != 0;
}

struct TokenConsumer {
  virtual void Consume(TokenBatch& batch, DocRuns runs) = 0;
  virtual bool OnProgress(TokenBatch&) { return true; }

 protected:
  ~TokenConsumer() = default;
};

struct StoreSink {
  virtual void OnStore(doc_id_t doc, bytes_view store) = 0;

 protected:
  ~StoreSink() = default;
};

struct RejectSink {
  virtual void OnReject(doc_id_t doc) = 0;

 protected:
  ~RejectSink() = default;
};

}  // namespace irs
