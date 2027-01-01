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
#include <cstring>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace irs::analysis {

struct TokenStage {
  virtual bool ProcessTokens(TokenBatch& batch, BatchCtx& ctx) = 0;

 protected:
  ~TokenStage() = default;
};

template<typename Impl>
struct TypedTokenStage : TokenStage {
  bool ProcessTokens(TokenBatch& batch, BatchCtx& ctx) final;

 private:
  class StageSink final {
   public:
    duckdb::string_t* _slot;
    duckdb::ArenaAllocator* _arena;
    bool _emitted = false;

    IRS_FORCE_INLINE bool Emitted() const noexcept { return _emitted; }

    template<TokenLayout L, EmitTag... Rest>
    IRS_FORCE_INLINE void Emit(const duckdb::string_t& term, Rest...) noexcept {
      if (_slot != &term) {
        *_slot = term;
      }
      _emitted = true;
    }

    template<TokenLayout L, EmitTag... Rest>
    IRS_FORCE_INLINE void Emit(const duckdb::string_t& value, const char* data,
                               uint32_t size, Rest...) {
      if (size <= duckdb::string_t::INLINE_LENGTH) {
        *_slot = MakeTermView(data, size, data + size);
      } else if (data == value.GetData() && size == value.GetSize()) {
        *_slot = value;
      } else {
        *_slot = CopyTerm(*_arena, data, size);
      }
      _emitted = true;
    }

    template<TokenLayout L, EmitTag... Rest>
    IRS_FORCE_INLINE void Emit(const char* data, uint32_t size,
                               const char* limit, Rest...) {
      *_slot = size <= duckdb::string_t::INLINE_LENGTH
                 ? MakeTermView(data, size, limit)
                 : CopyTerm(*_arena, data, size);
      _emitted = true;
    }

    template<TokenLayout L, EmitTag... Rest>
    IRS_FORCE_INLINE void Emit(const char* data, uint32_t size, Rest... rest) {
      Emit<L>(data, size, data + size, rest...);
    }

    template<TokenLayout L, EmitTag... Rest>
    IRS_FORCE_INLINE void Emit(const byte_type* data, uint32_t size,
                               Rest... rest) {
      Emit<L>(reinterpret_cast<const char*>(data), size, rest...);
    }

    template<TokenLayout L, typename Build, typename... Rest>
      requires std::is_integral_v<std::invoke_result_t<Build&, byte_type*>>
    IRS_FORCE_INLINE void Emit(size_t size, Build build, Rest...) {
      if (size <= duckdb::string_t::INLINE_LENGTH) {
        alignas(duckdb::string_t) byte_type tmp[sizeof(duckdb::string_t)]{};
        const auto n = static_cast<uint32_t>(build(tmp + sizeof(uint32_t)));
        SDB_ASSERT(n <= size);
        std::memcpy(tmp, &n, sizeof n);
        *_slot = std::bit_cast<duckdb::string_t>(tmp);
      } else {
        auto* mem = AllocateTerm(*_arena, size);
        const auto n = static_cast<uint32_t>(build(mem));
        SDB_ASSERT(n <= size);
        *_slot = MakeTermViewPadded(mem, n);
        _arena->ShrinkHead(std::max(size, kTermViewSlack) -
                           std::max<size_t>(n, kTermViewSlack));
      }
      _emitted = true;
    }

    template<TokenLayout L, typename Build, EmitTag... Rest>
    IRS_FORCE_INLINE void EmitGrowable(size_t size, Build build, Rest...) {
      ArenaTerm term{*_arena, size};
      *_slot = term.Finish(build(term));
      _emitted = true;
    }

    template<TokenLayout L, bool Lower, EmitTag... Rest>
    IRS_FORCE_INLINE void EmitCaseConverted(const duckdb::string_t& value,
                                            Rest...) {
      *_slot = casing::CaseConvertTermAscii<Lower>(value, *_arena);
      _emitted = true;
    }
  };

 protected:
  ~TypedTokenStage() = default;
};

}  // namespace irs::analysis
