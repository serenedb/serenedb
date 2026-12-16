////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <tuple>

#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/serializer.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

struct TokenizerOptions;

class UnionTokenizer final : public Tokenizer, private util::Noncopyable {
 public:
  using Options = ChildOptions<UnionTokenizer, TokenizerOptions>;
  static constexpr TokenTraits kTraits{.explicit_pos = true};
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);
  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);

  static constexpr std::string_view type_name() noexcept { return "union"; }

  UnionTokenizer(TrackedAllocator<> alloc, Tokenizers children);
  ~UnionTokenizer() override;

  TypeInfo::type_id type() const noexcept final {
    return irs::Type<UnionTokenizer>::id();
  }

  using Tokenizer::Fill;

  bool Fill(const duckdb::string_t& value, TokenSink& sink, FillCtx ctx) final;

  void Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
            doc_id_t first_doc, TokenSink& sink, FillCtx ctx) final;

  void Bind(duckdb::ClientContext& ctx) final {
    for (auto& sub : _subs) {
      sub->Bind(ctx);
    }
  }

  void Unbind() noexcept final {
    for (auto& sub : _subs) {
      sub->Unbind();
    }
  }

  size_t MemoryUsage() const noexcept final {
    size_t size = _analyzer.MemoryUsage() + _tokens.MemoryUsage();
    if (_state) {
      size += _subs.size() * sizeof(Sub);
    }
    for (const auto& sub : _subs) {
      size += sub->MemoryUsage();
    }
    return size;
  }

  template<typename Visitor>
  bool VisitMembers(Visitor&& visitor) const {
    for (const auto& sub : _subs) {
      const auto& stream = *sub;
      if (stream.type() == type()) {
        const auto& sub_union = irs::utils::downCast<UnionTokenizer>(stream);
        if (!sub_union.VisitMembers(visitor)) {
          return false;
        }
      } else if (!visitor(stream)) {
        return false;
      }
    }
    return true;
  }

 private:
  struct Sub {
    uint32_t next;
    uint32_t end;
    bool dense;
    bool interned;
  };

  class SubTokens final : public TokenConsumer {
   public:
    static constexpr TokenLayout kLayout = TokenLayout::TermsPos;

    explicit SubTokens(TrackedAllocator<> alloc)
      : terms{alloc},
        pos{alloc},
        _arena{alloc.Budget(), {.keep = kMaxRetainedArenaBytes}} {}

    void Reset() noexcept {
      terms.clear();
      pos.clear();
      if (_interned) {
        _arena.Rewind();
        _interned = false;
      }
    }

    void Begin(bool dense) noexcept {
      _window.dense = dense;
      _sub_interned = false;
    }

    bool Interned() const noexcept { return _sub_interned; }

    void Prepare(duckdb::string_t value) noexcept {
      _first = terms.size();
      _window.Reset(value);
    }

    void Discard() noexcept {
      terms.resize(_first);
      pos.resize(_first);
    }

    void Consume(TokenBatch& batch, DocRuns runs) final;

    size_t MemoryUsage() const noexcept {
      return terms.capacity() * sizeof(duckdb::string_t) +
             pos.capacity() * sizeof(uint32_t) + _arena.AllocationSize();
    }

    TrackedVector<duckdb::string_t> terms;
    TrackedVector<uint32_t> pos;

   private:
    ArenaAllocator _arena;
    ValueWindow _window;
    size_t _first = 0;
    bool _interned = false;
    bool _sub_interned = false;
  };

  void CollectSubs(duckdb::string_t data);
  template<TokenLayout Layout>
  void EmitMerged(TokenSink& sink, duckdb::string_t raw);

  Tokenizers _subs;
  ValueAnalyzer _analyzer{Scratch()};
  SubTokens _tokens{Scratch()};
  TrackedUniquePtr<Sub[]> _state;
};

}  // namespace irs::analysis
