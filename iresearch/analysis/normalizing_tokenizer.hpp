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

#include <iresearch/icu/text/text_transform.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/utils/locale_serde.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/tracked.hpp"
#include "tokenizer.hpp"

namespace irs {
namespace analysis {

enum class NormForm : uint8_t {
  Nfc,
  Nfkc,
  Nfd,
  Nfkd,
  NfkcCf,
};

class NormalizingTokenizer final : public TypedTokenizer<NormalizingTokenizer>,
                                   public TypedTokenStage<NormalizingTokenizer>,
                                   private util::Noncopyable {
 public:
  struct Options {
    using Owner = NormalizingTokenizer;
    duckdb::text::Locale locale;
    Case case_convert{Case::None};
    bool accent{true};
    NormForm form{NormForm::Nfc};
    bool fold{false};
    TrackedVector<uint32_t> keep_marks{
      TrackedAllocator<uint32_t>{GlobalAccount()}};
  };

  static ptr Make(const Options& opts, const MakeContext& ctx);

  static constexpr std::string_view type_name() noexcept {
    return "normalize_tokens";
  }

  static TokenTraits ResolveTraits(const Options& opts);

  NormalizingTokenizer(TrackedAllocator<> alloc, const Options& options,
                       duckdb::SharedObjectCache& cache);

  std::tuple<Case, bool, bool> PrepareBatch(BlockTraits traits);

  size_t MemoryUsage() const noexcept final {
    return _norm_buf.capacity() + _decompose_buf.capacity() +
           (_transform_buf.text.capacity() +
            _transform_buf.scratch.capacity()) *
             sizeof(uint32_t);
  }

  template<TokenLayout Layout, Case C, bool Accent, bool KnownAscii,
           typename Sink>
  bool DoFill(const duckdb::string_t& value, Sink& sink);

  BlockTraits WantedBlockTraits() const noexcept final {
    return {.ascii = _case_path != CasePath::Icu};
  }

 private:
  enum class CasePath : uint8_t {
    Fast,
    IcuNonAscii,
    Icu,
  };

  static CasePath PathFor(const Options& opts);

  template<TokenLayout Layout, typename Sink>
  IRS_NO_INLINE bool UnicodeEmit(const duckdb::string_t& raw, Sink& sink);
  template<TokenLayout Layout, Case C, NormForm F, typename Sink>
  bool FastUnicodeEmit(const duckdb::string_t& raw, Sink& sink);
  template<TokenLayout Layout, Case C, NormForm F, typename Sink>
  bool DecomposedEmit(const duckdb::string_t& raw, Sink& sink);
  template<Case C>
  size_t CaseBound(size_t size) const noexcept;
  template<Case C>
  size_t ConvertCase(std::string_view bytes, byte_type* out) const noexcept;

  Options _options;
  duckdb::text::Transform _transform;
  duckdb::text::TransformBuffer _transform_buf;
  TrackedString _norm_buf;
  TrackedString _decompose_buf;
  CasePath _case_path = CasePath::Fast;
};

extern template class TypedTokenizer<NormalizingTokenizer>;
extern template struct TypedTokenStage<NormalizingTokenizer>;

}  // namespace analysis
}  // namespace irs
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<irs::analysis::NormForm>(
  irs::analysis::NormForm value) noexcept {
  using NormForm = irs::analysis::NormForm;
  switch (value) {
    case NormForm::Nfc:
      return "nfc";
    case NormForm::Nfkc:
      return "nfkc";
    case NormForm::Nfd:
      return "nfd";
    case NormForm::Nfkd:
      return "nfkd";
    case NormForm::NfkcCf:
      return "nfkc_cf";
  }
  return invalid_tag;
}

}  // namespace magic_enum
