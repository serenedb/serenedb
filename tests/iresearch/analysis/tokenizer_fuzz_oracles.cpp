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

#include "tests/iresearch/analysis/tokenizer_fuzz_oracles.hpp"

#include <algorithm>
#include <cctype>
#include "iresearch/utils/icu/segment/case.hpp"

#include "tests/iresearch/analysis/pipeline_reference.hpp"

namespace tests::fuzz {
namespace {

bool AllAscii(std::string_view value) noexcept {
  return std::ranges::none_of(
    value, [](char c) { return static_cast<unsigned char>(c) >= 0x80; });
}

std::string Convert(std::string_view in, irs::Case convert,
                    bool unicode_case = false) {
  std::string out{in};
  if (convert == irs::Case::None) {
    return out;
  }
  if (unicode_case && !AllAscii(in)) {
    out.resize(irs::analysis::casing::CaseConvertUtf8Bound(in.size()));
    auto* dst = reinterpret_cast<irs::byte_type*>(out.data());
    out.resize(convert == irs::Case::Lower
                 ? irs::analysis::casing::CaseConvertUtf8<true>(in, dst)
                 : irs::analysis::casing::CaseConvertUtf8<false>(in, dst));
    return out;
  }
  for (auto& c : out) {
    const auto b = static_cast<unsigned char>(c);
    if (b >= 0x80) {
      continue;
    }
    c = convert == irs::Case::Lower ? static_cast<char>(std::tolower(b))
                                    : static_cast<char>(std::toupper(b));
  }
  return out;
}

bool In(const std::bitset<256>& set, char c) {
  return set[static_cast<unsigned char>(c)];
}

}  // namespace

std::bitset<256> ByteSet(std::string_view members, bool negate) {
  std::bitset<256> set;
  for (const char c : members) {
    set.set(static_cast<unsigned char>(c));
  }
  if (negate) {
    set.flip();
  }
  return set;
}

std::bitset<256> AlnumBytes() {
  std::bitset<256> set;
  for (unsigned char c = '0'; c <= '9'; ++c) {
    set.set(c);
  }
  for (unsigned char c = 'a'; c <= 'z'; ++c) {
    set.set(c);
  }
  for (unsigned char c = 'A'; c <= 'Z'; ++c) {
    set.set(c);
  }
  return set;
}

std::string_view ModelName(Model model) noexcept {
  switch (model) {
    case Model::None:
      return "none";
    case Model::Keyword:
      return "keyword";
    case Model::SplitChar:
      return "split_char";
    case Model::RunsOfSet:
      return "runs_of_set";
    case Model::NGramBytes:
      return "ngram_bytes";
    case Model::Chain:
      return "chain";
    case Model::Given:
      return "given";
  }
  return "unknown";
}

std::optional<std::vector<ModelToken>> ModelTokens(
  Model model, const ModelParams& params,
  std::span<const irs::analysis::Tokenizer::ptr> children,
  std::string_view value) {
  std::vector<ModelToken> out;
  switch (model) {
    case Model::None:
      return std::nullopt;

    case Model::Keyword:
      out.push_back(ModelToken{std::string{value}, 1});
      return out;

    case Model::SplitChar: {
      if (value.find('"') != std::string_view::npos) {
        return std::nullopt;
      }
      size_t begin = 0;
      uint32_t pos = 1;
      for (size_t i = 0; i <= value.size(); ++i) {
        if (i == value.size() || value[i] == params.delim) {
          out.push_back(
            ModelToken{std::string{value.substr(begin, i - begin)}, pos++});
          begin = i + 1;
        }
      }
      return out;
    }

    case Model::RunsOfSet: {
      if (params.ascii_only && !AllAscii(value)) {
        return std::nullopt;
      }
      uint32_t pos = 1;
      size_t i = 0;
      while (i < value.size()) {
        while (i < value.size() && !In(params.token_bytes, value[i])) {
          ++i;
        }
        const auto begin = i;
        while (i < value.size() && In(params.token_bytes, value[i])) {
          ++i;
        }
        if (i != begin) {
          out.push_back(ModelToken{Convert(value.substr(begin, i - begin),
                                           params.convert, params.unicode_case),
                                   pos++});
        }
      }
      return out;
    }

    case Model::NGramBytes: {
      const auto n = value.size();
      if (params.min_gram == 0 || params.min_gram > n) {
        return out;
      }
      for (size_t start = 0; start + params.min_gram <= n; ++start) {
        const auto max_len = std::min(params.max_gram, n - start);
        for (auto len = params.min_gram; len <= max_len; ++len) {
          out.push_back(ModelToken{std::string{value.substr(start, len)},
                                   static_cast<uint32_t>(start + 1)});
        }
      }
      return out;
    }

    case Model::Chain: {
      if (children.empty()) {
        return std::nullopt;
      }
      auto toks =
        ::tests::ChainReference(children, value, irs::TokenLayout::TermsPos);
      if (!toks) {
        return std::nullopt;
      }
      out.reserve(toks->size());
      for (auto& t : *toks) {
        out.push_back(ModelToken{std::move(t.term), t.pos});
      }
      return out;
    }

    case Model::Given:
      return params.given(value);
  }
  return std::nullopt;
}

}  // namespace tests::fuzz
