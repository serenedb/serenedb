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

#include "server/catalog/tokenizer/features.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/analysis/dict/stopword_set.hpp"
#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/analysis/tokenizers/sparse_ngram.hpp"
#include "iresearch/analysis/tokenizers/union.hpp"
#include "iresearch/analysis/tokenizers/wildcard.hpp"
#include "iresearch/index/norm.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/tokenizer/config.hpp"

namespace sdb::search {
namespace {

struct NamedFeature {
  irs::IndexFeatures feature;
  std::string_view name;
};

constexpr NamedFeature kFeatures[] = {
  {irs::IndexFeatures::Freq, irs::Type<irs::FreqAttr>::name()},
  {irs::IndexFeatures::Pos, irs::Type<irs::PosAttr>::name()},
  {irs::IndexFeatures::Offs, irs::Type<irs::OffsAttr>::name()},
  {irs::IndexFeatures::Norm, irs::Type<irs::Norm>::name()},
};

std::string Pack(const irs::analysis::BoundTokenizerOptions& bound,
                 const auto& form) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer serializer{stream};
  irs::utils::WriteTuple(serializer, bound, form);
  return absl::StrCat(
    std::string_view{"\0", 1},
    std::string_view{reinterpret_cast<const char*>(stream.GetData()),
                     stream.GetPosition()});
}

}  // namespace

std::vector<std::string_view> Features::Names() const {
  std::vector<std::string_view> names;
  for (const auto& [feature, name] : kFeatures) {
    if (HasFeatures(feature)) {
      names.push_back(name);
    }
  }
  return names;
}

bool Features::Add(std::string_view feature_name) {
  for (const auto& [feature, name] : kFeatures) {
    if (feature_name == name) {
      _index_features |= feature;
      return true;
    }
  }
  return false;
}

void Features::Validate(std::string_view type) const {
  if (HasFeatures(irs::IndexFeatures::Offs) &&
      !HasFeatures(irs::IndexFeatures::Pos)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("missing feature 'position' required when 'offset' feature is "
              "specified"));
  }

  if (HasFeatures(irs::IndexFeatures::Pos) &&
      !HasFeatures(irs::IndexFeatures::Freq)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("missing feature 'frequency' required when 'position' feature is "
              "specified"));
  }

  if (HasFeatures(irs::IndexFeatures::Norm) &&
      !HasFeatures(irs::IndexFeatures::Freq)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("missing feature 'frequency' required when 'norm' feature is "
              "specified"));
  }

  const auto supported_features = [&] {
    if (type == irs::analysis::WildcardTokenizer::type_name()) {
      return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
    }
    if (IsGeoTokenizer(type)) {
      return irs::IndexFeatures::None;
    }
    if (type == irs::analysis::UnionTokenizer::type_name()) {
      // Union does not expose OffsAttr; interleaving tokens from independent
      // sub-tokenizers over the same input breaks the monotonic offset
      // invariant required by the indexer.
      return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
             irs::IndexFeatures::Norm;
    }
    if (type == irs::analysis::SparseNGramTokenizer::type_name()) {
      return irs::IndexFeatures::Freq | irs::IndexFeatures::Norm;
    }
    if (type == irs::analysis::SqlTokenizer::type_name()) {
      // Expression results carry no source offsets.
      return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
             irs::IndexFeatures::Norm;
    }
    return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
           irs::IndexFeatures::Norm | irs::IndexFeatures::Offs;
  }();

  if (!irs::IsSubsetOf(_index_features, supported_features)) {
    const Features supported{supported_features};
    const Features unsupported{_index_features & ~supported_features};
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unsupported index features are specified: ",
                            absl::StrJoin(unsupported.Names(), ", ")),
                    ERR_HINT(type, " supports ",
                             supported.Names().empty()
                               ? "no index features"
                               : absl::StrJoin(supported.Names(), ", "),
                             "."));
  }
}

bool IsGeoTokenizer(std::string_view type) noexcept {
  static const irs::containers::FlatHashSet<std::string_view> kGeoTokenizers = {
    irs::analysis::GeoJsonTokenizer::type_name(),
    irs::analysis::GeoPointTokenizer::type_name(),
  };
  return kGeoTokenizers.contains(type);
}

std::string PackOptions(const irs::analysis::BoundTokenizerOptions& bound) {
  return Pack(bound, irs::utils::detail::Empty{});
}

std::string BoundPoolKey(const irs::analysis::BoundTokenizerOptions& bound) {
  return Pack(bound, irs::analysis::StopwordsByDigest{});
}

std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  const irs::analysis::BoundTokenizerOptions& bound) {
  return irs::analysis::TokenizerPool::Get(
    BoundPoolKey(bound), [&] { return irs::analysis::Clone(bound); });
}

std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  irs::analysis::BoundTokenizerOptions&& bound) {
  return irs::analysis::TokenizerPool::Get(BoundPoolKey(bound),
                                           [&] { return std::move(bound); });
}

}  // namespace sdb::search
