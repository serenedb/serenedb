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

#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/string.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/pool.hpp"

namespace sdb::search {

class Features final {
 public:
  constexpr Features(
    irs::IndexFeatures index_features = irs::IndexFeatures::None) noexcept
    : _index_features{index_features} {}

  // Adds feature by name. Properly resolves field/index features
  // Return true if feature found, false otherwise
  bool Add(std::string_view name);

  constexpr irs::IndexFeatures GetIndexFeatures() const noexcept {
    return _index_features;
  }

  // Validate that features are supported by serened an ensure that
  // their dependencies are met.
  void Validate(std::string_view type = {}) const;

  bool HasFeatures(irs::IndexFeatures features) const noexcept {
    return (_index_features & features) == features;
  }

  std::vector<std::string_view> Names() const;

  constexpr bool operator==(const Features& rhs) const noexcept = default;
  constexpr auto operator<=>(const Features& rhs) const noexcept = default;

  void Serialize(duckdb::Serializer& serializer) const {
    serializer.WriteValue(std::to_underlying(_index_features));
  }

  static Features Deserialize(duckdb::Deserializer& deserializer) {
    return Features{
      static_cast<irs::IndexFeatures>(deserializer.ReadUnsignedInt8())};
  }

 private:
  irs::IndexFeatures _index_features;
};

// ObjectFormat (JSON) render: the raw feature mask (combined bits have no
// enumerator name). The binary tuple format keeps member Serialize above.
template<typename Context>
  requires std::is_same_v<typename Context::Format, irs::utils::ObjectFormat>
void SerdeWrite(Context ctx, const Features& features) {
  ctx.io().WriteValue(
    static_cast<uint64_t>(std::to_underlying(features.GetIndexFeatures())));
}

bool IsGeoTokenizer(std::string_view type) noexcept;

std::string PackOptions(const irs::analysis::BoundTokenizerOptions& bound);
std::string BoundPoolKey(const irs::analysis::BoundTokenizerOptions& bound);
std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  const irs::analysis::BoundTokenizerOptions& bound);
std::shared_ptr<irs::analysis::TokenizerPool> PoolOf(
  irs::analysis::BoundTokenizerOptions&& bound);

}  // namespace sdb::search
