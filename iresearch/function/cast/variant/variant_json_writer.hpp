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

#include <optional>

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/variant.hpp"
#include "iresearch/common/types/variant_iterator.hpp"
#include "iresearch/formats/value_text.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {

class VariantJSONWriter {
 public:
  explicit VariantJSONWriter(optional_ptr<ClientContext> context = nullptr);
  ~VariantJSONWriter();

  std::optional<string_t> Write(const UnifiedVariantVectorData& variant,
                                idx_t row, uint32_t values_idx,
                                StringHeap& target, std::string& error);
  std::optional<string_t> WriteText(const VariantNode& variant,
                                    StringHeap& target, std::string& error);

  JSONStringWriter& Writer() { return writer; }
  void WriteScalar(LogicalTypeId id, uint8_t width, uint8_t scale,
                   const void* value, bool text);
  char* ScalarBuffer(idx_t size);
  irs::TrackedVector<std::pair<std::string_view, uint32_t>>& UnifiedMembers(
    idx_t depth);
  irs::TrackedVector<VariantObjectEntry>& NodeMembers(idx_t depth);

 private:
  struct ScalarText {
    UnifiedVectorFormat format;
    ValueTextColumn value_text;
    TextColumn column;
  };

  template<typename VISIT>
  std::optional<string_t> Into(StringHeap& target, idx_t blob_size,
                               std::string& error, VISIT&& visit);

 private:
  JSONStringWriter writer;
  optional_ptr<ClientContext> context;
  std::shared_ptr<const TimestampTzZone> zone;
  std::unique_ptr<ScalarText> scalars[256];
  irs::containers::NodeHashMap<uint32_t, std::unique_ptr<ScalarText>> decimals;
  irs::TrackedVector<char> scalar_buffer;
  std::vector<
    std::unique_ptr<irs::TrackedVector<std::pair<std::string_view, uint32_t>>>>
    unified_members;
  std::vector<std::unique_ptr<irs::TrackedVector<VariantObjectEntry>>>
    node_members;
};

}  // namespace duckdb
