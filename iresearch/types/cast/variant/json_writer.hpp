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

#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class VariantJSONWriter {
 public:
  explicit VariantJSONWriter(optional_ptr<ClientContext> context_p = nullptr)
    : writer(JSONWriteFlags::QUOTE_INF_AND_NAN), context(context_p) {}

  std::optional<string_t> Write(PlainVariantNode variant, StringHeap& target,
                                std::string& error);
  std::optional<string_t> WriteText(const VariantNode& variant,
                                    StringHeap& target, std::string& error);

  JSONStringWriter& Writer() { return writer; }
  template<typename WRITE>
  void Scalar(idx_t max_bytes, bool quoted, WRITE&& write) {
    char* out = writer.RawSpace(max_bytes + 2 + STRING_COPY_SLACK);
    *out = '"';
    out = write(out + quoted);
    *out = '"';
    writer.RawEnd(out + quoted);
  }
  const TimestampTzZone* Zone();
  char* ScalarBuffer(idx_t size);
  template<typename NODE>
  std::vector<VariantObjectEntry<NODE>>& Members(idx_t depth) {
    auto& levels = [&] -> auto& {
      if constexpr (std::is_same_v<NODE, VariantNode>) {
        return node_members;
      } else {
        return plain_members;
      }
    }();
    while (levels.size() <= depth) {
      levels.push_back(
        std::make_unique<std::vector<VariantObjectEntry<NODE>>>());
    }
    return *levels[depth];
  }

 private:
  template<typename VISIT>
  std::optional<string_t> Into(StringHeap& target, idx_t blob_size,
                               std::string& error, VISIT&& visit);

 private:
  template<typename NODE>
  using MemberLevels =
    std::vector<std::unique_ptr<std::vector<VariantObjectEntry<NODE>>>>;

  JSONStringWriter writer;
  optional_ptr<ClientContext> context;
  std::shared_ptr<const TimestampTzZone> zone;
  bool has_zone = false;
  std::vector<char> scalar_buffer;
  MemberLevels<PlainVariantNode> plain_members;
  MemberLevels<VariantNode> node_members;
};

}  // namespace duckdb
