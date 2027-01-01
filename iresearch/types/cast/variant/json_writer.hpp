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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/bignum.hpp"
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
    : writer(JSONWriteFlags::QUOTE_INF_AND_NAN),
      bignum_text(context_p.get()),
      context(context_p) {}

  std::optional<string_t> Write(const UnifiedVariantVectorData& variant,
                                idx_t row, uint32_t values_idx,
                                StringHeap& target, std::string& error);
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
  bignum::Text& BignumText() { return bignum_text; }
  char* ScalarBuffer(idx_t size);
  std::vector<std::pair<std::string_view, uint32_t>>& UnifiedMembers(
    idx_t depth);
  std::vector<VariantObjectEntry>& NodeMembers(idx_t depth);

 private:
  template<typename VISIT>
  std::optional<string_t> Into(StringHeap& target, idx_t blob_size,
                               std::string& error, VISIT&& visit);

 private:
  JSONStringWriter writer;
  bignum::Text bignum_text;
  optional_ptr<ClientContext> context;
  std::shared_ptr<const TimestampTzZone> zone;
  bool has_zone = false;
  std::vector<char> scalar_buffer;
  std::vector<
    std::unique_ptr<std::vector<std::pair<std::string_view, uint32_t>>>>
    unified_members;
  std::vector<std::unique_ptr<std::vector<VariantObjectEntry>>> node_members;
};

}  // namespace duckdb
