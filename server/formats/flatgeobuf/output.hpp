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

#include <absl/functional/function_ref.h>

#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/layout.hpp"

namespace irs::flatgeobuf {

void SetSystem(duckdb::ClientContext& context, const duckdb::LogicalType& type,
               Header& header);

uint16_t CountColumns(size_t columns);

struct Output {
  void AddRow(FeatureEncoder& encoder, const geo::GeometryRow* shape,
              duckdb::idx_t row, ScratchVector<std::byte>& bytes) {
    const auto start = bytes.size();
    auto leaf = encoder.Encode(shape, row, bytes, summary);
    leaf.offset = size;
    leaves.push_back(leaf);
    size += bytes.size() - start;
  }

  void Add(const Output& other) {
    summary.Add(other.summary);
    const auto start = size;
    leaves.reserve(leaves.size() + other.leaves.size());
    for (auto leaf : other.leaves) {
      leaf.offset += start;
      leaves.push_back(leaf);
    }
    size += other.size;
  }

  Summary summary;
  std::vector<Node> leaves;
  uint64_t size = 0;
};

void WriteStart(Header header, const Output& output, bool with_index,
                absl::FunctionRef<void(std::string_view)> write);

}  // namespace irs::flatgeobuf
