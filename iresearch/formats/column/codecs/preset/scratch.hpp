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

#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/preset/preset.hpp"
#include "iresearch/formats/column/codecs/text/dedup_scratch.hpp"

namespace irs::codecs::preset {

struct DictionaryScratch {
  std::vector<uint64_t> lengths;
  std::vector<uint64_t> sizes;
  std::vector<int64_t> offsets;
  std::string leaf;
  AutoScratch ints;
  std::vector<duckdb::string_t> entries;
  std::vector<uint16_t> codes;
  std::vector<uint32_t> counts;
  std::string stream;
  std::vector<size_t> lens;
  std::vector<unsigned char*> strs;
  std::vector<size_t> out_lens;
  std::vector<unsigned char*> out_strs;
  std::string packed;
};

struct WriterScratch final : codecs::State {
  text::DedupScratch dedup;
  std::vector<std::string_view> values;
  std::vector<uint32_t> codes;
  std::string dictionary;
  std::string bytes;
  DictionaryScratch encode;
  AutoScratch ints;
  std::vector<int64_t> numbers;
  std::vector<double> doubles;
  std::string encoded;
};

inline WriterScratch& ScratchOf(ColumnDataCheckpointData& data,
                                std::shared_ptr<codecs::State>& local) {
  auto& slot = data.ctx != nullptr ? data.ctx->CodecScratch() : local;
  if (dynamic_cast<WriterScratch*>(slot.get()) == nullptr) {
    slot = std::make_shared<WriterScratch>();
  }
  return static_cast<WriterScratch&>(*slot);
}

}  // namespace irs::codecs::preset
