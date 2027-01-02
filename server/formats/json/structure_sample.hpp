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
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/parser_buffers.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/json/reader_options.hpp"
#include "server/function/scalar/json/structure.hpp"

namespace duckdb {

class JSONStructureSample {
 public:
  JSONStructureSample(JSONStructureNode& root, Allocator& allocator,
                      const JSONReaderOptions& options,
                      const DateFormatMap& formats);

  void StartFile();
  bool Full() const { return records == options.sample_size; }

  bool Add(const char* json, idx_t size, idx_t readable, idx_t position);
  void Add(const JSONNode& record);
  void JudgeTexts(const char* json, idx_t position);
  void Finish() { Finish(root); }

 private:
  struct Frame {
    JSONStructureDescription* container = nullptr;
    idx_t next = 0;
  };

  struct Text {
    uint64_t at;
    uint32_t size;
    bool in_file;
  };

  struct Leaf {
    irs::TrackedVector<Text> sampled;
    irs::TrackedString earlier;
    idx_t candidates;
    uint32_t fitting_formats = JSONStructureDescription::EVERY_FORMAT;
    TimestampOffsetState offset = TimestampOffsetState::UNKNOWN;
  };

  struct UsualFormat {
    LogicalTypeId type;
    const StrpTimeFormat* format;
  };

  template<bool UNDO>
  class Visitor;

  bool AddLeaf(JSONStructureDescription& description, std::string_view text);
  void Thin(const char* json, idx_t position);
  void Locate(const Leaf& leaf, const char* json, idx_t position);
  void Judge(Leaf& leaf) const;
  void Finish(JSONStructureNode& node);

  bool HasType(std::string_view text) const;
  LogicalTypeId UsualType(std::span<const std::string_view> values) const;
  uint32_t Fit(LogicalTypeId type,
               std::span<const std::string_view> values) const;

  JSONStructureNode& root;
  const JSONReaderOptions& options;
  const DateFormatMap& formats;
  const bool geojson;
  const bool checks_first;
  std::vector<LogicalTypeId> candidate_types;
  std::vector<UsualFormat> usual_formats;

  JSONParserBuffers buffers;
  simdjson::ondemand::parser parser;
  ArenaAllocator copies;
  irs::TrackedVector<Frame> frames;
  irs::TrackedVector<Leaf> leaves;
  irs::TrackedVector<uint32_t> touched;
  irs::TrackedVector<uint32_t> full;
  irs::TrackedVector<std::string_view> texts;
  idx_t records = 0;
  idx_t trees = 0;
};

}  // namespace duckdb
