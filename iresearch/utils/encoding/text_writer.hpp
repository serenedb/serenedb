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

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/encoding/beginnings.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/piece_learner.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/text_fields.hpp"
#include "iresearch/utils/encoding/texts.hpp"

namespace irs::encoding {

struct TextConfig {
  static TextConfig At(double ns_per_bit) noexcept {
    constexpr double kLevelNanos = 6.4;
    constexpr double kBinnedNanos = 0.024;
    return {
      .prices = {.level = static_cast<uint32_t>(
                   std::lround(kLevelNanos / ns_per_bit))},
      .binned = 1 - kBinnedNanos / ns_per_bit,
    };
  }

  LearnConfig learn;
  SharePrices prices;
  double binned = 0.88;
  bool shapes = true;
};

struct TextInput {
  std::span<const std::string_view> texts;
  std::span<const uint32_t> shared;
  uint64_t bytes = 0;
  bool holds_ends = false;
};

class TextWriter {
 public:
  explicit TextWriter(NumberWriter& numbers) noexcept : _numbers{numbers} {}

  size_t Write(const TextInput& input, const TextConfig& config,
               PiecePool& pool, Buffer& out);

 private:
  struct Page {
    uint32_t node;
    uint32_t nodes;
    uint32_t run;
    uint32_t runs;
  };

  struct MeasuredPage {
    uint32_t nodes_end;
    uint32_t nodes;
    uint32_t run;
    size_t bytes;
  };

  struct Used {
    uint32_t count;
    uint32_t code;
  };

  struct EndBytes {
    uint32_t part;
    uint32_t at;
    uint32_t size;
  };

  struct CodeBits {
    double fixed;
    double least;
  };

  void Share(const TextInput& input, const SharePrices& prices);
  bool Cut(std::span<const std::string_view> texts, const TextConfig& config,
           const PiecePool& pool);
  size_t MeasurePages(std::span<const std::string_view> texts);
  size_t TakeSample(std::span<const std::string_view> texts, double share);
  size_t Stage(std::span<const std::string_view> texts, size_t& page);
  size_t TakeEndsOut(byte_type* text, size_t size);
  void Parse(size_t bytes);
  void Compact();
  void CountParts();
  void NameUnseen();
  void PutEndsBack();
  CodeBits CountUses();
  void Number(const TextConfig& config, const CodeBits& bits, PiecePool& pool);
  void WriteSizes(TextForm form, std::span<const std::string_view> texts,
                  Buffer& out);
  size_t WriteRaw(std::span<const std::string_view> texts, size_t bytes,
                  Buffer& out);
  size_t WritePieces(std::span<const std::string_view> texts,
                     const PiecePool& pool, Buffer& out);
  size_t WriteFields(const TextInput& input, const TextShape& shape,
                     const TextConfig& config, PiecePool& pool, Buffer& out);

  NumberWriter& _numbers;
  PieceLearner _learner;
  TextSample _sample;
  BeginningFinder _finder;
  Beginnings _beginnings;
  std::vector<uint32_t> _shared;
  std::vector<MeasuredPage> _measured;
  std::vector<Page> _pages;
  std::vector<SharedRun> _runs;
  size_t _open_run = 0;
  Buffer _staged;
  std::vector<ParseRun> _parsing;
  ScratchVector<uint16_t> _parsed;
  ScratchVector<uint16_t> _codes;
  size_t _code_count = 0;
  std::vector<PagePart> _parts;
  std::vector<uint32_t> _filled;
  std::vector<EndBytes> _ends;
  bool _holds_ends = false;
  PieceList _named;
  std::vector<uint32_t> _uses;
  std::vector<Used> _used;
  std::vector<uint16_t> _final;
  std::vector<uint8_t> _classes;
  std::vector<uint16_t> _code_of;
  CodeBook _book;
  Buffer _data;
  FieldValues _fields;
};

}  // namespace irs::encoding
