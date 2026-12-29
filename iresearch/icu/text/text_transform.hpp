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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/icu/text/text_casing.hpp"
#include "iresearch/icu/text/text_normalizer.hpp"
#include "iresearch/storage/shared_object_cache.hpp"
#include "iresearch/utils/tracked.hpp"

namespace duckdb {
namespace text {

struct TransformOptions {
  NormalizationForm form = NormalizationForm::NFC;
  CaseMapping case_mapping = CaseMapping::NONE;
  CaseLocale locale = CaseLocale::ROOT;
  CaseFolding folding = CaseFolding::DEFAULT;
  bool strip_marks = false;
  bool strip_before_case = false;
  std::vector<uint32_t> keep_marks;
};

class TransformOutput {
 public:
  TransformOutput(char* data_p, size_t capacity_p)
    : data(data_p), capacity(capacity_p) {}
  virtual ~TransformOutput() = default;

  virtual void Grow(size_t used, size_t needed) = 0;

  char* data;
  size_t capacity;
};

struct TransformBuffer {
  irs::TrackedVector<uint32_t> text;
  irs::TrackedVector<uint32_t> scratch;
};

class Transform {
 public:
  explicit Transform(const TransformOptions& options, SharedObjectCache& cache);

  size_t Apply(std::string_view input, TransformOutput& output,
               TransformBuffer& buffer) const;

 private:
  struct Tables {
    static constexpr uint16_t UNSTABLE = 0xFFFF;

    uint16_t ascii[0x80];
    uint16_t two_byte[0x800];
  };

  struct CachedTables final : ObjectCacheEntry {
    idx_t GetEstimatedCacheMemory() const final { return sizeof(CachedTables); }

    Tables tables;
  };

  struct Classified {
    uint32_t code_point;
    uint32_t mapped;
  };

  enum class AsciiMode : uint8_t {
    IDENTITY,
    LOWER,
    UPPER,
    TABLE,
  };

  std::shared_ptr<const Tables> GetTables(SharedObjectCache& cache) const;
  const Tables& GetSlotTables() const;
  void BuildTables(Tables& built, std::span<const uint32_t> keep) const;
  Classified Classify(const uint8_t* bytes, size_t size,
                      size_t& position) const;
  bool IsWideStable(uint32_t c) const;
  uint32_t StableMapping(uint32_t c, TransformBuffer& buffer,
                         std::span<const uint32_t> keep) const;
  void MapNormalized(TransformBuffer& buffer, uint32_t before, uint32_t after,
                     std::span<const uint32_t> keep) const;
  void MapCase(TransformBuffer& buffer, uint32_t before, uint32_t after) const;
  void StripMarks(TransformBuffer& buffer,
                  std::span<const uint32_t> keep) const;
  size_t ApplyWhole(std::string_view input, TransformOutput& output,
                    TransformBuffer& buffer) const;

  TransformOptions options;
  NormalizationForm renormalize_form;
  NormalizationForm strip_form;
  bool composes;
  bool sigma_context;
  bool whole_value;
  AsciiMode ascii_mode;
  std::shared_ptr<const Tables> tables;
};

}  // namespace text
}  // namespace duckdb
