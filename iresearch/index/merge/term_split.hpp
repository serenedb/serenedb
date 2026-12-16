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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/index/term_dict_block_writer.hpp"
#include "iresearch/formats/index/term_dict_part.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_memory.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

struct DictKey {
  field_id id;
  DictMember member;

  auto operator<=>(const DictKey&) const = default;
};

struct SplitInput {
  const TermReader* terms;
  const DocRemap* remap;
  const SegmentView* segment;
};

uint64_t TermVolume(const TermReader& terms) noexcept;

std::optional<uint64_t> LiveDocsWith(const SegmentView& segment,
                                     const TermReader& terms) noexcept;

class SplitTerms : public BasicTermReader {
 public:
  [[nodiscard]] virtual bool Failed() const noexcept = 0;
};

class SplitDict {
 public:
  struct Target {
    duckdb::FileSystem& fs;
    std::string_view root;
    const SegmentNorms* norms;
    ScorerPtr scorer;
    doc_id_t docs;
    MergedDocOrder order;
    MergeMemory* memory = nullptr;
  };

  static constexpr uint64_t kSamplesPerPart = 64;

  SplitDict(DictKey key, FieldProperties props, std::vector<SplitInput> inputs,
            size_t parts, const Target& target, const MergeProgress& progress);
  ~SplitDict();

  SplitDict(const SplitDict&) = delete;
  SplitDict& operator=(const SplitDict&) = delete;

  DictKey Key() const noexcept { return _key; }
  const FieldMeta& Meta() const noexcept { return _meta; }
  const FieldProperties& Properties() const noexcept { return _props; }
  void SetProperties(const FieldProperties& props) noexcept { _props = props; }
  uint32_t KeyWidth() const noexcept { return _key_width; }
  uint64_t Volume() const noexcept { return _volume; }
  uint64_t DocsBytes() const noexcept { return _docs.Bytes(); }
  std::span<const SplitInput> Inputs() const noexcept { return _inputs; }

  void Sample(size_t input);
  void Cut();
  void Train();

  size_t PartCount() const noexcept { return _parts.size(); }
  bytes_view PartBegin(size_t part) const noexcept {
    return part == 0 ? bytes_view{} : bytes_view{_cuts[part - 1]};
  }
  bytes_view PartEnd(size_t part) const noexcept {
    return part == _cuts.size() ? bytes_view{} : bytes_view{_cuts[part]};
  }

  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const;

  std::unique_ptr<MergeItem> StartPart(size_t part, uint32_t ordinal_bytes);
  bool PartFailed(size_t part) const noexcept {
    return _parts[part].terms->Failed();
  }
  term_dict::DictPart& Part(size_t part) noexcept {
    return *_parts[part].writer;
  }
  void ReleasePart(size_t part) noexcept;
  void Release() noexcept;

  const term_dict::DictFsst& Fsst() const noexcept { return _fsst; }
  term_dict::SplitDocs& Docs() noexcept { return _docs; }

 private:
  struct KeySample {
    bstring key;
    uint64_t terms = 0;
  };

  struct PartState {
    std::unique_ptr<SplitTerms> terms;
    std::unique_ptr<FileTracker> files;
    std::unique_ptr<term_dict::DictPart> writer;
    uint64_t held = 0;
  };

  std::unique_ptr<SplitTerms> MakeTerms(size_t part) const;

  void HoldPart(size_t part) noexcept;

  DictKey _key;
  FieldMeta _meta;
  FieldProperties _props;
  std::vector<SplitInput> _inputs;
  size_t _wanted;
  std::vector<std::vector<KeySample>> _samples;
  std::vector<bstring> _cuts;
  Target _target;
  const MergeProgress& _progress;
  term_dict::DictFsst _fsst;
  term_dict::SplitDocs _docs;
  std::vector<PartState> _parts;
  uint64_t _terms = 0;
  uint64_t _volume = 0;
  uint32_t _key_width = 0;
  std::atomic_bool _docs_held{false};
};

}  // namespace irs
