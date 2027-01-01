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

#include "iresearch/formats/term_dict/part.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>
#include <utility>

#include "iresearch/formats/term_dict/format.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"

namespace irs::term_dict {
namespace {

uint64_t WordsWithin(uint64_t budget) noexcept {
  return budget >=
             std::numeric_limits<uint64_t>::max() / SplitDocs::kWordsPerUnit
           ? std::numeric_limits<uint64_t>::max()
           : budget * SplitDocs::kWordsPerUnit;
}

uint64_t UnitsOf(uint64_t words) noexcept {
  return (words + SplitDocs::kWordsPerUnit - 1) / SplitDocs::kWordsPerUnit;
}

}  // namespace

bool SplitDocs::Count(size_t& word, uint64_t& count, uint64_t& budget) const {
  if (_precomputed_docs_count != 0) {
    count = _precomputed_docs_count;
    return true;
  }
  absl::MutexLock lock{&_mutex};
  word = std::max(word, _first_word);
  while (word < _end_word) {
    if (budget == 0) {
      return false;
    }
    const auto take = static_cast<size_t>(
      std::min<uint64_t>(_end_word - word, WordsWithin(budget)));
    count += _bits.count(word, word + take);
    word += take;
    budget -= std::min(budget, UnitsOf(take));
  }
  return true;
}

DictPart::DictPart(const FlushState& state, const BasicTermReader& terms,
                   uint32_t width, const DictFsst& fsst, SplitDocs& docs,
                   uint32_t ordinal_bytes, bool first, uint32_t ordinal)
  : _docs{docs}, _props{terms.properties()}, _first{first} {
  SDB_ASSERT(width <= kMaxStride);
  SDB_ASSERT(!IsSubsetOf(IndexFeatures::Vec, _props.index_features));
  SDB_ASSERT(width == 0 ||
             !IsSubsetOf(IndexFeatures::Ranges, _props.index_features));
  _pw.Prepare(state);
  BeginPostings(_pw, _props, terms.PayloadWriter(),
                _docs.PrecomputedDocsCount());
  _cursor = StartTerms(_assembler, _pw, terms, _props, width, &fsst, {});
  AppendOrdinal(_key_prefix, ordinal, ordinal_bytes);
}

bool DictPart::Step(uint64_t budget) {
  if (_done) {
    return false;
  }
  if (!_written) {
    if (!_cursor.Step(_pw, budget,
                      [&](bytes_view term, const PostingRecord& record) {
                        AddTerm(term, record);
                      })) {
      return true;
    }
    Finish();
  }
  if (!FoldDocs(budget)) {
    return true;
  }
  _done = true;
  return false;
}

bool DictPart::FoldDocs(uint64_t& budget) {
  while (_word < _end_word) {
    if (budget == 0) {
      return false;
    }
    const auto take = static_cast<size_t>(
      std::min<uint64_t>(_end_word - _word, WordsWithin(budget)));
    _docs.Fold(_pw, _word, _word + take);
    _word += take;
    budget -= std::min(budget, UnitsOf(take));
  }
  _pw.ReleaseDocs();
  return true;
}

void DictPart::AddTerm(bytes_view term, const PostingRecord& record) {
  CountTerm(_terms, term, record);
  auto shifted = record;
  shifted.meta.doc_start += kPartBase;
  shifted.pos.pos_start += kPartBase;
  shifted.pos.pay_start += kPartBase;
  const bool owns = !_first || _terms.count > 1;
  AppendOrCut(
    _assembler, _key_prefix, term, shifted, [owns] { return owns; },
    [&] { Cut(); });
}

uint64_t DictPart::RetainedBytes() const noexcept {
  return absl::c_accumulate(_blocks, _sizes.doc + _sizes.pos + _sizes.pay,
                            [](uint64_t bytes, const Block& block) {
                              return bytes + block.bytes.size();
                            });
}

void DictPart::Block::Rebase(const PostingsBases& shift) {
  if (bases.empty()) {
    return;
  }
  bstring moved(bytes.size(), 0);
  duckdb::MemoryStream out{moved.data(), moved.size()};
  uint64_t copied = 0;
  for (const auto& base : bases) {
    const uint64_t value = base.value + shift.*base.stream;
    SDB_ASSERT(VSize(value) <= VSize(base.value));
    out.WriteData(bytes.data() + copied, base.at - copied);
    out.WriteVarint<uint64_t>(value);
    copied = base.at + VSize(base.value);
  }
  out.WriteData(bytes.data() + copied, bytes.size() - copied);
  moved.resize(out.GetPosition());
  bytes = std::move(moved);
}

void DictPart::Cut() {
  SealBlock(_assembler, [&](const BlockBuilder& block,
                            const BlockRecords& records, uint64_t size) {
    auto& cut = _blocks.emplace_back();
    cut.bytes.resize(size);
    duckdb::MemoryStream out{cut.bytes.data(), size};
    SerializeBlock(block, records, size, out, &cut.bases);
  });
}

void DictPart::Finish() {
  Cut();
  _totals.total_freq = _cursor.total_freq;
  _totals.docs_sum = _cursor.docs_sum;
  _totals.fsst_used = _assembler.encoder.FsstUsed();
  _assembler.encoder.EndField();
  _pw.SealGroups();
  _sizes = _pw.Bases();
  _pw.End();
  _inputs = _pw.TakeInputs();
  _cursor = {};
  const auto words = _pw.Words();
  _word = words.first;
  _end_word = words.end;
  _written = true;
}

}  // namespace irs::term_dict
