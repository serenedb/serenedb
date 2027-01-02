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

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace sdb::connector::highlight {

class MemoryPosition final : public irs::PosAttr {
 public:
  void Bind(const irs::ScatteredField& rows, uint32_t begin, uint32_t end) {
    _rows = &rows;
    _begin = begin;
    _end = end;
    reset();
  }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id id) noexcept final {
    return id == irs::Type<irs::OffsAttr>::id() ? &_offsets : nullptr;
  }

  uint32_t DocFreq() const noexcept { return _end - _begin; }

  void reset() final {
    _next = _begin;
    _value = irs::pos_limits::invalid();
  }

  bool next() final {
    if (_next == _end) {
      _value = irs::pos_limits::eof();
      return false;
    }
    _value = irs::PostingRows::At(_rows->PosBlocks(), _next);
    _offsets.start = irs::PostingRows::At(_rows->OffsStartBlocks(), _next);
    _offsets.end = irs::PostingRows::At(_rows->OffsEndBlocks(), _next++);
    return true;
  }

  value_t seek(value_t target) final {
    while (_value < target && next()) {
    }
    return _value;
  }

 private:
  const irs::ScatteredField* _rows = nullptr;
  irs::OffsAttr _offsets;
  uint32_t _begin = 0;
  uint32_t _next = 0;
  uint32_t _end = 0;
};

class MemoryPosting {
 public:
  using Position = MemoryPosition;
  static constexpr bool kOffsets = true;

  MemoryPosting() = default;
  MemoryPosting(const irs::ScatteredField& rows, const irs::PostingMeta& meta)
    : _rows{&rows},
      _next{static_cast<uint32_t>(meta.doc_start)},
      _end{_next + meta.freq} {}

  irs::doc_id_t Value() const noexcept { return _doc; }
  const irs::doc_id_t& ValueRef() const noexcept { return _doc; }
  MemoryPosition& Positions() noexcept { return _positions; }

  irs::doc_id_t Probe(irs::doc_id_t target) { return Seek(target); }

  irs::doc_id_t Seek(irs::doc_id_t target) {
    SDB_ASSERT(target > _doc);
    const auto docs = _rows->DocBlocks();
    while (_next < _end && irs::PostingRows::At(docs, _next) < target) {
      ++_next;
    }
    if (_next == _end) {
      return _doc = irs::doc_limits::kEOF;
    }
    const auto begin = _next;
    _doc = irs::PostingRows::At(docs, _next++);
    while (_next < _end && irs::PostingRows::At(docs, _next) == _doc) {
      ++_next;
    }
    _positions.Bind(*_rows, begin, _next);
    return _doc;
  }

 private:
  MemoryPosition _positions;
  const irs::ScatteredField* _rows = nullptr;
  uint32_t _next = 0;
  uint32_t _end = 0;
  irs::doc_id_t _doc = irs::doc_limits::kInvalid;
};

}  // namespace sdb::connector::highlight
