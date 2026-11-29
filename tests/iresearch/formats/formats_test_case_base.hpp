////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <deque>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/formats/basic_term_reader.hpp>
#include <iresearch/formats/posting/block_codec.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/formats/posting/writer.hpp>
#include <iresearch/formats/term_reader.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/search/detail/posting_pos.hpp>
#include <iresearch/search/detail/resolve.hpp>
#include <iresearch/search/lead/node.hpp>
#include <iresearch/search/lead/posting_docs.hpp>
#include <memory>
#include <unordered_set>

#include "index/index_tests.hpp"
#include "index_dir.hpp"

namespace tests {

struct Records {
  std::unique_ptr<irs::byte_type[]> data;
  const irs::byte_type* end;
};

inline Records ReadRecords(duckdb::InputFileReader& in) {
  const uint64_t size = in.File()->GetSize() - in.Position();
  auto data =
    std::make_unique<irs::byte_type[]>(size + irs::block_codec::kInSlack);
  in.ReadData(data.get(), size);
  const auto* end = data.get() + size;
  return {std::move(data), end};
}

inline void WriteRecord(irs::PostingsWriter& writer, duckdb::WriteStream& out,
                        const irs::PostingMeta& meta) {
  writer.Encode(out, meta);
}

inline size_t ReadRecord(const irs::byte_type* in, irs::IndexFeatures features,
                         irs::PostingMeta& meta) {
  return irs::PostingsReader::decode(in, features, meta);
}

class SeekPostings : public irs::lead::Node {
 public:
  using ptr = irs::memory::managed_ptr<SeekPostings>;

  irs::doc_id_t Value() const noexcept { return _doc; }

  virtual irs::PosAttr* Positions() noexcept = 0;

  virtual uint32_t GetFreq() noexcept = 0;

 protected:
  irs::doc_id_t _doc = irs::doc_limits::invalid();
};

template<typename Leaf>
class SeekPostingsImpl : public SeekPostings {
 public:
  template<typename... Args>
  explicit SeekPostingsImpl(Args&&... args) {
    _leaf.Prepare(std::forward<Args>(args)...);
  }

  irs::doc_id_t Next() final { return _doc = _leaf.Next(); }

  irs::doc_id_t Seek(irs::doc_id_t target) final {
    return _doc = _leaf.Seek(target);
  }

  irs::PosAttr* Positions() noexcept final {
    if constexpr (kPositions) {
      return &_leaf.Positions();
    } else {
      return nullptr;
    }
  }

  uint32_t GetFreq() noexcept final {
    if constexpr (kPositions) {
      return _leaf.Positions().DocFreq();
    } else {
      return 0;
    }
  }

 private:
  static constexpr bool kPositions = requires(Leaf& leaf) { leaf.Positions(); };

  Leaf _leaf;
};

inline irs::PostingsInputs OpenPostings(const IndexDir& dir,
                                        std::string_view segment) {
  const auto& files = dir.Tracker(segment).Files();
  const auto open = [&](std::string_view ext, uint8_t kind) {
    return files[irs::KindIndex(kind)].file == 0
             ? nullptr
             : dir.Open(irs::FileName(segment, ext),
                        duckdb::MappedFileAccess::RANDOM);
  };
  return {
    .doc = open(irs::PostingsWriter::kDocExt, irs::kDocFile),
    .pos = open(irs::PostingsWriter::kPosExt, irs::kPosFile),
    .pay = open(irs::PostingsWriter::kPayExt, irs::kPayFile),
  };
}

inline SeekPostings::ptr MakeSeekPostings(const irs::PostingMeta& meta,

                                          const irs::PostingsHandles& handles,
                                          irs::IndexFeatures layout,
                                          irs::IndexFeatures required,
                                          bool has_score_bounds) {
  return irs::Resolve<irs::InputAxis>(
    handles.doc, [&]<typename Input> -> SeekPostings::ptr {
      if (irs::IndexFeatures::None == (required & irs::IndexFeatures::Pos)) {
        return irs::memory::make_managed<
          SeekPostingsImpl<irs::detail::PostingLead<Input>>>(
          meta, handles.doc, layout, has_score_bounds);
      }
      return irs::Resolve<irs::detail::BoundsAxis>(
        has_score_bounds, [&]<bool Bounds> -> SeekPostings::ptr {
          if (irs::IndexFeatures::None !=
              (required & irs::IndexFeatures::Offs)) {
            return irs::memory::make_managed<
              SeekPostingsImpl<irs::detail::PostingPos<Input, Bounds, true>>>(
              meta, handles.doc, layout, *handles.pos, handles.pay);
          }
          return irs::memory::make_managed<
            SeekPostingsImpl<irs::detail::PostingPos<Input, Bounds, false>>>(
            meta, handles.doc, layout, *handles.pos, handles.pay);
        });
    });
}

// Materialized rows over a classic mock TermIterator's postings; batch
// entries slice them as inline spans.
class MockPostingsSpans {
 public:
  void Clear(irs::IndexFeatures features) {
    _docs.clear();
    _pos.clear();
    _offs_start.clear();
    _offs_end.clear();
    _bounds.assign(1, 0);
    _has_pos = irs::IsSubsetOf(
      irs::IndexFeatures::Freq | irs::IndexFeatures::Pos, features);
    _has_offs = _has_pos && irs::IsSubsetOf(irs::IndexFeatures::Offs, features);
  }

  void PushRow(irs::doc_id_t doc, uint32_t pos, const irs::OffsAttr* offs) {
    _docs.push_back(doc);
    _pos.push_back(pos);
    _offs_start.push_back(offs != nullptr ? offs->start : 0);
    _offs_end.push_back(offs != nullptr ? offs->end : 0);
  }

  void PushDoc(irs::doc_id_t doc, uint32_t freq) {
    for (uint32_t k = 0; k < std::max(1u, freq); ++k) {
      PushRow(doc, 0, nullptr);
    }
  }

  void EndTerm() { _bounds.push_back(_docs.size()); }

  irs::PostingsSpan SpanOf(size_t term) const noexcept {
    const auto b = _bounds[term];
    const auto e = _bounds[term + 1];
    return {.docs = _docs.data() + b,
            .pos = _has_pos ? _pos.data() + b : nullptr,
            .offs_start = _has_offs ? _offs_start.data() + b : nullptr,
            .offs_end = _has_offs ? _offs_end.data() + b : nullptr,
            .count = e - b};
  }

 private:
  std::vector<uint32_t> _docs;
  std::vector<uint32_t> _pos;
  std::vector<uint32_t> _offs_start;
  std::vector<uint32_t> _offs_end;
  std::vector<size_t> _bounds{0};
  bool _has_pos = false;
  bool _has_offs = false;
};

// Adapts a classic mock TermIterator to the flush writer's batched span
// contract: each batch drains the mock's per-term postings into flat rows
// (one row per position occurrence; freq-only docs replicate the row).
class BatchingTermIterator final : public irs::TermOnlyIterator {
 public:
  explicit BatchingTermIterator(irs::TermIterator& it) : _it{&it} {}

  irs::bytes_view value() const noexcept final { return _it->value(); }
  bool next() final { return _it->next(); }
  irs::TermPostings::ptr postings(irs::IndexFeatures features) const final {
    return _it->postings(features);
  }
  irs::Attribute* GetMutable(irs::TypeInfo::type_id type) noexcept final {
    return _it->GetMutable(type);
  }

  size_t NextTermsWithPostings(std::span<irs::bytes_view> terms,
                               std::span<irs::PostingRows> postings,
                               irs::IndexFeatures features) final {
    _spans.Clear(features);
    const bool has_freq = irs::IsSubsetOf(irs::IndexFeatures::Freq, features);
    const size_t base = _terms.size();
    size_t n = 0;
    while (n < std::min(terms.size(), postings.size()) && _it->next()) {
      _terms.emplace_back(_it->value());
      auto docs = Docs(_it->postings(features), features);
      auto* pos = docs->Positions();
      const auto* offs =
        pos != nullptr ? irs::get<irs::OffsAttr>(*pos) : nullptr;
      while (!irs::doc_limits::eof(docs->Next())) {
        const auto d = docs->Value();
        const uint32_t freq = has_freq ? docs->GetFreq() : 1;
        if (pos != nullptr) {
          bool any = false;
          while (pos->next()) {
            any = true;
            _spans.PushRow(d, pos->value(), offs);
          }
          if (!any) {
            _spans.PushDoc(d, freq);
          }
        } else {
          _spans.PushDoc(d, freq);
        }
      }
      _spans.EndTerm();
      ++n;
    }
    for (size_t i = 0; i < n; ++i) {
      postings[i] = {.span = _spans.SpanOf(i)};
      terms[i] = _terms[base + i];
    }
    return n;
  }

 private:
  irs::TermIterator* _it;
  MockPostingsSpans _spans;
  std::deque<irs::bstring> _terms;
};

class MockTermReader final : public irs::BasicTermReader {
 public:
  MockTermReader(irs::TermIterator& it, irs::FieldMeta meta)
    : _it{it}, _meta{std::move(meta)} {}

 private:
  irs::TermOnlyIterator::ptr iterator() const final {
    return irs::memory::to_managed<irs::TermOnlyIterator>(_it);
  }
  const irs::FieldMeta& meta() const { return _meta; }
  irs::field_id id() const final { return meta().id; }
  irs::FieldProperties properties() const final { return meta(); }

  mutable BatchingTermIterator _it;
  irs::FieldMeta _meta;
};

class FormatTestCase : public IndexTestBase {
 public:
  class TestPostings;

  class Position final : public irs::PosAttr {
   public:
    explicit Position(irs::IndexFeatures features) {
      if (irs::IndexFeatures::None != (features & irs::IndexFeatures::Offs)) {
        _poffs = &_offs;
      }
    }

    Attribute* GetMutable(irs::TypeInfo::type_id type) noexcept final {
      if (irs::Type<irs::OffsAttr>::id() == type) {
        return _poffs;
      }

      return nullptr;
    }

    bool next() final {
      if (_value == _end) {
        _value = _end = irs::pos_limits::eof();

        return false;
      }

      ++_value;
      EXPECT_TRUE(irs::pos_limits::valid(_value));

      const auto written = sprintf(_pay_data, "%u", _value);

      _offs.start = _value;
      _offs.end = _offs.start + written;
      return true;
    }

    void clear() { _offs.clear(); }

    void reset() final {
      SDB_ASSERT(false);  // unsupported
    }

   private:
    friend class TestPostings;

    uint32_t _end;
    irs::OffsAttr _offs;
    irs::OffsAttr* _poffs{};
    char _pay_data[21];  // enough to hold numbers up to max of uint64_t
  };

  class TestPostings : public irs::TermPostings {
   public:
    // DocId + Freq
    using docs_t = std::span<const std::pair<irs::doc_id_t, uint32_t>>;

    TestPostings(std::span<const std::pair<irs::doc_id_t, uint32_t>> docs,
                 irs::IndexFeatures features = irs::IndexFeatures::None)
      : _next(std::begin(docs)),
        _end(std::end(docs)),
        _pos_doc(std::begin(docs)),
        _pos(features),
        _has_pos{
          irs::IndexFeatures::None != (features & irs::IndexFeatures::Freq) &&
          irs::IndexFeatures::None != (features & irs::IndexFeatures::Pos)} {}

    uint32_t NextDocs(irs::doc_id_t* docs, uint32_t* freqs) final {
      uint32_t n = 0;
      for (; n != irs::doc_limits::kBlockSize && _next != _end; ++n, ++_next) {
        docs[n] = _next->first;
        freqs[n] = _next->second;
      }
      return n;
    }

    void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                       uint32_t n) final {
      for (uint32_t i = 0; i != n; ++i, ++_pos_k) {
        while (_pos_k == _pos_doc->second) {
          ++_pos_doc;
          _pos_k = 0;
        }
        const uint32_t value = _pos_doc->first + 1 + _pos_k;
        pos[i] = _pos_k == 0 ? value : 1;
        if (offs_start != nullptr) {
          offs_start[i] = pos[i];
          offs_len[i] = static_cast<uint32_t>(std::to_string(value).size());
        }
      }
    }

    irs::doc_id_t Next() {
      if (_next == _end) {
        return _doc = irs::doc_limits::eof();
      }

      std::tie(_doc, _freq) = *_next;

      EXPECT_TRUE(irs::doc_limits::valid(_doc));
      _pos._value = _doc;
      EXPECT_TRUE(irs::pos_limits::valid(_pos._value));
      _pos._end = _pos._value + _freq;
      _pos.clear();
      ++_next;

      return _doc;
    }

    irs::doc_id_t SeekTo(irs::doc_id_t target) {
      while (_doc < target) {
        Next();
      }
      return _doc;
    }

    irs::doc_id_t Value() const noexcept { return _doc; }

    uint32_t GetFreq() const { return _freq; }

    irs::PosAttr* Positions() noexcept { return _has_pos ? &_pos : nullptr; }

   private:
    docs_t::iterator _next;
    docs_t::iterator _end;
    docs_t::iterator _pos_doc;
    uint32_t _pos_k = 0;
    irs::doc_id_t _doc = irs::doc_limits::invalid();
    uint32_t _freq = 0;
    FormatTestCase::Position _pos;
    bool _has_pos;
  };

  bool supports_columnstore_headers() const noexcept { return true; }

  template<typename It>
  class Terms : public irs::TermIterator {
   public:
    using docs_type = std::vector<std::pair<irs::doc_id_t, uint32_t>>;

    Terms(const It& begin, const It& end) : _next(begin), _end(end) {
      SDB_ASSERT(std::is_sorted(begin, end));
      _docs.emplace_back((irs::doc_limits::min)(), 0);
    }

    Terms(const It& begin, const It& end, docs_type::const_iterator doc_begin,
          docs_type::const_iterator doc_end)
      : _docs(doc_begin, doc_end), _next(begin), _end(end) {
      SDB_ASSERT(std::is_sorted(begin, end));
    }

    bool next() final {
      if (_next == _end) {
        return false;
      }

      _val = *_next;
      ++_next;
      return true;
    }

    irs::bytes_view value() const noexcept final { return _val; }

    // Every term in this source carries the same doc list, so its record is
    // the same too.
    const irs::PostingMeta& cookie() const noexcept final { return _meta; }

    irs::TermPostings::ptr postings(
      irs::IndexFeatures /*features*/) const final {
      return irs::memory::make_managed<FormatTestCase::TestPostings>(_docs);
    }

    irs::Attribute* GetMutable(irs::TypeInfo::type_id) noexcept final {
      return nullptr;
    }

   private:
    irs::bytes_view _val;
    irs::PostingMeta _meta;
    docs_type _docs;
    It _next;
    It _end;
  };

  template<typename Actual>
  void AssertFrequencyAndPositions(TestPostings& expected, Actual& actual,
                                   irs::IndexFeatures features) {
    if (irs::doc_limits::eof(expected.Value())) {
      ASSERT_TRUE(irs::doc_limits::eof(actual.Value()));
      return;
    }

    ASSERT_EQ(expected.Value(), actual.Value());

    auto* expected_pos = expected.Positions();
    auto* actual_pos = actual.Positions();
    ASSERT_EQ(irs::IndexFeatures::None != (features & irs::IndexFeatures::Pos),
              actual_pos != nullptr);
    ASSERT_EQ(!expected_pos, !actual_pos);

    if (!expected_pos) {
      return;
    }

    ASSERT_EQ(expected.GetFreq(), actual.GetFreq());

    auto* expected_offset = irs::get<irs::OffsAttr>(*expected_pos);
    auto* actual_offset = irs::get<irs::OffsAttr>(*actual_pos);
    ASSERT_EQ(!expected_offset, !actual_offset);

    auto* expected_payload = irs::get<irs::PayAttr>(*expected_pos);
    auto* actual_payload = irs::get<irs::PayAttr>(*actual_pos);
    ASSERT_EQ(!expected_payload, !actual_payload);

    for (; expected_pos->next();) {
      ASSERT_TRUE(actual_pos->next());
      ASSERT_EQ(expected_pos->value(), actual_pos->value());

      if (expected_offset) {
        ASSERT_EQ(expected_offset->start, actual_offset->start);
        ASSERT_EQ(expected_offset->end, actual_offset->end);
      }

      if (expected_payload) {
        ASSERT_EQ(expected_payload->value, actual_payload->value);
      }
    }
    ASSERT_FALSE(actual_pos->next());
  }
};

}  // namespace tests
namespace irs {

// use base irs::position type for ancestors
template<>
struct Type<::tests::FormatTestCase::Position> : Type<irs::PosAttr> {};

}  // namespace irs
