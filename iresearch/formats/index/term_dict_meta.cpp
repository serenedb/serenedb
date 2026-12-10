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

#include "iresearch/formats/index/term_dict_meta.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <limits>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/formats/index/term_dict_block_format.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_index.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::term_dict {
namespace {

constexpr duckdb::field_id_t kTermsRestartInterval = 0;
constexpr duckdb::field_id_t kTermsBlocks = 1;
constexpr duckdb::field_id_t kTermsFirstPage = 2;
constexpr duckdb::field_id_t kTermsSpans = 3;
constexpr duckdb::field_id_t kTermsBlocksEnd = 4;
constexpr duckdb::field_id_t kTermsFields = 5;
constexpr duckdb::field_id_t kTermsOrdinalBytes = 6;

constexpr duckdb::field_id_t kSpanBlock = 0;
constexpr duckdb::field_id_t kSpanExtraPages = 1;

constexpr duckdb::field_id_t kFieldId = 0;
constexpr duckdb::field_id_t kFieldLayout = 1;
constexpr duckdb::field_id_t kFieldDicts = 2;

constexpr duckdb::field_id_t DictProperty(DictMember member) noexcept {
  return static_cast<duckdb::field_id_t>(member);
}

constexpr std::string_view kMemberTags[kDictMembers]{
  "string", "numeric", "false", "true", "sql_null", "json_null", "null_element",
};

constexpr const char* MemberTag(DictMember member) noexcept {
  return kMemberTags[static_cast<size_t>(member)].data();
}

constexpr duckdb::field_id_t kSlotRecord = 0;

constexpr duckdb::field_id_t kDictFeatures = 0;
constexpr duckdb::field_id_t kDictTermCount = 1;
constexpr duckdb::field_id_t kDictDocCount = 2;
constexpr duckdb::field_id_t kDictWidth = 3;
constexpr duckdb::field_id_t kDictMin = 4;
constexpr duckdb::field_id_t kDictRecord = 5;
constexpr duckdb::field_id_t kDictMax = 6;
constexpr duckdb::field_id_t kDictFirstBlock = 7;
constexpr duckdb::field_id_t kDictFirstEntry = 8;
constexpr duckdb::field_id_t kDictFirstRecord = 9;
constexpr duckdb::field_id_t kDictLastBlock = 10;
constexpr duckdb::field_id_t kDictLastEntry = 11;
constexpr duckdb::field_id_t kDictText = 12;
constexpr duckdb::field_id_t kDictSingleValued = 13;
constexpr duckdb::field_id_t kDictFsst = 14;
constexpr duckdb::field_id_t kDictLevels = 15;
constexpr duckdb::field_id_t kDictIndex = 16;

constexpr duckdb::field_id_t kTextTotalFreq = 0;
constexpr duckdb::field_id_t kTextScoreBounds = 1;
constexpr duckdb::field_id_t kTextNorm = 2;

[[noreturn]] void Unsupported(std::string_view what, uint64_t value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("term dictionary: unknown ", what, " ", value,
                          "; it was written by a newer release of SereneDB"));
}

void WriteBytes(duckdb::BinarySerializer& out, duckdb::field_id_t id,
                const char* tag, bytes_view bytes) {
  SDB_ENSURE(bytes.size() <= std::numeric_limits<uint32_t>::max(),
             "term dictionary: ", tag, " of ", bytes.size(), " bytes");
  out.WriteProperty(id, tag, bytes.data(), bytes.size());
}

void WriteOptionalBytes(duckdb::BinarySerializer& out, duckdb::field_id_t id,
                        const char* tag, bytes_view bytes) {
  if (!bytes.empty()) {
    WriteBytes(out, id, tag, bytes);
  }
}

void WriteRecord(duckdb::BinarySerializer& out, duckdb::field_id_t id,
                 const TermRecord& record) {
  WriteBytes(out, id, "record", {record.bytes.data(), record.size});
}

duckdb::string_t ReadValue(duckdb::InputFileReader& stream,
                           ArenaAllocator& arena, std::string_view what,
                           field_id field) {
  const auto size = stream.ReadVarint<uint32_t>();
  if (size > stream.Available()) {
    Corrupted(what, field);
  }
  if (size <= duckdb::string_t::INLINE_LENGTH) {
    std::array<char, duckdb::string_t::INLINE_LENGTH> inlined;
    stream.ReadData(reinterpret_cast<duckdb::data_ptr_t>(inlined.data()), size);
    return duckdb::string_t{std::string_view{inlined.data(), size}};
  }
  auto* data = arena.Allocate<char>(size);
  stream.ReadData(reinterpret_cast<duckdb::data_ptr_t>(data), size);
  return duckdb::string_t{std::string_view{data, size}};
}

duckdb::string_t ReadBytes(duckdb::BinaryDeserializer& in,
                           duckdb::InputFileReader& stream,
                           duckdb::field_id_t id, const char* tag,
                           ArenaAllocator& arena, field_id field) {
  in.OnPropertyBegin(id, tag);
  auto bytes = ReadValue(stream, arena, tag, field);
  in.OnPropertyEnd();
  return bytes;
}

duckdb::string_t ReadOptionalBytes(duckdb::BinaryDeserializer& in,
                                   duckdb::InputFileReader& stream,
                                   duckdb::field_id_t id, const char* tag,
                                   ArenaAllocator& arena, field_id field) {
  duckdb::string_t bytes{std::string_view{}};
  const bool present = in.OnOptionalPropertyBegin(id, tag);
  if (present) {
    bytes = ReadValue(stream, arena, tag, field);
  }
  in.OnOptionalPropertyEnd(present);
  return bytes;
}

void ReadRecord(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
                duckdb::field_id_t id, FieldHead& head) {
  in.OnPropertyBegin(id, "record");
  const auto size = stream.ReadVarint<uint32_t>();
  if (size == 0 || size > kMaxRecordBytes || size > stream.Available()) {
    Corrupted("record", head.id);
  }
  stream.ReadData(head.record.bytes.data(), size);
  head.record.size = size;
  in.OnPropertyEnd();
}

bool Empty(const TextHead& text) noexcept {
  return text.total_freq == 0 && !text.has_score_bounds &&
         !field_limits::valid(text.norm);
}

void WriteSlot(duckdb::BinarySerializer& out, const FieldHead& head) {
  SDB_ASSERT(head.term_count == 1 && head.features == IndexFeatures::None &&
             head.min.Empty() && Empty(head.text) && head.levels.empty());
  WriteRecord(out, kSlotRecord, head.record);
}

void WriteText(duckdb::BinarySerializer& out, const TextHead& text) {
  out.WritePropertyWithDefault<uint64_t>(kTextTotalFreq, "total_freq",
                                         text.total_freq, 0);
  out.WritePropertyWithDefault<bool>(kTextScoreBounds, "has_score_bounds",
                                     text.has_score_bounds, false);
  out.WritePropertyWithDefault<uint64_t>(kTextNorm, "norm", text.norm,
                                         field_limits::invalid());
}

void WriteKeyed(duckdb::BinarySerializer& out, const FieldHead& head,
                duckdb::MemoryStream& scratch) {
  SDB_ASSERT(head.member == DictMember::Strings || Empty(head.text));
  SDB_ASSERT(head.member == DictMember::Numbers || head.levels.empty());
  out.WritePropertyWithDefault<uint32_t>(
    kDictFeatures, "features", static_cast<uint32_t>(head.features), 0);
  out.WritePropertyWithDefault<uint64_t>(kDictTermCount, "term_count",
                                         head.term_count, 1);
  if (head.term_count != 1) {
    out.WriteProperty<uint64_t>(kDictDocCount, "doc_count", head.doc_count);
  }
  out.WritePropertyWithDefault<uint32_t>(kDictWidth, "width", head.width, 0);
  WriteOptionalBytes(out, kDictMin, "min", head.min.AsBytesView());
  if (head.term_count == 1) {
    WriteRecord(out, kDictRecord, head.record);
  } else {
    WriteBytes(out, kDictMax, "max", head.max.AsBytesView());
    out.WriteProperty<uint32_t>(kDictFirstBlock, "first_block",
                                head.first_block);
    out.WritePropertyWithDefault<uint32_t>(kDictFirstEntry, "first_entry",
                                           head.first_entry, 0);
    out.WritePropertyWithDefault<uint32_t>(kDictFirstRecord, "first_record",
                                           head.first_record, 0);
    out.WriteProperty<uint32_t>(kDictLastBlock, "last_block", head.last_block);
    out.WriteProperty<uint32_t>(kDictLastEntry, "last_entry", head.last_entry);
  }
  out.WriteOptionalObject(
    kDictText, "text", !Empty(head.text),
    [&](duckdb::BinarySerializer& object) { WriteText(object, head.text); });
  if (head.term_count != 1) {
    out.WritePropertyWithDefault<bool>(kDictSingleValued, "single_valued",
                                       head.single_valued, false);
  }
  SDB_ASSERT(head.term_count != 1 || head.fsst_table.Empty());
  WriteOptionalBytes(out, kDictFsst, "fsst_table",
                     head.fsst_table.AsBytesView());
  SDB_ASSERT(
    head.levels.empty() ||
    (IsSubsetOf(IndexFeatures::Ranges, head.features) && head.width != 0));
  out.WriteOptionalList(
    kDictLevels, "levels", head.levels.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& level) {
        SDB_ASSERT(head.levels[i].levels.empty());
        WriteKeyed(level, head.levels[i], scratch);
      });
    });
  SDB_ASSERT(head.term_count != 1 || head.index.trie.Empty());
  if (!head.index.trie.Empty()) {
    scratch.Rewind();
    WriteTrie(scratch, head.index, GatesTerms(head.member, head.width));
    WriteBytes(out, kDictIndex, "index",
               {scratch.GetData(), scratch.GetPosition()});
  }
}

void WriteField(duckdb::BinarySerializer& out, std::span<const FieldHead> dicts,
                duckdb::MemoryStream& scratch) {
  const auto layout = dicts.front().layout;
  out.WriteProperty<uint64_t>(kFieldId, "id", dicts.front().id);
  out.WritePropertyWithDefault<uint8_t>(
    kFieldLayout, "layout", static_cast<uint8_t>(layout),
    static_cast<uint8_t>(DictLayout::String));
  out.WriteObject(kFieldDicts, "dicts", [&](duckdb::BinarySerializer& members) {
    for (const auto& head : dicts) {
      SDB_ASSERT(head.layout == layout &&
                 Contains({.layout = layout, .member = head.member}));
      members.WriteObject(DictProperty(head.member), MemberTag(head.member),
                          [&](duckdb::BinarySerializer& object) {
                            if (IsTermMember(head.member)) {
                              WriteKeyed(object, head, scratch);
                            } else {
                              WriteSlot(object, head);
                            }
                          });
    }
  });
}

void ReadSlot(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
              FieldHead& head) {
  head.term_count = 1;
  ReadRecord(in, stream, kSlotRecord, head);
}

void ReadText(duckdb::BinaryDeserializer& in, TextHead& text) {
  text.total_freq = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTextTotalFreq, "total_freq", 0);
  text.has_score_bounds = in.ReadPropertyWithExplicitDefault<bool>(
    kTextScoreBounds, "has_score_bounds", false);
  text.norm = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTextNorm, "norm", field_limits::invalid());
}

void ReadKeyed(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
               FieldHead& head, ArenaAllocator& arena) {
  const auto features =
    in.ReadPropertyWithExplicitDefault<uint32_t>(kDictFeatures, "features", 0);
  if ((features & ~static_cast<uint32_t>(IndexFeatures::Max)) != 0) {
    Unsupported("index features", features);
  }
  head.features = static_cast<IndexFeatures>(features);
  head.term_count = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kDictTermCount, "term_count", 1);
  if (head.term_count == 0) {
    Corrupted("term count", head.id);
  }
  if (head.term_count != 1) {
    head.doc_count = in.ReadProperty<uint64_t>(kDictDocCount, "doc_count");
  }
  head.width =
    in.ReadPropertyWithExplicitDefault<uint32_t>(kDictWidth, "width", 0);
  head.min = ReadOptionalBytes(in, stream, kDictMin, "min", arena, head.id);
  if (head.term_count == 1) {
    ReadRecord(in, stream, kDictRecord, head);
  } else {
    head.max = ReadBytes(in, stream, kDictMax, "max", arena, head.id);
    if (head.max.AsBytesView() <= head.min.AsBytesView()) {
      Corrupted("record", head.id);
    }
    head.first_block =
      in.ReadProperty<uint32_t>(kDictFirstBlock, "first_block");
    head.first_entry = in.ReadPropertyWithExplicitDefault<uint32_t>(
      kDictFirstEntry, "first_entry", 0);
    head.first_record = in.ReadPropertyWithExplicitDefault<uint32_t>(
      kDictFirstRecord, "first_record", 0);
    head.last_block = in.ReadProperty<uint32_t>(kDictLastBlock, "last_block");
    head.last_entry = in.ReadProperty<uint32_t>(kDictLastEntry, "last_entry");
  }
  if (head.member == DictMember::Strings) {
    in.ReadOptionalObject(
      kDictText, "text",
      [&](duckdb::BinaryDeserializer& object) { ReadText(object, head.text); });
  }
  head.single_valued =
    head.term_count == 1 || in.ReadPropertyWithExplicitDefault<bool>(
                              kDictSingleValued, "single_valued", false);
  head.fsst_table =
    ReadOptionalBytes(in, stream, kDictFsst, "fsst_table", arena, head.id);
  if (head.term_count == 1 && !head.fsst_table.Empty()) {
    Corrupted("FSST table", head.id);
  }
  ArenaAppender<FieldHead> levels{arena};
  in.ReadOptionalList(
    kDictLevels, "levels",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& object) {
        if (levels.size() == kMaxRangeLevels) {
          Corrupted("range level", head.id);
        }
        auto& level = levels.emplace_back();
        level.id = head.id;
        level.layout = head.layout;
        level.member = head.member;
        ReadKeyed(object, stream, level, arena);
        if (level.term_count < 2 || level.width != head.width ||
            level.features != head.features || !level.levels.empty()) {
          Corrupted("range level", head.id);
        }
      });
    });
  head.levels = levels.Finish();
  const bool indexed = in.OnOptionalPropertyBegin(kDictIndex, "index");
  if (indexed) {
    if (head.term_count == 1 || head.last_block <= head.first_block) {
      Corrupted("dictionary", head.id);
    }
    const auto size = stream.ReadVarint<uint64_t>();
    head.index = ReadTrie(stream, size, head.last_block - head.first_block + 1,
                          GatesTerms(head.member, head.width), head.id, arena);
  }
  in.OnOptionalPropertyEnd(indexed);
  const bool ranged =
    IsSubsetOf(IndexFeatures::Ranges, head.features) && head.width != 0;
  if ((!head.levels.empty() && (!ranged || head.term_count == 1 ||
                                head.member != DictMember::Numbers)) ||
      ((head.term_count == 1 || head.first_block == head.last_block) ==
       indexed) ||
      (field_limits::valid(head.text.norm) &&
       !IsSubsetOf(IndexFeatures::Norm, head.features))) {
    Corrupted("dictionary", head.id);
  }
}

void ReadField(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
               TrackedVector<FieldHead>& fields, ArenaAllocator& arena) {
  const auto id = in.ReadProperty<uint64_t>(kFieldId, "id");
  if (!fields.empty() && fields.back().id >= id) {
    Corrupted("field order", id);
  }
  const auto layout = in.ReadPropertyWithExplicitDefault<uint8_t>(
    kFieldLayout, "layout", static_cast<uint8_t>(DictLayout::String));
  if (layout >= kDictLayouts) {
    Unsupported("dictionary layout", layout);
  }
  const auto first = fields.size();
  in.ReadObject(kFieldDicts, "dicts", [&](duckdb::BinaryDeserializer& members) {
    for (const auto member : LayoutMembers(static_cast<DictLayout>(layout))) {
      members.ReadOptionalObject(DictProperty(member), MemberTag(member),
                                 [&](duckdb::BinaryDeserializer& object) {
                                   auto& head = fields.emplace_back();
                                   head.id = id;
                                   head.layout =
                                     static_cast<DictLayout>(layout);
                                   head.member = member;
                                   if (IsTermMember(member)) {
                                     ReadKeyed(object, stream, head, arena);
                                   } else {
                                     ReadSlot(object, stream, head);
                                   }
                                 });
    }
  });
  if (fields.size() == first) {
    Corrupted("empty field", id);
  }
}

}  // namespace

void WriteTerms(duckdb::BinarySerializer& out, const TermsMeta& terms) {
  out.WriteProperty<uint32_t>(kTermsRestartInterval, "restart_interval",
                              kRestartInterval);
  out.WritePropertyWithDefault<uint32_t>(kTermsBlocks, "blocks", terms.blocks,
                                         0);
  out.WritePropertyWithDefault<uint64_t>(kTermsFirstPage, "first_page",
                                         terms.first_page, 0);
  out.WriteOptionalList(
    kTermsSpans, "spans", terms.spans.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& span) {
        span.WriteProperty<uint32_t>(kSpanBlock, "block", terms.spans[i].block);
        span.WriteProperty<uint32_t>(kSpanExtraPages, "extra_pages",
                                     terms.spans[i].extra);
      });
    });
  out.WritePropertyWithDefault<uint64_t>(kTermsBlocksEnd, "blocks_end",
                                         terms.blocks_end, 0);
  const std::span<const FieldHead> heads{terms.fields};
  size_t fields = 0;
  for (size_t i = 0; i != heads.size(); ++i) {
    fields += i == 0 || heads[i - 1].id != heads[i].id;
  }
  auto allocator =
    DuckAllocator(TrackedAllocator<>{terms.fields.get_allocator()});
  duckdb::MemoryStream scratch{allocator};
  out.WriteList(kTermsFields, "fields", fields,
                [&, at = size_t{0}](duckdb::BinarySerializer::List& list,
                                    duckdb::idx_t) mutable {
                  auto end = at + 1;
                  while (end != heads.size() && heads[end].id == heads[at].id) {
                    SDB_ASSERT(heads[end - 1].member < heads[end].member);
                    ++end;
                  }
                  list.WriteObject([&](duckdb::BinarySerializer& field) {
                    WriteField(field, heads.subspan(at, end - at), scratch);
                  });
                  at = end;
                });
  out.WritePropertyWithDefault<uint32_t>(kTermsOrdinalBytes, "ordinal_bytes",
                                         terms.ordinal_bytes, 1);
}

TermsMeta ReadTerms(duckdb::BinaryDeserializer& in,
                    duckdb::InputFileReader& stream, uint64_t data_size,
                    TrackedAllocator<> alloc) {
  const auto restart =
    in.ReadProperty<uint32_t>(kTermsRestartInterval, "restart_interval");
  if (restart != kRestartInterval) {
    Unsupported("restart interval", restart);
  }
  TermsMeta terms{alloc};
  terms.blocks =
    in.ReadPropertyWithExplicitDefault<uint32_t>(kTermsBlocks, "blocks", 0);
  terms.first_page = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTermsFirstPage, "first_page", 0);
  in.ReadOptionalList(
    kTermsSpans, "spans",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& span) {
        terms.spans.push_back({
          .block = span.ReadProperty<uint32_t>(kSpanBlock, "block"),
          .extra = span.ReadProperty<uint32_t>(kSpanExtraPages, "extra_pages"),
        });
      });
    });
  terms.blocks_end = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTermsBlocksEnd, "blocks_end", 0);
  auto& arena = *terms.arena;
  in.ReadList(kTermsFields, "fields",
              [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                list.ReadObject([&](duckdb::BinaryDeserializer& field) {
                  ReadField(field, stream, terms.fields, arena);
                });
              });
  terms.ordinal_bytes = in.ReadPropertyWithExplicitDefault<uint32_t>(
    kTermsOrdinalBytes, "ordinal_bytes", 1);
  if (terms.ordinal_bytes == 0 || terms.ordinal_bytes > kMaxOrdinalBytes) {
    Unsupported("ordinal width", terms.ordinal_bytes);
  }
  uint64_t keyed = 0;
  for (const auto& head : terms.fields) {
    keyed += head.term_count > 1 ? 1 + head.levels.size() : 0;
  }
  if (keyed > OrdinalLimit(terms.ordinal_bytes)) {
    Corrupted("ordinal width");
  }
  if (terms.blocks_end > data_size) {
    Corrupted("block directory");
  }
  return terms;
}

}  // namespace irs::term_dict
