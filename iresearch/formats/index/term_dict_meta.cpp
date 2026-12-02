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
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <limits>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/formats/index/term_dict_block_format.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::term_dict {
namespace {

constexpr duckdb::field_id_t kTermsRestartInterval = 0;
constexpr duckdb::field_id_t kTermsFields = 1;

constexpr duckdb::field_id_t kSpanBlock = 0;
constexpr duckdb::field_id_t kSpanExtraPages = 1;

constexpr duckdb::field_id_t kFieldId = 0;
constexpr duckdb::field_id_t kFieldLayout = 1;
constexpr duckdb::field_id_t kFieldDicts = 2;
constexpr duckdb::field_id_t kFieldBlocks = 3;
constexpr duckdb::field_id_t kFieldSpans = 4;
constexpr duckdb::field_id_t kFieldBlocksEnd = 5;
constexpr duckdb::field_id_t kFieldSeparators = 6;
constexpr duckdb::field_id_t kFieldOrdinalBytes = 7;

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
constexpr duckdb::field_id_t kDictIvf = 17;

constexpr duckdb::field_id_t kTextTotalFreq = 0;
constexpr duckdb::field_id_t kTextScoreBounds = 1;
constexpr duckdb::field_id_t kTextNorm = 2;

constexpr duckdb::field_id_t kIvfTree = 0;
constexpr duckdb::field_id_t kIvfStats = 1;
constexpr duckdb::field_id_t kIvfRootSize = 2;

[[noreturn]] void Unsupported(std::string_view what, uint64_t value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("term dictionary: unknown ", what, " ", value,
                          "; it was written by a newer release of SereneDB"));
}

void WriteBytes(duckdb::BinarySerializer& out, duckdb::field_id_t id,
                const char* tag, const std::string& bytes) {
  SDB_ENSURE(bytes.size() <= std::numeric_limits<uint32_t>::max(),
             "term dictionary: ", tag, " of ", bytes.size(), " bytes");
  out.WriteProperty(id, tag, bytes);
}

void WriteOptionalBytes(duckdb::BinarySerializer& out, duckdb::field_id_t id,
                        const char* tag, const std::string& bytes) {
  if (!bytes.empty()) {
    WriteBytes(out, id, tag, bytes);
  }
}

bool Empty(const TextHead& text) noexcept {
  return text.total_freq == 0 && !text.has_score_bounds &&
         !field_limits::valid(text.norm);
}

void WriteSlot(duckdb::BinarySerializer& out, const FieldHead& head) {
  SDB_ASSERT(head.term_count == 1 && head.features == IndexFeatures::None &&
             head.min.empty() && Empty(head.text) && head.levels.empty());
  WriteBytes(out, kSlotRecord, "record", head.record);
}

void WriteText(duckdb::BinarySerializer& out, const TextHead& text) {
  out.WritePropertyWithDefault<uint64_t>(kTextTotalFreq, "total_freq",
                                         text.total_freq, 0);
  out.WritePropertyWithDefault<bool>(kTextScoreBounds, "has_score_bounds",
                                     text.has_score_bounds, false);
  out.WritePropertyWithDefault<uint64_t>(kTextNorm, "norm", text.norm,
                                         field_limits::invalid());
}

void WriteKeyed(duckdb::BinarySerializer& out, const FieldHead& head) {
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
  WriteOptionalBytes(out, kDictMin, "min", head.min);
  if (head.term_count == 1) {
    WriteBytes(out, kDictRecord, "record", head.record);
  } else {
    WriteBytes(out, kDictMax, "max", head.max);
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
  SDB_ASSERT(head.term_count != 1 || head.fsst_table.empty());
  WriteOptionalBytes(out, kDictFsst, "fsst_table", head.fsst_table);
  SDB_ASSERT(
    head.levels.empty() ||
    (IsSubsetOf(IndexFeatures::Ranges, head.features) && head.width != 0));
  out.WriteOptionalList(
    kDictLevels, "levels", head.levels.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& level) {
        SDB_ASSERT(head.levels[i].levels.empty());
        WriteKeyed(level, head.levels[i]);
      });
    });
  SDB_ASSERT(head.term_count != 1 || head.index.size == 0);
  out.WritePropertyWithDefault<uint64_t>(kDictIndex, "index", head.index.size,
                                         0);
  SDB_ASSERT(!head.ivf || head.member == DictMember::Strings);
  out.WriteOptionalObject(
    kDictIvf, "ivf", static_cast<bool>(head.ivf),
    [&](duckdb::BinarySerializer& ivf) {
      ivf.WriteProperty<uint64_t>(kIvfTree, "tree", head.ivf->tree);
      ivf.WriteProperty<uint64_t>(kIvfStats, "stats", head.ivf->stats);
      ivf.WriteProperty<uint64_t>(kIvfRootSize, "root_size",
                                  head.ivf->root_size);
    });
}

void WriteField(duckdb::BinarySerializer& out, const TermsGroup& group,
                std::span<const FieldHead> dicts) {
  SDB_ASSERT(group.id == dicts.front().id);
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
                              WriteKeyed(object, head);
                            } else {
                              WriteSlot(object, head);
                            }
                          });
    }
  });
  out.WritePropertyWithDefault<uint32_t>(kFieldBlocks, "blocks", group.blocks,
                                         0);
  out.WriteOptionalList(
    kFieldSpans, "spans", group.spans.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& span) {
        span.WriteProperty<uint32_t>(kSpanBlock, "block", group.spans[i].block);
        span.WriteProperty<uint32_t>(kSpanExtraPages, "extra_pages",
                                     group.spans[i].extra);
      });
    });
  out.WritePropertyWithDefault<uint64_t>(kFieldBlocksEnd, "blocks_end",
                                         group.blocks_end, 0);
  out.WritePropertyWithDefault<uint64_t>(kFieldSeparators, "separators",
                                         group.separators.size, 0);
  out.WritePropertyWithDefault<uint32_t>(kFieldOrdinalBytes, "ordinal_bytes",
                                         group.ordinal_bytes, 1);
}

void ReadSlot(duckdb::BinaryDeserializer& in, FieldHead& head) {
  head.term_count = 1;
  head.record = in.ReadProperty<std::string>(kSlotRecord, "record");
  if (head.record.empty()) {
    Corrupted("record", head.id);
  }
}

void ReadText(duckdb::BinaryDeserializer& in, TextHead& text) {
  text.total_freq = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTextTotalFreq, "total_freq", 0);
  text.has_score_bounds = in.ReadPropertyWithExplicitDefault<bool>(
    kTextScoreBounds, "has_score_bounds", false);
  text.norm = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kTextNorm, "norm", field_limits::invalid());
}

void ReadKeyed(duckdb::BinaryDeserializer& in, FieldHead& head) {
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
  head.min = in.ReadPropertyWithDefault<std::string>(kDictMin, "min");
  if (head.term_count == 1) {
    head.record = in.ReadProperty<std::string>(kDictRecord, "record");
    if (head.record.empty()) {
      Corrupted("record", head.id);
    }
  } else {
    head.max = in.ReadProperty<std::string>(kDictMax, "max");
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
    in.ReadPropertyWithDefault<std::string>(kDictFsst, "fsst_table");
  if (head.term_count == 1 && !head.fsst_table.empty()) {
    Corrupted("FSST table", head.id);
  }
  in.ReadOptionalList(
    kDictLevels, "levels",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& object) {
        if (head.levels.size() == kMaxRangeLevels) {
          Corrupted("range level", head.id);
        }
        auto& level = head.levels.emplace_back();
        level.id = head.id;
        level.layout = head.layout;
        level.member = head.member;
        ReadKeyed(object, level);
        if (level.term_count < 2 || level.width != head.width ||
            level.features != head.features || !level.levels.empty()) {
          Corrupted("range level", head.id);
        }
      });
    });
  head.index.size =
    in.ReadPropertyWithExplicitDefault<uint64_t>(kDictIndex, "index", 0);
  in.ReadOptionalObject(kDictIvf, "ivf", [&](duckdb::BinaryDeserializer& ivf) {
    head.ivf = IvfHead{
      .tree = ivf.ReadProperty<uint64_t>(kIvfTree, "tree"),
      .stats = ivf.ReadProperty<uint64_t>(kIvfStats, "stats"),
      .root_size = ivf.ReadProperty<uint64_t>(kIvfRootSize, "root_size"),
    };
  });
  const bool ranged =
    IsSubsetOf(IndexFeatures::Ranges, head.features) && head.width != 0;
  if ((!head.levels.empty() && (!ranged || head.term_count == 1 ||
                                head.member != DictMember::Numbers)) ||
      (head.term_count == 1 && head.index.size != 0) ||
      (field_limits::valid(head.text.norm) &&
       !IsSubsetOf(IndexFeatures::Norm, head.features)) ||
      (head.ivf && head.member != DictMember::Strings)) {
    Corrupted("dictionary", head.id);
  }
}

void ReadField(duckdb::BinaryDeserializer& in, std::vector<FieldHead>& fields,
               TermsGroup& group) {
  const auto id = in.ReadProperty<uint64_t>(kFieldId, "id");
  group.id = id;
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
                                     ReadKeyed(object, head);
                                   } else {
                                     ReadSlot(object, head);
                                   }
                                 });
    }
  });
  if (fields.size() == first) {
    Corrupted("empty field", id);
  }
  group.blocks =
    in.ReadPropertyWithExplicitDefault<uint32_t>(kFieldBlocks, "blocks", 0);
  in.ReadOptionalList(
    kFieldSpans, "spans",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& span) {
        group.spans.push_back({
          .block = span.ReadProperty<uint32_t>(kSpanBlock, "block"),
          .extra = span.ReadProperty<uint32_t>(kSpanExtraPages, "extra_pages"),
        });
      });
    });
  group.blocks_end = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kFieldBlocksEnd, "blocks_end", 0);
  group.separators.size = in.ReadPropertyWithExplicitDefault<uint64_t>(
    kFieldSeparators, "separators", 0);
  group.ordinal_bytes = in.ReadPropertyWithExplicitDefault<uint32_t>(
    kFieldOrdinalBytes, "ordinal_bytes", 1);
  if (group.ordinal_bytes == 0 || group.ordinal_bytes > kMaxOrdinalBytes) {
    Unsupported("ordinal width", group.ordinal_bytes);
  }
  uint64_t keyed = 0;
  for (size_t i = first; i != fields.size(); ++i) {
    const auto& head = fields[i];
    keyed += head.term_count > 1 ? 1 + head.levels.size() : 0;
    if (head.term_count > 1 &&
        (head.first_block >= group.blocks || head.last_block >= group.blocks)) {
      Corrupted("block range", id);
    }
  }
  if (keyed > OrdinalLimit(group.ordinal_bytes)) {
    Corrupted("ordinal width");
  }
}

}  // namespace

void WriteTerms(duckdb::BinarySerializer& out, const TermsMeta& terms) {
  out.WriteProperty<uint32_t>(kTermsRestartInterval, "restart_interval",
                              kRestartInterval);
  std::span<const FieldHead> heads{terms.fields};
  out.WriteList(
    kTermsFields, "fields", terms.groups.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& group = terms.groups[i];
      size_t end = 0;
      while (end != heads.size() && heads[end].id == group.id) {
        SDB_ASSERT(end == 0 || heads[end - 1].member < heads[end].member);
        ++end;
      }
      SDB_ASSERT(end != 0);
      list.WriteObject([&](duckdb::BinarySerializer& field) {
        WriteField(field, group, heads.first(end));
      });
      heads = heads.subspan(end);
    });
  SDB_ASSERT(heads.empty());
}

TermsMeta ReadTerms(duckdb::BinaryDeserializer& in) {
  const auto restart =
    in.ReadProperty<uint32_t>(kTermsRestartInterval, "restart_interval");
  if (restart != kRestartInterval) {
    Unsupported("restart interval", restart);
  }
  TermsMeta terms;
  in.ReadList(kTermsFields, "fields",
              [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                list.ReadObject([&](duckdb::BinaryDeserializer& field) {
                  ReadField(field, terms.fields, terms.groups.emplace_back());
                });
              });
  return terms;
}

std::span<FieldHead> HeadsOf(std::vector<FieldHead>& fields,
                             field_id id) noexcept {
  const auto first = absl::c_lower_bound(
    fields, id,
    [](const FieldHead& head, field_id key) { return head.id < key; });
  auto last = first;
  while (last != fields.end() && last->id == id) {
    ++last;
  }
  return {first, last};
}

bool PlaceSections(TermsGroup& group, std::span<FieldHead> heads,
                   uint64_t end) noexcept {
  if (group.blocks_end > end) {
    return false;
  }
  uint64_t at = group.blocks_end;
  const auto place = [&](Section& section) {
    if (section.size > end - at) {
      return false;
    }
    section.offset = at;
    at += section.size;
    return true;
  };
  if (!place(group.separators)) {
    return false;
  }
  for (auto& head : heads) {
    if (!place(head.index)) {
      return false;
    }
    for (auto& level : head.levels) {
      if (!place(level.index)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace irs::term_dict
