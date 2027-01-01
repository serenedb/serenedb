////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/cast/nested_to_varchar.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/value_text.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/rows.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {
namespace {

const ByteSet QUOTE_BYTES("\"'(),:=[\\]{}");
const ByteSet OWN_TEXT_QUOTE_BYTES(",'\"\\()[]{}=");

constexpr std::string_view NULL_TEXT = "NULL";
constexpr std::string_view NULL_KEY_TEXT = "invalid";

const ByteSet* QuoteBytesOf(BindCastInput& input, const LogicalType& type) {
  if (!type.IsNested()) {
    return &QUOTE_BYTES;
  }
  if (type.IsNamed() &&
      input.function_set.HasExactRegisteredCast(type, LogicalType::VARCHAR)) {
    return &OWN_TEXT_QUOTE_BYTES;
  }
  return nullptr;
}

IRS_FORCE_INLINE bool NeedsQuotes(std::string_view text,
                                  const ByteSet& quote_bytes) {
  return text.empty() || absl::ascii_isspace(text.front()) ||
         absl::ascii_isspace(text.back()) ||
         absl::EqualsIgnoreCase(text, "null") || quote_bytes.In(text);
}

idx_t QuotedLength(std::string_view text) {
  return text.size() + CountSpecials(text, MatchAny('\'', '\\')) + 2;
}

char* WriteQuotedText(char* out, std::string_view text) {
  *out = '\'';
  char* end = WritePrefixed(out + 1, text, MatchAny('\'', '\\'), '\\');
  *end++ = '\'';
  return end;
}

IRS_FORCE_INLINE idx_t StringLength(std::string_view text,
                                    const ByteSet* quote_bytes,
                                    bool& needs_quotes) {
  needs_quotes = quote_bytes && NeedsQuotes(text, *quote_bytes);
  return needs_quotes ? QuotedLength(text) : text.size();
}

IRS_FORCE_INLINE char* WriteString(char* out, std::string_view text,
                                   bool needs_quotes) {
  if (needs_quotes) {
    return WriteQuotedText(out, text);
  }
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

IRS_FORCE_INLINE char* WriteNullText(char* out) {
  memcpy(out, NULL_TEXT.data(), NULL_TEXT.size());
  return out + NULL_TEXT.size();
}

class NestedTextLength {
 public:
  explicit NestedTextLength(bool* needs_quotes) : _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) { _length += text.size(); }

  IRS_FORCE_INLINE void Value(idx_t idx, const ByteSet* quote_bytes, bool valid,
                              const string_t& value) {
    if (valid) {
      _length += StringLength(value.AsView(), quote_bytes, _needs_quotes[idx]);
    } else {
      Raw(NULL_TEXT);
    }
  }

  idx_t Length() const { return _length; }

 private:
  bool* _needs_quotes;
  idx_t _length = 0;
};

class NestedTextWriter {
 public:
  NestedTextWriter(char* out, const bool* needs_quotes)
    : _out(out), _needs_quotes(needs_quotes) {}

  IRS_FORCE_INLINE void Raw(std::string_view text) {
    memcpy(_out, text.data(), text.size());
    _out += text.size();
  }

  IRS_FORCE_INLINE void Value(idx_t idx, const ByteSet*, bool valid,
                              const string_t& value) {
    if (valid) {
      _out = WriteString(_out, value.AsView(), _needs_quotes[idx]);
    } else {
      Raw(NULL_TEXT);
    }
  }

  const char* End() const { return _out; }

 private:
  char* _out;
  const bool* _needs_quotes;
};

class NestedTextRows {
 public:
  NestedTextRows(Vector& result, idx_t count)
    : _rows(FlatVector::Writer<string_t>(result, count)) {}
  NestedTextRows(NestedTextRows&&) = delete;

  void WriteNull() { _rows.WriteNull(); }

  template<typename WALK>
  IRS_FORCE_INLINE void Write(idx_t max_values, WALK&& walk) {
    if (max_values > _capacity) [[unlikely]] {
      _capacity = std::bit_ceil(max_values);
      _many = std::make_unique_for_overwrite<bool[]>(_capacity);
      _needs_quotes = _many.get();
    }
    NestedTextLength length(_needs_quotes);
    walk(length);
    auto& text = _rows.WriteEmptyString(length.Length());
    NestedTextWriter writer(text.GetDataWriteable(), _needs_quotes);
    walk(writer);
    SDB_ASSERT(writer.End() == text.GetData() + length.Length());
    text.Finalize();
  }

  template<typename WRITE>
  IRS_FORCE_INLINE void WriteUpTo(idx_t max_length, WRITE&& write) {
    auto& arena = _rows.GetHeap().GetAllocator();
    const bool in_place = max_length <= MAX_RESERVED;
    char* const begin = in_place ? char_ptr_cast(arena.Allocate(max_length))
                                 : irs::RoomFor(_long, max_length);
    const std::string_view text(begin, write(begin));
    SDB_ASSERT(text.size() <= max_length);
    _rows.WriteStringRef(
      in_place ? StringVector::FinalizeShrinkableBuffer(
                   arena, data_ptr_cast(begin), max_length, text.size())
               : arena.MakeString(text));
  }

 private:
  static constexpr idx_t MAX_RESERVED = idx_t(1) << 20;

  VectorWriter<string_t> _rows;
  bool* _needs_quotes = _few;
  idx_t _capacity = std::size(_few);
  std::unique_ptr<bool[]> _many;
  irs::ScratchVector<char> _long;
  bool _few[16];
};

template<typename V>
constexpr bool IS_NUMBER =
  std::is_arithmetic_v<V> || std::is_same_v<V, hugeint_t> ||
  std::is_same_v<V, uhugeint_t>;

template<typename CORE>
struct QuotedWhereNeeded : CORE {
  using Value = CORE::Value;
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = CORE::MAX_BYTES + 2;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const value_text::State& state, FN&& fn) {
    CORE::With(state, [&](auto write) IRS_FORCE_INLINE {
      fn([write](char* out, const Value& value) IRS_FORCE_INLINE {
        constexpr bool OFTEN_QUOTED = !std::is_same_v<Value, date_t>;
        char* const begin = out + OFTEN_QUOTED;
        const std::string_view text(begin, write(begin, value));
        const auto size = text.size();
        const bool quoted = QUOTE_BYTES.In(text);
        if (quoted != OFTEN_QUOTED) {
          memmove(out + quoted, begin, size);
        }
        if (!quoted) {
          return out + size;
        }
        out[0] = '\'';
        out[size + 1] = '\'';
        return out + size + 2;
      });
    });
  }
};

template<typename CORE>
using NestedWriter = std::conditional_t<IS_NUMBER<typename CORE::Value>, CORE,
                                        QuotedWhereNeeded<CORE>>;

template<typename FN>
void VisitNestedWriter(const LogicalType& type, const NestedChildText& child,
                       value_text::State& state, FN&& fn) {
  const auto digits = child.extra_float_digits;
  if (child.form == CastTextForm::POSTGRES) {
    if (type.id() == LogicalTypeId::FLOAT) {
      value_text::VisitFloat<TextForm::Postgres, float>(digits, state, fn);
    } else {
      value_text::VisitFloat<TextForm::Postgres, double>(digits, state, fn);
    }
    return;
  }
  value_text::Visit<TextForm::DuckDB>(type, digits, state, [&]<typename CORE> {
    SDB_ASSERT(
      IS_NUMBER<typename CORE::Value> !=
      QUOTE_BYTES.In(value_text::Alphabet<TextForm::DuckDB>(type.id())));
    fn.template operator()<NestedWriter<CORE>>();
  });
}

template<typename WRITER>
void ChooseNestedWriter(value_text::State& state,
                        const UnifiedVectorFormat& values, idx_t begin,
                        idx_t count) {
  WRITER::Prepare(state,
                  UnifiedVectorFormat::GetData<typename WRITER::Value>(values),
                  VectorRows(values), begin,
                  std::min<idx_t>(count, NumberText::SHAPE_SAMPLE));
  state.choice.non_negative = false;
}

struct ListEntries {
  const list_entry_t* entries = nullptr;
  idx_t array_size = 0;

  list_entry_t operator[](idx_t idx) const {
    return entries ? entries[idx] : list_entry_t(idx * array_size, array_size);
  }
};

class NestedLists {
 public:
  explicit NestedLists(const Vector& lists) {
    lists.ToUnifiedFormat(_lists);
    if (const auto& type = lists.GetType(); type.id() == LogicalTypeId::ARRAY) {
      _entries.array_size = ArrayType::GetSize(type);
      _elements = &ArrayVector::GetChild(lists);
    } else {
      _entries.entries = UnifiedVectorFormat::GetData<list_entry_t>(_lists);
      _elements = &ListVector::GetChild(lists);
    }
  }

  const Vector& Elements() const { return *_elements; }

  list_entry_t Sample(idx_t count, idx_t max_elements) const {
    const VectorRows lists(_lists);
    list_entry_t sample(0, 0);
    for (idx_t row = 0; row < count && sample.length < max_elements; row++) {
      const auto idx = lists.Index(row);
      if (!lists.Valid(idx)) {
        continue;
      }
      const auto list = _entries[idx];
      if (sample.length == 0) {
        sample = list;
      } else if (list.offset == sample.offset + sample.length) {
        sample.length += list.length;
      } else {
        break;
      }
    }
    sample.length = std::min<idx_t>(sample.length, max_elements);
    return sample;
  }

  template<typename WRITE>
  IRS_FORCE_INLINE void ForEach(NestedTextRows& rows, idx_t count,
                                WRITE&& write) const {
    const VectorRows lists(_lists);
    const auto entries = _entries;
    for (idx_t row = 0; row < count; row++) {
      const auto idx = lists.Index(row);
      if (!lists.Valid(idx)) {
        rows.WriteNull();
        continue;
      }
      write(entries[idx]);
    }
  }

 private:
  UnifiedVectorFormat _lists;
  ListEntries _entries;
  const Vector* _elements;
};

void WriteStringLists(const NestedLists& lists, const ByteSet* quote_bytes,
                      Vector& result, idx_t count) {
  UnifiedVectorFormat format;
  lists.Elements().ToUnifiedFormat(format);
  const VectorRows elements(format);
  const auto* const strings = UnifiedVectorFormat::GetData<string_t>(format);
  NestedTextRows rows(result, count);
  lists.ForEach(rows, count, [&](list_entry_t list) IRS_FORCE_INLINE {
    rows.Write(list.length, [&](auto& text) IRS_FORCE_INLINE {
      text.Raw("[");
      for (idx_t i = 0; i < list.length; i++) {
        if (i > 0) {
          text.Raw(", ");
        }
        const auto idx = elements.Index(list.offset + i);
        text.Value(i, quote_bytes, elements.Valid(idx), strings[idx]);
      }
      text.Raw("]");
    });
  });
}

template<typename WRITE>
IRS_FORCE_INLINE void WriteElements(NestedTextRows& rows, list_entry_t list,
                                    idx_t max_length, char open, char close,
                                    WRITE&& write) {
  rows.WriteUpTo(max_length, [&](char* out) IRS_FORCE_INLINE {
    *out++ = open;
    const auto end = list.offset + list.length;
    for (auto i = list.offset; i < end; i++) {
      out = write(out, i);
      memcpy(out, ", ", 2);
      out += 2;
    }
    out -= list.length > 0 ? 2 : 0;
    *out++ = close;
    return out;
  });
}

template<typename WRITER>
IRS_NO_INLINE void WriteValueLists(const NestedLists& lists,
                                   value_text::State& state, Vector& result,
                                   idx_t count) {
  using Value = WRITER::Value;
  UnifiedVectorFormat format;
  lists.Elements().ToUnifiedFormat(format);
  const auto sample = lists.Sample(count, NumberText::SHAPE_SAMPLE);
  ChooseNestedWriter<WRITER>(state, format, sample.offset, sample.length);
  NestedTextRows rows(result, count);
  WRITER::With(state, [&](auto write) IRS_FORCE_INLINE {
    static_assert(WRITER::MAX_BYTES >= NULL_TEXT.size());
    const VectorRows elements(format);
    const auto* const values = UnifiedVectorFormat::GetData<Value>(format);
    lists.ForEach(rows, count, [&](list_entry_t list) IRS_FORCE_INLINE {
      const auto max_length = 2 + list.length * (WRITER::MAX_BYTES + 2);
      WriteElements(rows, list, max_length, '[', ']',
                    [&](char* out, idx_t i) IRS_FORCE_INLINE {
                      const auto idx = elements.Index(i);
                      return elements.Valid(idx) ? write(out, values[idx])
                                                 : WriteNullText(out);
                    });
    });
  });
}

struct MapEntries {
  explicit MapEntries(const Vector& vector) {
    const auto& fields = StructVector::GetEntries(vector);
    vector.ToUnifiedFormat(entries);
    fields[0].ToUnifiedFormat(keys);
    fields[1].ToUnifiedFormat(values);
  }

  UnifiedVectorFormat entries;
  UnifiedVectorFormat keys;
  UnifiedVectorFormat values;
};

void WriteStringMaps(const NestedLists& maps, const ByteSet* key_quote_bytes,
                     const ByteSet* value_quote_bytes, Vector& result,
                     idx_t count) {
  const MapEntries formats(maps.Elements());
  const VectorRows entries(formats.entries);
  const VectorRows keys(formats.keys);
  const VectorRows values(formats.values);
  const auto* const key_texts =
    UnifiedVectorFormat::GetData<string_t>(formats.keys);
  const auto* const value_texts =
    UnifiedVectorFormat::GetData<string_t>(formats.values);
  NestedTextRows rows(result, count);
  maps.ForEach(rows, count, [&](list_entry_t map) IRS_FORCE_INLINE {
    rows.Write(2 * map.length, [&](auto& text) IRS_FORCE_INLINE {
      text.Raw("{");
      for (idx_t i = 0; i < map.length; i++) {
        if (i > 0) {
          text.Raw(", ");
        }
        const auto entry = map.offset + i;
        const auto key = keys.Index(entry);
        if (!entries.Valid(entries.Index(entry))) {
          text.Raw(NULL_TEXT);
        } else if (!keys.Valid(key)) {
          text.Raw(NULL_KEY_TEXT);
        } else {
          text.Value(2 * i, key_quote_bytes, true, key_texts[key]);
          text.Raw("=");
          const auto value = values.Index(entry);
          text.Value(2 * i + 1, value_quote_bytes, values.Valid(value),
                     value_texts[value]);
        }
      }
      text.Raw("}");
    });
  });
}

template<typename WRITER>
IRS_NO_INLINE void WriteValueMaps(const NestedLists& maps,
                                  value_text::State& state, Vector& result,
                                  idx_t count) {
  using Value = WRITER::Value;
  const MapEntries formats(maps.Elements());
  const auto sample = maps.Sample(count, NumberText::SHAPE_SAMPLE);
  ChooseNestedWriter<WRITER>(state, formats.values, sample.offset,
                             sample.length);
  NestedTextRows rows(result, count);
  WRITER::With(state, [&](auto write) IRS_FORCE_INLINE {
    constexpr idx_t ENTRY_BYTES =
      std::max<idx_t>(NULL_KEY_TEXT.size(), 1 + WRITER::MAX_BYTES) + 2;
    const VectorRows entries(formats.entries);
    const VectorRows keys(formats.keys);
    const VectorRows values(formats.values);
    const auto* const key_texts =
      UnifiedVectorFormat::GetData<string_t>(formats.keys);
    const auto* const data =
      UnifiedVectorFormat::GetData<Value>(formats.values);
    maps.ForEach(rows, count, [&](list_entry_t map) IRS_FORCE_INLINE {
      auto max_length = 2 + map.length * ENTRY_BYTES;
      const auto end = map.offset + map.length;
      for (auto i = map.offset; i < end; i++) {
        const auto key = keys.Index(i);
        max_length += keys.Valid(key) ? 2 * key_texts[key].GetSize() + 2 : 0;
      }
      WriteElements(rows, map, max_length, '{', '}',
                    [&](char* out, idx_t i) IRS_FORCE_INLINE {
                      const auto key = keys.Index(i);
                      if (!entries.Valid(entries.Index(i))) {
                        return WriteNullText(out);
                      }
                      if (!keys.Valid(key)) {
                        memcpy(out, NULL_KEY_TEXT.data(), NULL_KEY_TEXT.size());
                        return out + NULL_KEY_TEXT.size();
                      }
                      const auto text = key_texts[key].AsView();
                      out =
                        WriteString(out, text, NeedsQuotes(text, QUOTE_BYTES));
                      *out++ = '=';
                      const auto value = values.Index(i);
                      return values.Valid(value) ? write(out, data[value])
                                                 : WriteNullText(out);
                    });
    });
  });
}

struct RowGroup {
  static constexpr idx_t MAX_ROWS = 256;

  idx_t count = 0;
  sel_t rows[MAX_ROWS];
  idx_t sizes[MAX_ROWS];
  char* cursors[MAX_ROWS];
};

class FieldTexts {
 public:
  FieldTexts(const NestedField& field, idx_t count)
    : _field(field), _max_rows(std::min<idx_t>(count, RowGroup::MAX_ROWS)) {
    _field.values->ToUnifiedFormat(_values);
    if (!_field.text.is_string) {
      Visit([&]<typename WRITER> {
        ChooseNestedWriter<WRITER>(_state, _values, 0, count);
      });
    }
  }

  void AddSizes(RowGroup& group) {
    if (_field.text.is_string) {
      AddStringSizes(group);
    } else {
      Visit([&]<typename WRITER> {
        if constexpr (WRITER::EXACT) {
          AddValueSizes<WRITER>(group);
        } else {
          Render<WRITER>(group);
        }
      });
    }
  }

  void Write(RowGroup& group) {
    if (_field.text.is_string) {
      WriteStrings(group);
    } else {
      Visit([&]<typename WRITER> {
        if constexpr (WRITER::EXACT) {
          WriteValues<WRITER>(group);
        } else {
          WriteRendered(group);
        }
      });
    }
  }

 private:
  template<typename FN>
  void Visit(FN&& fn) {
    VisitNestedWriter(_field.values->GetType(), _field.text, _state, fn);
  }

  template<typename V, typename FN>
  IRS_FORCE_INLINE void ForEachValue(const RowGroup& group, FN&& fn) const {
    const VectorRows rows(_values);
    const auto* const values = UnifiedVectorFormat::GetData<V>(_values);
    const auto* const selected = group.rows;
    const auto count = group.count;
    for (idx_t i = 0; i < count; i++) {
      const auto idx = rows.Index(selected[i]);
      fn(i, rows.Valid(idx), values[idx]);
    }
  }

  void AddStringSizes(RowGroup& group) {
    auto* const sizes = group.sizes;
    auto* const marks = _marks;
    const auto* const quote_bytes = _field.text.quote_bytes;
    ForEachValue<string_t>(
      group, [&](idx_t i, bool valid, const string_t& string) IRS_FORCE_INLINE {
        bool needs_quotes = false;
        sizes[i] += valid
                      ? StringLength(string.AsView(), quote_bytes, needs_quotes)
                      : NULL_TEXT.size();
        marks[i] = needs_quotes;
      });
  }

  void WriteStrings(RowGroup& group) const {
    auto* const cursors = group.cursors;
    const auto* const marks = _marks;
    ForEachValue<string_t>(
      group, [&](idx_t i, bool valid, const string_t& string) IRS_FORCE_INLINE {
        cursors[i] = valid ? WriteString(cursors[i], string.AsView(), marks[i])
                           : WriteNullText(cursors[i]);
      });
  }

  template<typename WRITER>
  IRS_NO_INLINE void AddValueSizes(RowGroup& group) const {
    auto* const sizes = group.sizes;
    ForEachValue<typename WRITER::Value>(
      group, [&](idx_t i, bool valid, const auto& value) IRS_FORCE_INLINE {
        sizes[i] += valid ? WRITER::Size(_state, value) : NULL_TEXT.size();
      });
  }

  template<typename WRITER>
  IRS_NO_INLINE void WriteValues(RowGroup& group) const {
    WRITER::With(_state, [&](auto write) IRS_FORCE_INLINE {
      auto* const cursors = group.cursors;
      ForEachValue<typename WRITER::Value>(
        group, [&](idx_t i, bool valid, const auto& value) IRS_FORCE_INLINE {
          cursors[i] =
            valid ? write(cursors[i], value) : WriteNullText(cursors[i]);
        });
    });
  }

  template<typename WRITER>
  IRS_NO_INLINE void Render(RowGroup& group) {
    static_assert(WRITER::MAX_BYTES >= NULL_TEXT.size());
    static_assert(WRITER::MAX_BYTES <= std::numeric_limits<uint8_t>::max());
    char* const room = irs::RoomFor(_rendered, _max_rows * WRITER::MAX_BYTES);
    WRITER::With(_state, [&](auto write) IRS_FORCE_INLINE {
      auto* const sizes = group.sizes;
      auto* const marks = _marks;
      char* out = room;
      ForEachValue<typename WRITER::Value>(
        group, [&](idx_t i, bool valid, const auto& value) IRS_FORCE_INLINE {
          char* const end = valid ? write(out, value) : WriteNullText(out);
          const auto size = static_cast<uint8_t>(end - out);
          marks[i] = size;
          sizes[i] += size;
          out = end;
        });
    });
  }

  void WriteRendered(RowGroup& group) const {
    auto* const cursors = group.cursors;
    const auto count = group.count;
    const char* text = _rendered.data();
    for (idx_t i = 0; i < count; i++) {
      const idx_t size = _marks[i];
      char* const out = cursors[i];
      memcpy(out, text, size);
      cursors[i] = out + size;
      text += size;
    }
  }

  const NestedField& _field;
  const idx_t _max_rows;
  UnifiedVectorFormat _values;
  value_text::State _state;
  irs::ScratchVector<char> _rendered;
  uint8_t _marks[RowGroup::MAX_ROWS];
};

struct ChildTextRule {
  LogicalTypeId type = LogicalTypeId::VARCHAR;
  const ByteSet* quote_bytes = nullptr;
  std::vector<ChildTextRule> members;
};

ChildTextRule BindChildTextRule(BindCastInput& input, const LogicalType& type) {
  ChildTextRule rule{.type = type.id()};
  switch (type.id()) {
    case LogicalTypeId::VARIANT:
      break;
    case LogicalTypeId::UNION:
      for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
        rule.members.push_back(
          BindChildTextRule(input, UnionType::GetMemberType(type, i)));
      }
      break;
    default:
      rule.quote_bytes = QuoteBytesOf(input, type);
      break;
  }
  return rule;
}

class ChildTexts {
 public:
  ChildTexts(const Vector& values, const ChildTextRule& rule)
    : _rule{rule}, _validity{values}, _members(rule.members.size()) {
    if (rule.type == LogicalTypeId::VARIANT) {
      _variants.emplace(values);
    } else if (rule.type == LogicalTypeId::UNION) {
      _tags.emplace(UnionVector::GetTags(values));
      for (idx_t i = 0; i < _members.size(); i++) {
        _members[i].emplace(UnionVector::GetMember(values, i), rule.members[i]);
      }
    }
  }

  const ByteSet* QuoteBytes(idx_t row) const {
    if (!_validity.IsValid(row)) {
      return nullptr;
    }
    if (_tags) {
      return _members[(*_tags)[row].GetValue()]->QuoteBytes(row);
    }
    if (!_variants) {
      return _rule.quote_bytes;
    }
    const auto value = (*_variants)[row];
    if (value.IsNull() || value.IsMissing()) {
      return nullptr;
    }
    const auto type = value.GetTypeId();
    return type == VariantLogicalType::OBJECT ||
               type == VariantLogicalType::ARRAY
             ? nullptr
             : &QUOTE_BYTES;
  }

 private:
  const ChildTextRule& _rule;
  VectorValidityIterator _validity;
  std::optional<VectorIterator<union_tag_t>> _tags;
  std::optional<VectorIterator<VectorVariantType>> _variants;
  std::vector<std::optional<ChildTexts>> _members;
};

struct QuotedChildCastData : public BoundCastData {
  QuotedChildCastData(BoundCastInfo child_cast_p, ChildTextRule rule_p)
    : child_cast(std::move(child_cast_p)), rule(std::move(rule_p)) {}

  BoundCastInfo child_cast;
  ChildTextRule rule;

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<QuotedChildCastData>(child_cast.Copy(), rule);
  }
};

std::unique_ptr<FunctionLocalState> InitQuotedChildLocalState(
  CastLocalStateParameters& parameters) {
  return downCast<QuotedChildCastData>(*parameters.cast_data)
    .child_cast.InitChildState(parameters);
}

bool QuotedChildCast(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  auto& [child_cast, rule] =
    downCast<QuotedChildCastData>(*parameters.cast_data);
  const ChildTexts child_texts{source, rule};
  Vector texts(LogicalType::VARCHAR, count);
  CastParameters child_parameters(parameters, child_cast.GetCastData(),
                                  parameters.local_state);
  const bool all_ok = child_cast.Cast(source, texts, count, child_parameters);
  const auto values = texts.Values<string_t>();
  NestedTextRows rows(result, count);
  for (idx_t row = 0; row < count; row++) {
    const auto value = values[row];
    if (!value.IsValid()) {
      rows.WriteNull();
      continue;
    }
    const auto* const quote_bytes = child_texts.QuoteBytes(row);
    rows.Write(1, [&](auto& text) IRS_FORCE_INLINE {
      text.Value(0, quote_bytes, true, value.GetValue());
    });
  }
  return all_ok;
}

}  // namespace

std::string NestedToVarcharCast::QuotedText(std::string_view text) {
  std::string quoted;
  quoted.resize_and_overwrite(QuotedLength(text), [&](char* out, size_t) {
    return static_cast<size_t>(WriteQuotedText(out, text) - out);
  });
  return quoted;
}

NestedChildText NestedToVarcharCast::BindChildText(BindCastInput& input,
                                                   const LogicalType& type,
                                                   const BoundCastInfo& cast) {
  NestedChildText text{.quote_bytes = QuoteBytesOf(input, type)};
  const auto id = type.id();
  if (type.InternalType() == PhysicalType::VARCHAR) {
    text.is_string =
      cast.IsNopCast() || cast.UsesFunction(DefaultCasts::ReinterpretCast);
  } else if (cast.GetTextForm() == CastTextForm::POSTGRES
               ? id == LogicalTypeId::FLOAT || id == LogicalTypeId::DOUBLE
               : !value_text::Alphabet<TextForm::DuckDB>(id).empty()) {
    text.form = cast.GetTextForm();
    text.extra_float_digits = cast.GetExtraFloatDigits();
  }
  return text;
}

void NestedToVarcharCast::WrapChildCast(BindCastInput& input,
                                        const LogicalType& child_type,
                                        BoundCastInfo& child_cast) {
  if (child_type.id() != LogicalTypeId::VARIANT &&
      child_type.id() != LogicalTypeId::UNION) {
    return;
  }
  auto data = std::make_unique<QuotedChildCastData>(
    std::move(child_cast), BindChildTextRule(input, child_type));
  child_cast =
    BoundCastInfo(QuotedChildCast, std::move(data), InitQuotedChildLocalState);
}

void NestedToVarcharCast::WrapChildCasts(
  BindCastInput& input, const child_list_t<LogicalType>& children,
  StructBoundCastData& data) {
  for (idx_t i = 0; i < data.child_cast_info.size(); i++) {
    WrapChildCast(input, children[data.source_indexes[i]].second,
                  data.child_cast_info[i]);
  }
}

void NestedToVarcharCast::WriteLists(const Vector& vector,
                                     const NestedChildText& child,
                                     Vector& result, idx_t count) {
  SDB_ASSERT(!child.NeedsCast());
  const NestedLists lists(vector);
  if (child.is_string) {
    WriteStringLists(lists, child.quote_bytes, result, count);
  } else {
    value_text::State state;
    VisitNestedWriter(lists.Elements().GetType(), child, state,
                      [&]<typename WRITER> {
                        WriteValueLists<WRITER>(lists, state, result, count);
                      });
  }
}

void NestedToVarcharCast::WriteMaps(const Vector& vector,
                                    const NestedChildText& key,
                                    const NestedChildText& value,
                                    Vector& result, idx_t count) {
  SDB_ASSERT(key.is_string && !value.NeedsCast());
  const NestedLists maps(vector);
  if (value.is_string) {
    WriteStringMaps(maps, key.quote_bytes, value.quote_bytes, result, count);
  } else {
    SDB_ASSERT(key.quote_bytes == &QUOTE_BYTES);
    value_text::State state;
    VisitNestedWriter(MapVector::GetValues(vector).GetType(), value, state,
                      [&]<typename WRITER> {
                        WriteValueMaps<WRITER>(maps, state, result, count);
                      });
  }
}

void NestedToVarcharCast::WriteStructs(const Vector& vector,
                                       std::span<const NestedField> fields,
                                       std::span<const std::string> frame,
                                       Vector& result, idx_t count) {
  SDB_ASSERT(frame.size() == fields.size() + 1);
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  const VectorRows structs(format);
  std::vector<FieldTexts> columns;
  columns.reserve(fields.size());
  for (const auto& field : fields) {
    columns.emplace_back(field, count);
  }
  idx_t frame_size = 0;
  for (const auto& text : frame) {
    frame_size += text.size();
  }
  FlatVector::SetSize(result, count);
  auto texts = FlatVector::ScatterWriter<string_t>(result);
  RowGroup group;
  for (idx_t begin = 0; begin < count; begin += RowGroup::MAX_ROWS) {
    const auto end = std::min(begin + RowGroup::MAX_ROWS, count);
    group.count = 0;
    for (auto row = begin; row < end; row++) {
      if (!structs.Valid(structs.Index(row))) {
        texts.SetInvalid(row);
        continue;
      }
      group.rows[group.count] = static_cast<sel_t>(row);
      group.sizes[group.count++] = frame_size;
    }
    for (auto& column : columns) {
      column.AddSizes(group);
    }
    for (idx_t i = 0; i < group.count; i++) {
      group.cursors[i] =
        texts[group.rows[i]].EmptyString(group.sizes[i]).GetDataWriteable();
    }
    for (idx_t column = 0; column < columns.size(); column++) {
      value_text::WriteAffix(group.cursors, group.count, frame[column]);
      columns[column].Write(group);
    }
    value_text::WriteAffix(group.cursors, group.count, frame.back());
    for (idx_t i = 0; i < group.count; i++) {
      auto text = texts[group.rows[i]];
      SDB_ASSERT(group.cursors[i] == text.GetDataWriteable() + group.sizes[i]);
      text.Finalize();
    }
  }
}

}  // namespace duckdb
