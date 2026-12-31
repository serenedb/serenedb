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

#include <algorithm>
#include <cstring>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/text/value_text.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/rows.hpp"
#include "iresearch/vector/union.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

const ByteSet NestedToVarcharCast::QUOTE_BYTES("\"'(),:=[\\]{}");
const ByteSet NestedToVarcharCast::OWN_TEXT_QUOTE_BYTES(",'\"\\()[]{}=");

NestedChildText NestedToVarcharCast::BindChildText(BindCastInput& input,
                                                   const LogicalType& type) {
  if (!type.IsNested()) {
    return {&QUOTE_BYTES};
  }
  if (type.IsNamed() &&
      input.function_set.HasExactRegisteredCast(type, LogicalType::VARCHAR)) {
    return {&OWN_TEXT_QUOTE_BYTES};
  }
  return {};
}

NestedChildText NestedToVarcharCast::BindChildText(BindCastInput& input,
                                                   const LogicalType& type,
                                                   const BoundCastInfo& cast) {
  auto text = BindChildText(input, type);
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

namespace {

template<typename V>
constexpr bool IS_NUMBER =
  std::is_arithmetic_v<V> || std::is_same_v<V, hugeint_t> ||
  std::is_same_v<V, uhugeint_t>;

template<typename CORE>
struct QuotedWhereNeeded : CORE {
  using Value = CORE::Value;
  static constexpr idx_t MAX_BYTES = CORE::MAX_BYTES + 2;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const value_text::State& state, FN&& fn) {
    CORE::With(state, [&](auto write) IRS_FORCE_INLINE {
      fn([write](char* out, const Value& value) IRS_FORCE_INLINE {
        constexpr bool OFTEN_QUOTED = !std::is_same_v<Value, date_t>;
        char* const begin = out + OFTEN_QUOTED;
        const std::string_view text(begin, write(begin, value));
        const auto size = text.size();
        const bool quoted = NestedToVarcharCast::QUOTE_BYTES.In(text);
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
    SDB_ASSERT(IS_NUMBER<typename CORE::Value> !=
               NestedToVarcharCast::QUOTE_BYTES.In(
                 value_text::Alphabet<TextForm::DuckDB>(type.id())));
    fn.template operator()<NestedWriter<CORE>>();
  });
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

void WriteStringLists(const NestedLists& lists, const NestedChildText& child,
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
        text.Value(i, child, elements.Valid(idx), strings[idx]);
      }
      text.Raw("]");
    });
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
  WRITER::Prepare(state, UnifiedVectorFormat::GetData<Value>(format),
                  VectorRows(format), sample.offset, sample.length);
  state.choice.non_negative = false;
  NestedTextRows rows(result, count);
  WRITER::With(state, [&](auto write) IRS_FORCE_INLINE {
    const VectorRows elements(format);
    const auto* const values = UnifiedVectorFormat::GetData<Value>(format);
    lists.ForEach(rows, count, [&](list_entry_t list) IRS_FORCE_INLINE {
      const auto max_length = 2 + list.length * (WRITER::MAX_BYTES + 2);
      rows.WriteUpTo(max_length, [&](char* out) IRS_FORCE_INLINE {
        static_assert(WRITER::MAX_BYTES >= 4);
        *out++ = '[';
        const auto end = list.offset + list.length;
        for (auto i = list.offset; i < end; i++) {
          const auto idx = elements.Index(i);
          if (elements.Valid(idx)) {
            out = write(out, values[idx]);
          } else {
            memcpy(out, "NULL", 4);
            out += 4;
          }
          memcpy(out, ", ", 2);
          out += 2;
        }
        out -= list.length > 0 ? 2 : 0;
        *out++ = ']';
        return out;
      });
    });
  });
}

struct ChildTextRule {
  LogicalTypeId type = LogicalTypeId::VARCHAR;
  NestedChildText text;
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
      rule.text = NestedToVarcharCast::BindChildText(input, type);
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

  NestedChildText Of(idx_t row) const {
    if (!_validity.IsValid(row)) {
      return {};
    }
    if (_tags) {
      return _members[(*_tags)[row].GetValue()]->Of(row);
    }
    if (!_variants) {
      return _rule.text;
    }
    const auto value = (*_variants)[row];
    if (value.IsNull() || value.IsMissing()) {
      return {};
    }
    const auto type = value.GetTypeId();
    if (type == VariantLogicalType::OBJECT ||
        type == VariantLogicalType::ARRAY) {
      return {};
    }
    return {&NestedToVarcharCast::QUOTE_BYTES};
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
    const auto child_text = child_texts.Of(row);
    rows.Write(1, [&](auto& text) IRS_FORCE_INLINE {
      text.Value(0, child_text, true, value.GetValue());
    });
  }
  return all_ok;
}

}  // namespace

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
    WriteStringLists(lists, child, result, count);
    return;
  }
  value_text::State state;
  VisitNestedWriter(lists.Elements().GetType(), child, state,
                    [&]<typename WRITER> {
                      WriteValueLists<WRITER>(lists, state, result, count);
                    });
}

}  // namespace duckdb
