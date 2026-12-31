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

#include <memory>
#include <optional>
#include <vector>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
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

namespace {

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

}  // namespace duckdb
