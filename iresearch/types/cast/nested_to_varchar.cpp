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
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/union.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

const ByteSet NestedToVarcharCast::QUOTE_BYTES("\"'(),:=[\\]{}");
const ByteSet NestedToVarcharCast::OWN_TEXT_QUOTE_BYTES(",'\"\\()[]{}=");

namespace {

constexpr NestedChildText AS_IS{VectorCastHelpers::CalculateStringLength,
                                VectorCastHelpers::WriteString};
constexpr NestedChildText QUOTED{
  VectorCastHelpers::CalculateEscapedStringLength<false>,
  VectorCastHelpers::WriteEscapedString<false>};

struct ChildTextRule {
  LogicalTypeId type = LogicalTypeId::VARCHAR;
  NestedChildText text = AS_IS;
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
      rule.text = VectorCastHelpers::BindChildText(input, type);
      break;
  }
  return rule;
}

class ChildTexts {
 public:
  ChildTexts(const Vector& values, const ChildTextRule& rule)
    : _rule{rule}, _validity{values} {
    if (rule.type == LogicalTypeId::VARIANT) {
      _variants.emplace(values);
    } else if (rule.type == LogicalTypeId::UNION) {
      _tags.emplace(UnionVector::GetTags(values));
      _members.reserve(rule.members.size());
      for (idx_t i = 0; i < rule.members.size(); i++) {
        _members.push_back(std::make_unique<ChildTexts>(
          UnionVector::GetMember(values, i), rule.members[i]));
      }
    }
  }

  NestedChildText Of(idx_t row) const {
    if (!_validity.IsValid(row)) {
      return AS_IS;
    }
    if (_tags) {
      return _members[(*_tags)[row].GetValue()]->Of(row);
    }
    if (!_variants) {
      return _rule.text;
    }
    const auto value = (*_variants)[row];
    if (value.IsNull() || value.IsMissing()) {
      return AS_IS;
    }
    const auto type = value.GetTypeId();
    return type == VariantLogicalType::OBJECT ||
               type == VariantLogicalType::ARRAY
             ? AS_IS
             : QUOTED;
  }

 private:
  const ChildTextRule& _rule;
  VectorValidityIterator _validity;
  std::optional<VectorIterator<union_tag_t>> _tags;
  std::optional<VectorIterator<VectorVariantType>> _variants;
  std::vector<std::unique_ptr<ChildTexts>> _members;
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
  auto& child_cast =
    downCast<QuotedChildCastData>(*parameters.cast_data).child_cast;
  if (!child_cast.HasInitLocalState()) {
    return nullptr;
  }
  CastLocalStateParameters child_parameters(parameters,
                                            child_cast.GetCastData());
  return child_cast.InitLocalState(child_parameters);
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
  auto values = texts.Values<string_t>();
  auto writer = FlatVector::Writer<string_t>(result, count);
  for (idx_t row = 0; row < count; row++) {
    auto value = values[row];
    if (!value.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto text = child_texts.Of(row);
    const auto& string = value.GetValue();
    bool needs_quotes;
    auto& written = writer.WriteEmptyString(text.length(string, needs_quotes));
    text.write(written.GetDataWriteable(), string, needs_quotes);
    written.Finalize();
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
