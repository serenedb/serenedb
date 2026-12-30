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

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/function_set.hpp"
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

struct QuotedChildCastData : public BoundCastData {
  QuotedChildCastData(BoundCastInfo child_cast_p,
                      std::vector<NestedChildText> member_texts_p)
    : child_cast(std::move(child_cast_p)),
      member_texts(std::move(member_texts_p)) {}

  BoundCastInfo child_cast;
  std::vector<NestedChildText> member_texts;

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<QuotedChildCastData>(child_cast.Copy(),
                                                 member_texts);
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

template<typename TextOfRow>
bool CastAndQuote(Vector& source, Vector& result, idx_t count,
                  CastParameters& parameters, TextOfRow&& text_of_row) {
  auto& child_cast =
    downCast<QuotedChildCastData>(*parameters.cast_data).child_cast;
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
    const NestedChildText text = text_of_row(row);
    const auto& string = value.GetValue();
    bool needs_quotes;
    auto& written = writer.WriteEmptyString(text.length(string, needs_quotes));
    text.write(written.GetDataWriteable(), string, needs_quotes);
    written.Finalize();
  }
  return all_ok;
}

bool QuotedUnionCast(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  auto& member_texts =
    downCast<QuotedChildCastData>(*parameters.cast_data).member_texts;
  std::vector<VectorValidityIterator> members;
  members.reserve(member_texts.size());
  for (idx_t i = 0; i < member_texts.size(); i++) {
    members.emplace_back(UnionVector::GetMember(source, i));
  }
  const auto tags = UnionVector::GetTags(source).Values<union_tag_t>();
  return CastAndQuote(source, result, count, parameters, [&](idx_t row) {
    const auto tag = tags[row].GetValue();
    return members[tag].IsValid(row) ? member_texts[tag] : AS_IS;
  });
}

bool QuotedVariantCast(Vector& source, Vector& result, idx_t count,
                       CastParameters& parameters) {
  const VectorIterator<VectorVariantType> variants(source);
  return CastAndQuote(source, result, count, parameters, [&](idx_t row) {
    const auto value = variants[row];
    if (value.IsNull() || value.IsMissing()) {
      return AS_IS;
    }
    const auto type = value.GetTypeId();
    return type == VariantLogicalType::OBJECT ||
               type == VariantLogicalType::ARRAY
             ? AS_IS
             : QUOTED;
  });
}

}  // namespace

const NestedChildText& VectorCastHelpers::BindChildText(
  BindCastInput& input, const LogicalType& type) {
  if (!type.IsNested()) {
    return QUOTED;
  }
  if (type.IsNamed() &&
      input.function_set.HasExactRegisteredCast(type, LogicalType::VARCHAR)) {
    static constexpr NestedChildText kOwnText{CalculateOwnTextLength,
                                              WriteEscapedString<false>};
    return kOwnText;
  }
  return AS_IS;
}

void NestedToVarcharCast::WrapChildCast(BindCastInput& input,
                                        const LogicalType& child_type,
                                        BoundCastInfo& child_cast) {
  if (child_type.id() == LogicalTypeId::VARIANT) {
    auto data = std::make_unique<QuotedChildCastData>(
      std::move(child_cast), std::vector<NestedChildText>{});
    child_cast = BoundCastInfo(QuotedVariantCast, std::move(data),
                               InitQuotedChildLocalState);
  } else if (child_type.id() == LogicalTypeId::UNION) {
    std::vector<NestedChildText> member_texts;
    const auto count = UnionType::GetMemberCount(child_type);
    member_texts.reserve(count);
    for (idx_t i = 0; i < count; i++) {
      member_texts.push_back(VectorCastHelpers::BindChildText(
        input, UnionType::GetMemberType(child_type, i)));
    }
    auto data = std::make_unique<QuotedChildCastData>(std::move(child_cast),
                                                      std::move(member_texts));
    child_cast = BoundCastInfo(QuotedUnionCast, std::move(data),
                               InitQuotedChildLocalState);
  }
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
