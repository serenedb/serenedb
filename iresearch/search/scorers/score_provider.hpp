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

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"

namespace irs {

class SegmentView;
struct TermReader;

namespace detail {

template<typename Base>
struct FreqProvider final : Base {
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    return type == irs::Type<FreqBlockAttr>::id() ? &freq : nullptr;
  }

  FreqBlockAttr freq;
};

using LeafProvider = FreqProvider<AttributeProvider>;

struct ScaleProvider final : AttributeProvider {
  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    return type == irs::Type<ScaleBlockAttr>::id() ? &attr : nullptr;
  }

  ScaleBlockAttr attr;
};

inline ScoreFunction PrepareBlockScorer(const ScoreArgs& args,
                                        const SegmentView& segment,
                                        const FieldProperties& field,
                                        ScaleProvider& provider,
                                        score_t* block) {
  provider.attr.value = block;
  return PrepareScore(args, segment, field, provider);
}

struct LeafRecipe {
  const SegmentView* segment = nullptr;
  const TermReader* field = nullptr;
  ScoreArgs args;
};

struct ScoreInputs : AttributeProvider {
  LeafRecipe recipe;
};

template<typename Inputs>
ScoreFunction PrepareScore(const Inputs& inputs) {
  const auto& recipe = inputs.recipe;
  SDB_ASSERT(recipe.segment && recipe.field);
  return PrepareScore(recipe.args, *recipe.segment, recipe.field->meta(),
                      inputs);
}

}  // namespace detail
}  // namespace irs
