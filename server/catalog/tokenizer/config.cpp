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

#include "server/catalog/tokenizer/config.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::analysis {

Tokenizer::ptr CreateTokenizer(const TokenizerOptions& bound,
                               duckdb::SharedObjectCache& cache) {
  SDB_ENSURE(bound.term_type != duckdb::LogicalTypeId::INVALID);
  const MakeContext ctx{.input = bound.input, .cache = cache};
  return std::visit(
    [&]<typename Options>(const Options& options) -> Tokenizer::ptr {
      auto tokenizer = Options::Owner::Make(options, ctx);
      SDB_ASSERT(!tokenizer || tokenizer->Traits() == ResolveTraits(options));
      return tokenizer;
    },
    bound.config);
}

namespace {

template<typename Options>
duckdb::LogicalTypeId ResolveTermType(const Options& /*options*/,
                                      const duckdb::LogicalType& input) {
  using Owner = Options::Owner;
  const auto input_type = TextOrBytes(Owner::type_name(), input);
  if constexpr (requires { Owner::kTermType; }) {
    return Owner::kTermType;
  } else {
    return input_type;
  }
}

template<typename Options>
  requires requires(const Options& options, const duckdb::LogicalType& input) {
    Options::Owner::ResolveTermType(options, input);
  }
duckdb::LogicalTypeId ResolveTermType(const Options& options,
                                      const duckdb::LogicalType& input) {
  return Options::Owner::ResolveTermType(options, input);
}

template<typename Options>
TokenizerOptions BindTemplate(Options options, const duckdb::LogicalType& input,
                              BindContext& /*ctx*/) {
  const auto term_type = ResolveTermType(options, input);
  return {.config = std::move(options), .term_type = term_type};
}

template<typename Options>
  requires requires(Options options, const duckdb::LogicalType& input,
                    BindContext& ctx) {
    Options::Owner::Bind(std::move(options), input, ctx);
  }
TokenizerOptions BindTemplate(Options options, const duckdb::LogicalType& input,
                              BindContext& ctx) {
  return Options::Owner::Bind(std::move(options), input, ctx);
}

using Child = std::unique_ptr<TokenizerOptions>;
using Children = std::vector<Child>;

template<typename Field>
Field CloneField(const Field& field) {
  return field;
}

Child CloneField(const Child& child) {
  return child ? std::make_unique<TokenizerOptions>(Clone(*child)) : nullptr;
}

Children CloneField(const Children& children) {
  Children copy;
  copy.reserve(children.size());
  for (const auto& child : children) {
    copy.push_back(CloneField(child));
  }
  return copy;
}

template<typename Field>
std::tuple<> TokenizerFields(const Field& /*field*/) {
  return {};
}

auto TokenizerFields(const Child& child) { return std::tie(child); }

auto TokenizerFields(const Children& children) { return std::tie(children); }

bool AnyRunsSql(const Child& child) { return child && RunsSql(*child); }

bool AnyRunsSql(std::span<const std::unique_ptr<TokenizerOptions>> children) {
  return absl::c_any_of(children,
                        [](const Child& child) { return AnyRunsSql(child); });
}

template<typename Field>
void ClearStopwordsPaths(Field& /*field*/) {}

void ClearStopwordsPaths(Child& child) {
  SDB_ASSERT(child);
  ClearStopwordsPaths(*child);
}

void ClearStopwordsPaths(Children& children) {
  for (auto& child : children) {
    ClearStopwordsPaths(child);
  }
}

}  // namespace

TokenizerOptions Clone(const TokenizerOptions& cfg) {
  return std::visit(
    [&]<typename Options>(const Options& options) -> TokenizerOptions {
      Options copy;
      const auto from = utils::FieldsOf(options);
      const auto to = utils::FieldsOf(copy);
      [&]<size_t... I>(std::index_sequence<I...>) {
        ((std::get<I>(to) = CloneField(std::get<I>(from))), ...);
      }(std::make_index_sequence<std::tuple_size_v<decltype(to)>>{});
      return {.config = std::move(copy),
              .input = cfg.input,
              .term_type = cfg.term_type};
    },
    cfg.config);
}

BoundTokenizerOptions Clone(const BoundTokenizerOptions& bound) {
  return BoundTokenizerOptions{
    Clone(static_cast<const TokenizerOptions&>(bound))};
}

bool RunsSql(const TokenizerOptions& options) {
  return std::visit(
    []<typename Options>(const Options& stage) {
      if constexpr (std::is_same_v<Options, SqlTokenizer::Options>) {
        return true;
      } else if constexpr (std::is_same_v<Options,
                                          FilterTokensTokenizer::Options>) {
        return !stage.predicate.empty();
      } else {
        return std::apply(
          [](const auto&... held) { return (AnyRunsSql(held) || ...); },
          std::apply(
            [](const auto&... field) {
              return std::tuple_cat(TokenizerFields(field)...);
            },
            utils::FieldsOf(stage)));
      }
    },
    options.config);
}

void ClearStopwordsPaths(TokenizerOptions& options) {
  std::visit(
    []<typename Options>(Options& stage) {
      if constexpr (std::is_same_v<Options, StopwordsTokenizer::Options>) {
        stage.stopwords_path.clear();
      } else {
        std::apply([](auto&... field) { (ClearStopwordsPaths(field), ...); },
                   utils::FieldsOf(stage));
      }
    },
    options.config);
}

BoundTokenizerOptions BindConfig(TokenizerOptions definition,
                                 const duckdb::LogicalType& input,
                                 BindContext& ctx) {
  auto bound = std::visit(
    [&](auto& options) { return BindTemplate(std::move(options), input, ctx); },
    definition.config);
  bound.input = input.id();
  return BoundTokenizerOptions{std::move(bound)};
}

}  // namespace irs::analysis
