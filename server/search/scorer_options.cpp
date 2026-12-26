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

#include "search/scorer_options.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <boost/pfr.hpp>
#include <cmath>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression_binder/constant_binder.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <span>
#include <string>
#include <vector>

namespace sdb::search {
namespace {

const duckdb::Value* TryGetConstantValue(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  return &irs::utils::downCast<duckdb::BoundConstantExpression>(expr)
            .GetValue();
}

std::optional<irs::ScorerOptions> ExtractScorer(
  std::string_view name, std::span<const duckdb::Value* const> args) {
  using S = irs::ScorerOptions;
  S scorer;
  if (absl::c_any_of(args,
                     [](const duckdb::Value* v) { return v && v->IsNull(); })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("scorer '", name, "' arguments must not be NULL"));
  }

  if (name == S::Bm25::Owner::type_name()) {
    S::Bm25 p;
    if (args.size() == 2) {
      auto* k1v = args[0];
      auto* bv = args[1];
      if (!k1v || !bv) {
        return std::nullopt;
      }
      p.k1 = static_cast<float>(k1v->GetValue<double>());
      p.b = static_cast<float>(bv->GetValue<double>());
      if (p.k1 < 0.0f || !std::isfinite(p.k1)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("bm25 k1 must be a non-negative finite value, got ", p.k1));
      }
      if (!(p.b >= 0.0f && p.b <= 1.0f)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("bm25 b must be in [0, 1], got ", p.b));
      }
    }
    scorer.params = p;
  } else if (name == S::Tfidf::Owner::type_name()) {
    S::Tfidf p;
    if (args.size() == 1) {
      auto* cv = args[0];
      if (!cv) {
        return std::nullopt;
      }
      p.with_norms = cv->GetValue<bool>();
    }
    scorer.params = p;
  } else if (name == S::LmJm::Owner::type_name()) {
    S::LmJm p;
    if (args.size() == 1) {
      auto* lv = args[0];
      if (!lv) {
        return std::nullopt;
      }
      p.lambda = static_cast<float>(lv->GetValue<double>());
      if (!(p.lambda > 0.0f && p.lambda <= 1.0f)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("lm_jm lambda must be in (0, 1], got ", p.lambda));
      }
    }
    scorer.params = p;
  } else if (name == S::LmDirichlet::Owner::type_name()) {
    S::LmDirichlet p;
    if (args.size() == 1) {
      auto* mv = args[0];
      if (!mv) {
        return std::nullopt;
      }
      p.mu = static_cast<float>(mv->GetValue<double>());
      if (p.mu < 0.0f || !std::isfinite(p.mu)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("lm_dirichlet mu must be a non-negative finite value, got ",
                  p.mu));
      }
    }
    scorer.params = p;
  } else if (name == S::IndriDirichlet::Owner::type_name()) {
    S::IndriDirichlet p;
    if (args.size() == 1) {
      auto* mv = args[0];
      if (!mv) {
        return std::nullopt;
      }
      p.mu = static_cast<float>(mv->GetValue<double>());
      if (p.mu < 0.0f || !std::isfinite(p.mu)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "indri_dirichlet mu must be a non-negative finite value, got ",
            p.mu));
      }
    }
    scorer.params = p;
  } else if (name == S::Dfi::Owner::type_name()) {
    S::Dfi p;
    if (args.size() == 1) {
      auto* mv = args[0];
      if (!mv) {
        return std::nullopt;
      }
      auto s = mv->GetValue<std::string>();
      auto parsed =
        magic_enum::enum_cast<S::DfiMeasure>(s, magic_enum::case_insensitive);
      if (!parsed) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Unknown dfi measure '", s, "'"),
          ERR_HINT(
            "Expected one of: ",
            absl::StrJoin(magic_enum::enum_names<S::DfiMeasure>(), ", ")));
      }
      p.measure = *parsed;
    }
    scorer.params = p;
  } else if (name == S::RawBoost::Owner::type_name()) {
    scorer.params = S::RawBoost{};
  } else if (name == S::RawTf::Owner::type_name()) {
    scorer.params = S::RawTf{};
  } else if (name == S::RawDL::Owner::type_name()) {
    scorer.params = S::RawDL{};
  } else if (name == S::Idf::Owner::type_name()) {
    scorer.params = S::Idf{};
  } else if (name == S::Constant::Owner::type_name()) {
    S::Constant p;
    if (args.size() == 1) {
      auto* vv = args[0];
      if (!vv) {
        return std::nullopt;
      }
      p.value = static_cast<float>(vv->GetValue<double>());
      if (!std::isfinite(p.value)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("constant value must be finite, got ", p.value));
      }
    }
    scorer.params = p;
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unknown scorer '", name, "'"),
      ERR_HINT("Expected one of: bm25, tfidf, lm_jm, lm_dirichlet, "
               "indri_dirichlet, dfi, idf, raw_boost, raw_tf, raw_dl"));
  }
  return scorer;
}

}  // namespace

std::unique_ptr<irs::Scorer> MakeScorer(const irs::ScorerOptions& spec) {
  return std::visit(
    []<typename P>(const P& p) -> std::unique_ptr<irs::Scorer> {
      return P::Owner::Make(p);
    },
    spec.params);
}

std::optional<irs::ScorerOptions> ExtractScorerFromBound(
  const duckdb::BoundFunctionExpression& func, std::string_view name) {
  const auto children = func.GetChildren() | std::views::drop(1);
  std::vector<const duckdb::Value*> args;
  args.reserve(children.size());
  for (const auto& child : children) {
    args.push_back(TryGetConstantValue(*child));
  }
  return ExtractScorer(name, args);
}

irs::ScorerOptions ParseScorerExpression(duckdb::ClientContext* context,
                                         std::string_view input,
                                         std::string_view what) {
  using namespace duckdb;
  auto exprs = Parser::GetBuiltinParser().ParseExpressionList(input);
  if (exprs.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("'", what, "' must be a single scorer expression, got ",
              exprs.size(), " in '", input, "'"));
  }
  std::unique_ptr<ParsedExpression> fn_expr = std::move(exprs[0]);
  if (fn_expr->GetExpressionType() != ExpressionType::FUNCTION) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("'", what, "' expects a scorer function call, got '", input, "'"),
      ERR_HINT("Use e.g. 'tfidf()' or 'bm25(1.2, 0.75)'"));
  }

  auto& fn = irs::utils::downCast<FunctionExpression>(*fn_expr);
  std::string name = fn.FunctionName().GetIdentifierName();
  absl::AsciiStrToLower(&name);

  if (!context) {
    std::vector<Value> values;
    values.reserve(fn.GetArguments().size());
    for (const auto& arg : fn.GetArguments()) {
      const auto& expr = arg.GetExpression();
      if (expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("'", what, "' scorer args must be constants: '", input, "'"),
          ERR_HINT("Use e.g. 'tfidf()' or 'bm25(1.2, 0.75)'"));
      }
      values.push_back(
        irs::utils::downCast<ConstantExpression>(expr).GetLiteral().ToValue());
    }
    std::vector<const Value*> literals;
    literals.reserve(values.size());
    for (const auto& value : values) {
      literals.push_back(&value);
    }
    return *ExtractScorer(name, literals);
  }

  // Prepend a tableoid placeholder to match the SQL `BM25(idx.tableoid, ...)`
  // overload that ConstantBinder will resolve.
  fn.GetArgumentsMutable().insert(
    fn.GetArgumentsMutable().begin(),
    FunctionArgument{ConstantExpression::FromValue(Value::BIGINT(0))});

  auto binder = Binder::CreateBinder(*context);
  ConstantBinder cb(*binder, *context, std::string{what});
  auto bound = cb.Bind(fn_expr);
  if (bound->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("'", what, "' did not bind to a scorer function: '", input, "'"));
  }

  auto& bound_fn = irs::utils::downCast<BoundFunctionExpression>(*bound);
  for (auto& child : bound_fn.GetChildrenMutable()) {
    if (child->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT &&
        child->IsFoldable()) {
      auto val = ExpressionExecutor::EvaluateScalar(*context, *child);
      child = std::make_unique<BoundConstantExpression>(std::move(val));
    }
  }

  auto extracted = ExtractScorerFromBound(bound_fn, name);
  if (!extracted) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("'", what, "' scorer args must be constants: '", input, "'"));
  }
  return std::move(*extracted);
}

std::optional<std::string> ScorerCall(std::string_view name,
                                      ScorerParameters& parameters) {
  // What SQL calls don't take.
  static constexpr auto kInternal =
    std::to_array<std::string_view>({"approximate", "boost_as_score"});
  std::optional<std::vector<std::string>> arguments;
  const auto collect = [&]<typename P>(std::type_identity<P>) {
    if (P::Owner::type_name() != name) {
      return;
    }
    arguments.emplace();
    boost::pfr::for_each_field_with_name(
      P{}, [&]<typename F>(std::string_view field, const F& value) {
        if (absl::c_linear_search(kInternal, field)) {
          return;
        }
        if (auto given = parameters.extract(field)) {
          auto& text = given.mapped();
          float number = 0;
          if (std::is_same_v<F, bool>    ? text != "true" && text != "false"
              : std::is_same_v<F, float> ? !absl::SimpleAtof(text, &number)
                                         : false) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("invalid value '", text, "' for '", field,
                                    "' of scorer '", name, "'"));
          }
          arguments->push_back(std::is_enum_v<F>
                                 ? duckdb::Value{text}.ToSQLString()
                                 : std::move(text));
        } else if constexpr (std::is_enum_v<F>) {
          arguments->push_back(
            absl::StrCat("'", magic_enum::enum_name(value), "'"));
        } else if constexpr (std::is_same_v<F, bool>) {
          arguments->emplace_back(value ? "true" : "false");
        } else {
          arguments->push_back(absl::StrCat(value));
        }
      });
  };
  [&]<typename... P>(std::type_identity<std::variant<P...>>) {
    (collect(std::type_identity<P>{}), ...);
  }(std::type_identity<irs::ScorerOptions::Params>{});
  if (!arguments) {
    return std::nullopt;
  }
  auto call = absl::StrCat(name, "(", absl::StrJoin(*arguments, ","), ")");
  ParseScorerExpression(nullptr, call, name);
  return call;
}

}  // namespace sdb::search
