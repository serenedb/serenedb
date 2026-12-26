////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/rule/regex_optimizations.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <iterator>
#include <span>
#include <string_view>

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/regexp.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "re2/re2.h"
#include "re2/regexp.h"

namespace duckdb {

RegexOptimizationRule::RegexOptimizationRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  func->function = std::make_unique<SpecificFunctionMatcher>("regexp_matches");
  func->policy = SetMatcher::Policy::SOME_ORDERED;
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());

  root = std::move(func);
}

namespace {

using re2::Regexp;

struct SimplifiedRegexp {
  enum class Form : uint8_t {
    REGEXP,
    CONTAINS,
    LIKE,
  };

  Form form = Form::REGEXP;
  std::string text;
};

bool AppendLiteral(Regexp& literal, bool escape, std::string& text) {
  if (literal.parse_flags() & Regexp::FoldCase ||
      !(literal.parse_flags() & Regexp::OneLine)) {
    return false;
  }
  const auto append = [&](int32_t rune) {
    char encoded[4];
    int size = 0;
    if (!irs::utf8_utils::CodepointToUtf8(rune, size, encoded)) {
      return false;
    }
    return absl::c_all_of(std::string_view(encoded, size), [&](char c) {
      if (absl::ascii_iscntrl(static_cast<unsigned char>(c))) {
        return false;
      }
      if (escape && (c == '%' || c == '_' || c == '\\')) {
        text += '\\';
      }
      text += c;
      return true;
    });
  };
  return literal.op() == re2::kRegexpLiteral
           ? append(literal.rune())
           : absl::c_all_of(std::span(literal.runes(), literal.nrunes()),
                            append);
}

bool AppendLikePattern(std::span<Regexp*> parts, std::string& text) {
  const auto skip_edge = [](auto& it, auto end, re2::RegexpOp anchor) {
    bool open = true;
    for (; it != end; ++it) {
      const auto op = (*it)->op();
      if (op == anchor) {
        open = false;
      } else if (op != re2::kRegexpEmptyMatch &&
                 (op != re2::kRegexpStar || !open)) {
        break;
      }
    }
    return open;
  };
  auto begin = parts.begin();
  const bool open_begin = skip_edge(begin, parts.end(), re2::kRegexpBeginText);
  auto end = parts.rbegin();
  const bool open_end =
    skip_edge(end, std::make_reverse_iterator(begin), re2::kRegexpEndText);
  if (open_begin) {
    text += '%';
  }
  for (auto* part : std::span(begin, end.base())) {
    switch (part->op()) {
      case re2::kRegexpAnyChar:
        text += '_';
        break;
      case re2::kRegexpStar:
        if (part->sub()[0]->op() != re2::kRegexpAnyChar) {
          return false;
        }
        text += '%';
        break;
      case re2::kRegexpLiteral:
      case re2::kRegexpLiteralString:
        if (!AppendLiteral(*part, true, text)) {
          return false;
        }
        break;
      case re2::kRegexpEmptyMatch:
        break;
      default:
        return false;
    }
  }
  if (open_end) {
    text += '%';
  }
  return true;
}

SimplifiedRegexp Simplify(Regexp& regexp) {
  using Form = SimplifiedRegexp::Form;
  SimplifiedRegexp result;
  switch (regexp.op()) {
    case re2::kRegexpLiteral:
    case re2::kRegexpLiteralString:
      if (AppendLiteral(regexp, false, result.text)) {
        result.form = Form::CONTAINS;
      }
      break;
    case re2::kRegexpConcat:
      if (AppendLikePattern(std::span(regexp.sub(), regexp.nsub()),
                            result.text)) {
        result.form = Form::LIKE;
      }
      break;
    default:
      break;
  }
  return result;
}

}  // namespace

std::unique_ptr<Expression> RegexOptimizationRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = downCast<BoundConstantExpression>(bindings[2].get());
  D_ASSERT(root.GetChildrenMutable().size() == 2 ||
           root.GetChildrenMutable().size() == 3);
  for (idx_t i = 0; i < 2; i++) {
    const auto& type = root.GetChildren()[i]->GetReturnType();
    if (type.id() == LogicalTypeId::VARCHAR &&
        !StringType::GetCollation(type).empty()) {
      return nullptr;
    }
  }
  auto regexp_bind_data =
    downCast<RegexpMatchesBindData>(*root.BindInfo().get());

  auto constant_value =
    ExpressionExecutor::EvaluateScalar(GetContext(), constant_expr);
  D_ASSERT(constant_value.type() == constant_expr.GetReturnType());

  re2::RE2::Options parsed_options = regexp_bind_data.options;

  if (constant_expr.GetValue().IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(root.GetReturnType()));
  }
  auto patt_str = StringValue::Get(constant_value);

  // the constant_expr is a scalar expression that we have to fold
  if (!constant_expr.IsFoldable()) {
    return nullptr;
  };

  re2::RE2 pattern(patt_str, parsed_options);
  if (!pattern.ok()) {
    return nullptr;  // this should fail somewhere else
  }

  auto simplified = Simplify(*pattern.Regexp());
  if (simplified.form == SimplifiedRegexp::Form::REGEXP) {
    return nullptr;
  }
  auto& children = root.GetChildrenMutable();
  children.resize(1);
  children.push_back(std::make_unique<BoundConstantExpression>(
    Value(std::move(simplified.text))));
  return BindBuiltinScalarFunction(
    GetContext(),
    simplified.form == SimplifiedRegexp::Form::CONTAINS ? "contains"
                                                        : LikeFun::Name,
    std::move(children));
}

RegexpReplaceExtractRule::RegexpReplaceExtractRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  func->function = std::make_unique<SpecificFunctionMatcher>("regexp_replace");
  func->policy = SetMatcher::Policy::SOME_ORDERED;
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());
  func->matchers.push_back(std::make_unique<ConstantExpressionMatcher>());
  root = std::move(func);
}

static bool RegexpHasWholeTextAnchors(re2::Regexp* regexp) {
  if (regexp->op() != re2::kRegexpConcat || regexp->nsub() < 2) {
    return false;
  }
  auto subs = regexp->sub();
  return subs[0]->op() == re2::kRegexpBeginText &&
         subs[regexp->nsub() - 1]->op() == re2::kRegexpEndText;
}

// Rewrites `regexp_replace(s, P, '\N')` into `regexp_extract(s, P, N, 'k')`
// when parsed RE2 anchors prove that any match spans the whole input. The
// original pattern is preserved; any regexp_extract pattern simplification
// belongs in a separate optimization.
std::unique_ptr<Expression> RegexpReplaceExtractRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  if (!root.BindInfo()) {
    return nullptr;
  }
  auto& bind_data = downCast<RegexpReplaceBindData>(*root.BindInfo());
  if (!bind_data.constant_pattern || bind_data.global_replace) {
    return nullptr;
  }
  // Literal mode treats `^`/`$` as literal chars, so the shape check below
  // would be meaningless.
  if (bind_data.options.literal()) {
    return nullptr;
  }

  const auto& replace_const =
    downCast<BoundConstantExpression>(bindings[3].get());
  if (replace_const.GetValue().IsNull() ||
      replace_const.GetValue().type().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  const auto& replace_str = StringValue::Get(replace_const.GetValue());
  int32_t group_index;
  // Only a bare backreference can be represented by regexp_extract. Replacement
  // literals or composites such as `x\1`, `\1x`, and `\1\2` must stay on
  // regexp_replace.
  if (replace_str.size() != 2 || replace_str[0] != '\\' ||
      replace_str[1] < '0' || replace_str[1] > '9') {
    return nullptr;
  }
  group_index = replace_str[1] - '0';

  const auto& pattern = bind_data.constant_string;
  re2::RE2 compiled(re2::StringPiece(pattern.c_str(), pattern.size()),
                    bind_data.options);
  if (!compiled.ok() || !RegexpHasWholeTextAnchors(compiled.Regexp())) {
    return nullptr;
  }
  if (group_index > compiled.NumberOfCapturingGroups()) {
    // leave reporting the invalid back-reference to regexp_replace
    return nullptr;
  }

  std::string options_str = "k";
  if (root.GetChildrenMutable().size() == 4) {
    auto& options_const =
      downCast<BoundConstantExpression>(*root.GetChildrenMutable()[3]);
    if (options_const.GetValue().IsNull() ||
        options_const.GetValue().type().id() != LogicalTypeId::VARCHAR) {
      return nullptr;
    }
    options_str = StringValue::Get(options_const.GetValue()) + options_str;
  }

  std::vector<std::unique_ptr<Expression>> extract_children;
  extract_children.emplace_back(std::move(root.GetChildrenMutable()[0]));
  extract_children.emplace_back(
    std::make_unique<BoundConstantExpression>(Value(pattern)));
  extract_children.emplace_back(
    std::make_unique<BoundConstantExpression>(Value::INTEGER(group_index)));
  extract_children.emplace_back(
    std::make_unique<BoundConstantExpression>(Value(std::move(options_str))));

  return BindBuiltinScalarExpression(rewriter.context, "regexp_extract",
                                     std::move(extract_children));
}

}  // namespace duckdb
