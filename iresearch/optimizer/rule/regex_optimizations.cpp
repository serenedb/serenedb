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

#include <absl/strings/str_cat.h>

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

struct LikeString {
  bool exists = true;
  bool escaped = false;
  std::string like_string = "";
};

static void AddCharacter(char chr, LikeString& ret, bool contains) {
  // if the character is a control character, then don't return a possible LIKE
  // match
  if (iscntrl(static_cast<unsigned char>(chr))) {
    ret.exists = false;
    return;
  }
  if (!contains && (chr == '%' || chr == '_' || chr == '\\')) {
    ret.like_string += '\\';
  }
  ret.like_string += chr;
}

static void AddCodepoint(int32_t codepoint, LikeString& ret, bool contains) {
  int sz = 0;
  char utf8_str[4];
  if (!irs::utf8_utils::CodepointToUtf8(codepoint, sz, utf8_str)) {
    // invalid codepoint
    ret.exists = false;
    return;
  }
  for (idx_t i = 0; i < idx_t(sz); i++) {
    AddCharacter(utf8_str[i], ret, contains);
  }
}

static LikeString GetLikeStringEscaped(re2::Regexp* regexp,
                                       bool contains = false) {
  D_ASSERT(regexp->op() == re2::kRegexpLiteralString ||
           regexp->op() == re2::kRegexpLiteral);
  LikeString ret;

  if (regexp->parse_flags() & re2::Regexp::FoldCase ||
      !(regexp->parse_flags() & re2::Regexp::OneLine)) {
    // parse flags can turn on and off within a regex match, return no
    // optimization For now, we just don't optimize if these every turn on.
    // TODO: logic to attempt the optimization, then if the parse flags change,
    // then abort
    ret.exists = false;
    return ret;
  }

  // case insensitivity may be on now, but it can also turn off.
  if (regexp->op() == re2::kRegexpLiteralString) {
    auto nrunes = (idx_t)regexp->nrunes();
    auto runes = regexp->runes();
    for (idx_t i = 0; i < nrunes; i++) {
      AddCodepoint(runes[i], ret, contains);
      if (!ret.exists) {
        return ret;
      }
    }
  } else {
    auto rune = regexp->rune();
    AddCodepoint(rune, ret, contains);
  }
  D_ASSERT(ret.like_string.size() >= 1 || !ret.exists);
  return ret;
}

static LikeString LikeMatchFromRegex(re2::RE2& pattern) {
  LikeString ret = LikeString();
  auto num_subs = pattern.Regexp()->nsub();
  auto subs = pattern.Regexp()->sub();
  auto cur_sub_index = 0;
  while (cur_sub_index < num_subs) {
    switch (subs[cur_sub_index]->op()) {
      case re2::kRegexpAnyChar:
        absl::StrAppend(&ret.like_string, cur_sub_index == 0 ? "%" : "", "_",
                        cur_sub_index + 1 == num_subs ? "%" : "");
        break;
      case re2::kRegexpStar:
        // .* is a Star operator is a anyChar operator as a child.
        // any other child operator would represent a pattern LIKE cannot match.
        if (subs[cur_sub_index]->nsub() == 1 &&
            subs[cur_sub_index]->sub()[0]->op() == re2::kRegexpAnyChar) {
          ret.like_string += "%";
          break;
        }
        ret.exists = false;
        return ret;
      case re2::kRegexpLiteralString:
      case re2::kRegexpLiteral: {
        // if this is the only matching op, we should have directly called
        // GetEscapedLikeString
        D_ASSERT(!(cur_sub_index == 0 && cur_sub_index + 1 == num_subs));
        // if the kRegexpLiteral or kRegexpLiteralString is the only op to match
        // the string can directly be converted into a contains
        LikeString escaped_like_string =
          GetLikeStringEscaped(subs[cur_sub_index], false);
        if (!escaped_like_string.exists) {
          return escaped_like_string;
        }
        absl::StrAppend(&ret.like_string, cur_sub_index == 0 ? "%" : "",
                        escaped_like_string.like_string,
                        cur_sub_index + 1 == num_subs ? "%" : "");
        ret.escaped = escaped_like_string.escaped;
        break;
      }
      case re2::kRegexpBeginText:
        // anchors are represented by the absence of a leading / trailing '%',
        // so they must be at the edges
        if (cur_sub_index != 0) {
          ret.exists = false;
          return ret;
        }
        break;
      case re2::kRegexpEndText:
        if (cur_sub_index + 1 != num_subs) {
          ret.exists = false;
          return ret;
        }
        break;
      case re2::kRegexpEmptyMatch:
        break;
      default:
        // some other regexp op that doesn't have an equivalent to a like string
        // return false;
        ret.exists = false;
        return ret;
    }
    cur_sub_index += 1;
  }
  return ret;
}

std::unique_ptr<Expression> RegexOptimizationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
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

  LikeString like_string;
  // check for a like string. If we can convert it to a like string, the like
  // string optimizer will further optimize suffix and prefix things.
  if (pattern.Regexp()->op() == re2::kRegexpLiteralString ||
      pattern.Regexp()->op() == re2::kRegexpLiteral) {
    // convert to contains.
    LikeString escaped_like_string =
      GetLikeStringEscaped(pattern.Regexp(), true);
    if (!escaped_like_string.exists) {
      return nullptr;
    }

    // if regexp had options, remove them so the new Contains Expression can be
    // matched for other optimizers.
    if (root.GetChildrenMutable().size() == 3) {
      root.GetChildrenMutable().pop_back();
      D_ASSERT(root.GetChildrenMutable().size() == 2);
    }

    auto parameter = std::make_unique<BoundConstantExpression>(
      Value(std::move(escaped_like_string.like_string)));
    auto contains = BindBuiltinScalarFunction(
      GetContext(), "contains", std::move(root.GetChildrenMutable()));

    contains->GetChildrenMutable()[1] = std::move(parameter);

    return std::move(contains);
  } else if (pattern.Regexp()->op() == re2::kRegexpConcat) {
    like_string = LikeMatchFromRegex(pattern);
  } else {
    like_string.exists = false;
  }

  if (!like_string.exists) {
    return nullptr;
  }

  // if regexp had options, remove them so the new Like Expression can be
  // matched for other optimizers.
  if (root.GetChildrenMutable().size() == 3) {
    root.GetChildrenMutable().pop_back();
    D_ASSERT(root.GetChildrenMutable().size() == 2);
  }

  auto like_expression = BindBuiltinScalarFunction(
    GetContext(), LikeFun::Name, std::move(root.GetChildrenMutable()));

  // Clear the bind info, as the LikeFun bind info is not valid for this new
  // expression.
  like_expression->BindInfoMutable().reset();

  auto parameter = std::make_unique<BoundConstantExpression>(
    Value(std::move(like_string.like_string)));
  like_expression->GetChildrenMutable()[1] = std::move(parameter);
  return std::move(like_expression);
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
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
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
