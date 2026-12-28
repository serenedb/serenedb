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

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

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
namespace {

bool AppendCodepoint(int32_t codepoint, bool is_like, std::string& text) {
  int size = 0;
  char bytes[4];
  if (!irs::utf8_utils::CodepointToUtf8(codepoint, size, bytes)) {
    return false;
  }
  for (const char byte : std::string_view(bytes, size)) {
    if (iscntrl(static_cast<unsigned char>(byte))) {
      return false;
    }
    if (is_like && (byte == '%' || byte == '_' || byte == '\\')) {
      text += '\\';
    }
    text += byte;
  }
  return true;
}

bool AppendLiteral(re2::Regexp& part, bool is_like, std::string& text) {
  if ((part.op() != re2::kRegexpLiteral &&
       part.op() != re2::kRegexpLiteralString) ||
      part.parse_flags() & re2::Regexp::FoldCase ||
      !(part.parse_flags() & re2::Regexp::OneLine)) {
    return false;
  }
  if (part.op() == re2::kRegexpLiteral) {
    return AppendCodepoint(part.rune(), is_like, text);
  }
  return absl::c_all_of(
    std::span(part.runes(), part.nrunes()),
    [&](const auto rune) { return AppendCodepoint(rune, is_like, text); });
}

bool CanBeEmpty(re2::Regexp* part) {
  switch (part->op()) {
    case re2::kRegexpStar:
    case re2::kRegexpQuest:
      return true;
    case re2::kRegexpRepeat:
      return part->min() == 0;
    default:
      return false;
  }
}

bool IsAnyText(re2::Regexp& part) {
  return part.op() == re2::kRegexpStar &&
         part.sub()[0]->op() == re2::kRegexpAnyChar;
}

class PatternParts {
 public:
  explicit PatternParts(re2::Regexp& regexp) {
    std::vector<re2::Regexp*> left{&regexp};
    while (!left.empty()) {
      auto* part = left.back();
      left.pop_back();
      if (part->op() == re2::kRegexpConcat ||
          part->op() == re2::kRegexpCapture) {
        const std::span inner(part->sub(), part->nsub());
        left.insert(left.end(), inner.rbegin(), inner.rend());
      } else if (part->op() != re2::kRegexpEmptyMatch) {
        parts.push_back(part);
      }
    }
    TakeAnchors();
    if (!from_begin) {
      parts.erase(parts.begin(), absl::c_find_if_not(parts, CanBeEmpty));
    }
    if (!to_end) {
      parts.erase(
        std::find_if_not(parts.rbegin(), parts.rend(), CanBeEmpty).base(),
        parts.end());
    }
  }

  std::optional<std::string> Substring() const {
    std::string text;
    if (from_begin || to_end || parts.empty() ||
        !absl::c_all_of(parts, [&](auto* part) {
          return AppendLiteral(*part, false, text);
        })) {
      return std::nullopt;
    }
    return text;
  }

  std::optional<std::string> Like() const {
    std::string like;
    bool ends_in_wildcard = false;
    const auto add_wildcard = [&] {
      if (!ends_in_wildcard) {
        like += '%';
        ends_in_wildcard = true;
      }
    };
    if (!from_begin) {
      add_wildcard();
    }
    for (auto* part : parts) {
      if (IsAnyText(*part)) {
        add_wildcard();
        continue;
      }
      if (ends_in_wildcard && CanBeEmpty(part)) {
        continue;
      }
      if (part->op() == re2::kRegexpAnyChar) {
        like += '_';
      } else if (!AppendLiteral(*part, true, like)) {
        return std::nullopt;
      }
      ends_in_wildcard = false;
    }
    if (!to_end) {
      add_wildcard();
    }
    return like;
  }

 private:
  void TakeAnchors() {
    const auto is_begin = [](re2::Regexp* part) {
      return part->op() == re2::kRegexpBeginText;
    };
    const auto is_end = [](re2::Regexp* part) {
      return part->op() == re2::kRegexpEndText;
    };
    const auto begin =
      std::find_if(parts.rbegin(), parts.rend(), is_begin).base();
    if (begin != parts.begin() &&
        std::all_of(parts.begin(), begin, [&](auto* part) {
          return is_begin(part) || CanBeEmpty(part);
        })) {
      from_begin = true;
      parts.erase(parts.begin(), begin);
    }
    const auto end = absl::c_find_if(parts, is_end);
    if (end != parts.end() && std::all_of(end, parts.end(), [&](auto* part) {
          return is_end(part) || CanBeEmpty(part);
        })) {
      to_end = true;
      parts.erase(end, parts.end());
    }
  }

  std::vector<re2::Regexp*> parts;
  bool from_begin = false;
  bool to_end = false;
};

}  // namespace

std::unique_ptr<Expression> RegexOptimizationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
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
    ExpressionExecutor::EvaluateScalar(rewriter.context, constant_expr);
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

  const auto rewrite_to = [&](std::string_view function, std::string text) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(std::move(root.GetChildrenMutable()[0]));
    arguments.push_back(
      std::make_unique<BoundConstantExpression>(Value(std::move(text))));
    return BindBuiltinScalarFunction(rewriter.context, function,
                                     std::move(arguments));
  };
  const PatternParts parts(*pattern.Regexp());
  if (auto substring = parts.Substring()) {
    return rewrite_to("contains", std::move(*substring));
  }
  if (auto like = parts.Like()) {
    return rewrite_to(LikeFun::Name, std::move(*like));
  }
  return nullptr;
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
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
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
  const auto& replace_str = StringValue::Get(replace_const.GetValue());
  int32_t group_index;
  // Only a bare backreference can be represented by regexp_extract. Replacement
  // literals or composites such as `x\1`, `\1x`, and `\1\2` must stay on
  // regexp_replace.
  if (replace_str.size() != 2 || replace_str[0] != '\\' ||
      replace_str[1] < '1' || replace_str[1] > '9') {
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
