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

#pragma once

#include <optional>
#include <span>

#include "catalog/kind.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_server_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/peg/ast/cast_arguments.hpp"
#include "iresearch/parser/peg/ast/ddl.hpp"
#include "iresearch/parser/peg/ast/distinct_clause.hpp"
#include "iresearch/parser/peg/ast/expression_chain.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option_value.hpp"
#include "iresearch/parser/peg/ast/insert_values.hpp"
#include "iresearch/parser/peg/ast/join_prefix.hpp"
#include "iresearch/parser/peg/ast/join_qualifier.hpp"
#include "iresearch/parser/peg/ast/limit_percent_result.hpp"
#include "iresearch/parser/peg/ast/method_arguments.hpp"
#include "iresearch/parser/peg/ast/on_conflict_expression_target.hpp"
#include "iresearch/parser/peg/ast/setting_info.hpp"
#include "iresearch/parser/peg/ast/table_alias.hpp"
#include "iresearch/parser/peg/ast/trim_arguments.hpp"
#include "iresearch/parser/peg/ast/unpivot_name_values.hpp"
#include "iresearch/parser/peg/ast/window_frame.hpp"
#include "iresearch/parser/peg/ast/with_statement.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/transformer/parse_result.hpp"
#include "iresearch/parser/peg/transformer/rule_transform.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

// Forward declare
struct QualifiedName;
struct CompiledGrammar;
struct MatcherToken;
struct GroupingExpressionMap;
class Matcher;
class TokenIterator;

enum class GroupByExpressionInfoType : uint8_t {
  EXPRESSION,
  EMPTY,
  CUBE,
  ROLLUP,
  GROUPING_SETS,
};

struct GroupByExpressionInfo {
  GroupByExpressionInfoType type = GroupByExpressionInfoType::EMPTY;
  std::unique_ptr<ParsedExpression> expression;
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
  std::vector<GroupByExpressionInfo> children;
};

struct GeneratedRuleTransform {
  std::string_view rule_name;
  RuleTransform transform;
  bool collapsible = false;
};

struct NamedWindow {
  std::unique_ptr<WindowExpression> window;
  idx_t height;
};

class PEGTransformer {
 public:
  PEGTransformer(const ParserOptions& options_p,
                 std::span<const MatcherToken> tokens_p)
    : options(options_p), tokens(tokens_p) {}

 public:
  //! Bridges between string-typed and Identifier-typed rule results, and takes
  //! a rule's strings as Identifiers.
  template<typename T>
  T Transform(ParseResult& parse_result) {
    if constexpr (std::is_same_v<T, std::string> ||
                  std::is_same_v<T, Identifier>) {
      switch (parse_result.type) {
        case ParseResultType::IDENTIFIER:
          return downCast<IdentifierParseResult>(parse_result).identifier;
        case ParseResultType::KEYWORD:
          return T(FoldKeyword(parse_result));
        case ParseResultType::STRING:
          return T(downCast<StringLiteralParseResult>(parse_result).result);
        case ParseResultType::OPERATOR:
          return T(downCast<OperatorParseResult>(parse_result).operator_token);
        default:
          break;
      }
    }
    auto& transform = GetTransform(parse_result);
    if (transform.template Returns<T>()) {
      return Run<T>(transform, parse_result);
    }
    if constexpr (std::is_same_v<T, std::string>) {
      if (transform.template Returns<Identifier>()) {
        return Run<Identifier>(transform, parse_result).GetIdentifierName();
      }
    } else if constexpr (std::is_same_v<T, Identifier>) {
      if (transform.template Returns<std::string>()) {
        return Identifier(Run<std::string>(transform, parse_result));
      }
    } else if constexpr (std::is_same_v<T, std::vector<Identifier>>) {
      if (transform.template Returns<std::vector<std::string>>()) {
        return StringsToIdentifiers(
          Run<std::vector<std::string>>(transform, parse_result));
      }
    }
    ThrowUnexpectedResult(parse_result);
  }

  template<typename T>
  std::vector<T> TransformAll(
    std::span<std::reference_wrapper<ParseResult>> parse_results) {
    std::vector<T> results;
    results.reserve(parse_results.size());
    for (auto& parse_result : parse_results) {
      results.push_back(Transform<T>(parse_result.get()));
    }
    return results;
  }

  template<typename T>
  void TransformOptional(ListParseResult& list_pr, idx_t child_idx, T& target) {
    auto& opt = list_pr.Child<OptionalParseResult>(child_idx);
    if (opt.HasResult()) {
      target = Transform<T>(opt.GetResult());
    }
  }

  QueryLocation GetLocation(const ParseResult& parse_result) const {
    const auto [begin, end] = parse_result.tokens;
    D_ASSERT(begin < end && end <= tokens.size());
    const auto offset = tokens[begin].offset;
    auto& last = tokens[end - 1];
    return QueryLocation(offset, last.offset + last.text.size() - offset);
  }

  std::span<const MatcherToken> TokensOf(
    const ParseResult& parse_result) const {
    const auto [begin, end] = parse_result.tokens;
    D_ASSERT(begin < end && end <= tokens.size());
    return tokens.subspan(begin, end - begin);
  }

  static bool HasTransform(const ParseResult& parse_result) {
    auto rule = parse_result.GetRule();
    return rule && rule->transform;
  }

  void ClearParameters();
  static void ParamTypeCheck(PreparedParamType last_type,
                             PreparedParamType new_type);
  void SetParam(const Identifier& name, idx_t index, PreparedParamType type);
  bool GetParam(const Identifier& name, idx_t& index, PreparedParamType type);
  void SetParamCount(idx_t new_count);
  idx_t ParamCount() const;
  void PivotEntryCheck(std::string_view type) const;
  std::unique_ptr<BaseTableRef> TakeInto(const QueryNode& query);
  void RequireNoInto() const;
  bool IsWindowFrameDefault(WindowBoundary start, WindowBoundary end);
  void RegisterWindowClause(const Identifier& window_name,
                            const WindowExpression& window);
  std::unique_ptr<WindowExpression> GetWindowClause(
    const Identifier& window_name);
  static std::string FoldKeyword(ParseResult& keyword) {
    return absl::AsciiStrToLower(downCast<KeywordParseResult>(keyword).keyword);
  }
  void AddDepth(idx_t levels) { height += levels; }
  idx_t StatementHeight() const { return height; }

 private:
  static const RuleTransform& GetTransform(const ParseResult& parse_result) {
    if (!HasTransform(parse_result)) {
      ThrowMissingTransform(parse_result);
    }
    return parse_result.GetRule()->transform;
  }
  [[noreturn]] static void ThrowMissingTransform(
    const ParseResult& parse_result);
  [[noreturn]] static void ThrowUnexpectedResult(
    const ParseResult& parse_result);

  template<typename T>
  T Run(const RuleTransform& transform, ParseResult& parse_result) {
    StackDepth::Check();
    const auto siblings_height = height;
    height = 0;
    auto result = transform.template Run<T>(*this, parse_result);
    height++;
#ifdef D_ASSERT_IS_ENABLED
    VerifyResultHeight(parse_result, result);
#endif
    height = std::max(height, siblings_height);
    if constexpr (std::is_same_v<T, std::unique_ptr<ParsedExpression>>) {
      if (result && !result->HasQueryLocation()) {
        result->SetQueryLocation(GetLocation(parse_result));
      }
    } else if constexpr (std::is_same_v<T, std::unique_ptr<TableRef>> ||
                         std::is_same_v<T, std::unique_ptr<BaseTableRef>>) {
      if (!result->query_location.IsValid()) {
        result->query_location = GetLocation(parse_result);
      }
    }
    return result;
  }

#ifdef D_ASSERT_IS_ENABLED
  void VerifyHeight(const ParseResult& parse_result,
                    ParsedExpression& expr) const;

  template<typename T>
  void VerifyResultHeight(const ParseResult& parse_result,
                          const T& result) const {
    if constexpr (std::is_same_v<T, std::unique_ptr<ParsedExpression>> ||
                  std::is_same_v<T, std::unique_ptr<WindowExpression>>) {
      if (result) {
        VerifyHeight(parse_result, *result);
      }
    } else if constexpr (std::is_same_v<
                           T, std::vector<std::unique_ptr<ParsedExpression>>>) {
      for (auto& entry : result) {
        VerifyResultHeight(parse_result, entry);
      }
    } else if constexpr (
      std::is_same_v<
        T, std::pair<Identifier, std::unique_ptr<ParsedExpression>>> ||
      std::is_same_v<
        T, std::pair<std::string, std::unique_ptr<ParsedExpression>>>) {
      VerifyResultHeight(parse_result, result.second);
    }
  }
#endif

 public:
  identifier_map_t<idx_t> named_parameter_map;
  idx_t prepared_statement_parameter_index = 0;

  identifier_map_t<NamedWindow>* named_windows = nullptr;

  std::string pivot_on_data;

  std::unique_ptr<BaseTableRef> into;
  const QueryNode* into_of = nullptr;

  PreparedParamType last_param_type = PreparedParamType::INVALID;
  bool in_window_definition = false;
  bool has_anonymous_parameters = false;

  const ParserOptions& options;

 private:
  const std::span<const MatcherToken> tokens;
  idx_t height = 0;
};

inline ParseResult& GetChoiceResult(ParseResult& parse_result) {
  return downCast<ListParseResult>(parse_result)
    .Child<ChoiceParseResult>(0)
    .GetResult();
}

template<typename T>
T TransformChoice(PEGTransformer& transformer, ParseResult& parse_result) {
  return transformer.Transform<T>(GetChoiceResult(parse_result));
}

template<typename T>
T TransformChoiceIfAny(PEGTransformer& transformer, ParseResult& parse_result) {
  auto& choice_result = GetChoiceResult(parse_result);
  return PEGTransformer::HasTransform(choice_result)
           ? transformer.Transform<T>(choice_result)
           : T();
}

class PEGTransformerFactory {
 public:
  static void RegisterDefaultTransforms(ParsedGrammar& grammar);

  static ParseResult& ExtractResultFromParens(ParseResult& parse_result);
  static std::span<std::reference_wrapper<ParseResult>>
  ExtractParseResultsFromList(ParseResult& parse_result);
  static bool ExpressionIsEmptyStar(const ParsedExpression& expr);
  static LogicalType GetIntervalTargetType(DatePartSpecifier date_part);

  [[noreturn]] static void ThrowRedundantOptions();
  static void RequireName(std::string_view name);
  static std::string KeywordsOf(ParseResult& parse_result);
  static ObjectType ObjectTypeOf(ParseResult& parse_result);
  static std::string_view AliasedSetting(ParseResult& alias);
  static QualifiedName JoinParts(const std::optional<Identifier>& place,
                                 std::span<const Identifier> schemas,
                                 const Identifier& name);
  static std::string ConstantText(const ParsedExpression& expression);
  static int64_t IntegerOf(const ParsedExpression& expression);
  static sdb::catalog::Options ValuesOf(const ParsedOptions& options);
  static ObjectName NameOf(ObjectType type, const QualifiedName& name);
  static AlterTarget TargetOf(ObjectType type,
                              const std::optional<bool>& if_exists,
                              const QualifiedName& name);
  static std::unique_ptr<ParsedExpression> NestedType(
    std::string_view name,
    child_list_t<std::unique_ptr<ParsedExpression>> members);
  static std::unique_ptr<AlterInfo> DomainChange(
    AlterDomainInfo::Action action);
  static void CheckConflict(std::string_view conflict, const Identifier& table);
  static LogicalType WithCollation(const LogicalType& type,
                                   std::string_view collation);
  static std::vector<ParsedSortKey> SortKeysOf(std::vector<OrderByNode> orders);
  static FunctionClause Merge(std::vector<FunctionClause> clauses);
  static void Merge(SequenceOptions& merged, const SequenceOptions& added);

  static void AddGroupByExpression(std::unique_ptr<ParsedExpression> expression,
                                   GroupingExpressionMap& map,
                                   GroupByNode& result,
                                   std::vector<ProjectionIndex>& result_set);
  static std::vector<GroupingSet> GroupByExpressionUnfolding(
    GroupByExpressionInfo& group_by_expr, GroupingExpressionMap& map,
    GroupByNode& result);
  static std::unique_ptr<ResultModifier> VerifyLimitOffset(
    LimitPercentResult& limit, LimitPercentResult& offset);
  static std::unique_ptr<QueryNode> ToRecursiveCTE(
    std::unique_ptr<QueryNode> node, const Identifier& name,
    const std::vector<Identifier>& aliases,
    std::vector<std::unique_ptr<ParsedExpression>> key_targets);
  static void RemoveOrderQualificationRecursive(
    std::unique_ptr<ParsedExpression>& root_expr);
  static bool TransformPivotInList(std::unique_ptr<ParsedExpression>& expr,
                                   PivotColumnEntry& entry);

#include "iresearch/parser/peg/transformer/peg_transformer_declarations.gen.inc"

  static std::span<const GeneratedRuleTransform> GeneratedTransforms();
};

}  // namespace duckdb
