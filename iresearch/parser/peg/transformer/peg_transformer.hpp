#pragma once

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/peg/ast/unpivot_name_values.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/parser/peg/transformer/parse_result.hpp"
#include "iresearch/parser/peg/transformer/rule_transform.hpp"
#include "iresearch/parser/peg/ast/add_column_entry.hpp"
#include "iresearch/parser/peg/ast/column_constraint_entry.hpp"
#include "iresearch/parser/peg/ast/analyze_target.hpp"
#include "iresearch/parser/peg/ast/column_elements.hpp"
#include "iresearch/parser/peg/ast/create_table_column_element.hpp"
#include "iresearch/parser/peg/ast/create_table_definition.hpp"
#include "iresearch/parser/peg/ast/partition_sorted_options.hpp"
#include "iresearch/parser/peg/ast/distinct_clause.hpp"
#include "iresearch/parser/peg/ast/describe_target.hpp"
#include "iresearch/parser/peg/ast/generated_column_definition.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option_value.hpp"
#include "iresearch/parser/peg/ast/index_element_definition.hpp"
#include "iresearch/parser/peg/ast/insert_values.hpp"
#include "iresearch/parser/peg/ast/create_pivot_entry.hpp"
#include "iresearch/parser/peg/ast/join_prefix.hpp"
#include "iresearch/parser/peg/ast/join_qualifier.hpp"
#include "iresearch/parser/peg/ast/key_actions.hpp"
#include "iresearch/parser/peg/ast/limit_percent_result.hpp"
#include "iresearch/parser/peg/ast/macro_parameter.hpp"
#include "iresearch/parser/peg/ast/on_conflict_expression_target.hpp"
#include "iresearch/parser/peg/ast/sequence_option.hpp"
#include "iresearch/parser/peg/ast/setting_info.hpp"
#include "iresearch/parser/peg/ast/table_alias.hpp"
#include "iresearch/parser/peg/ast/cast_arguments.hpp"
#include "iresearch/parser/peg/ast/expression_chain.hpp"
#include "iresearch/parser/peg/ast/method_arguments.hpp"
#include "iresearch/parser/peg/ast/trim_arguments.hpp"
#include "iresearch/parser/peg/ast/trigger_event_info.hpp"
#include "iresearch/parser/peg/ast/trigger_table_referencing_info.hpp"
#include "iresearch/parser/peg/ast/window_frame.hpp"
#include "iresearch/function/macro_function.hpp"
#include <optional>
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_data/connect_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/job_schedule_info.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/common/enums/date_part_specifier.hpp"

#include <span>

namespace duckdb {

// Forward declare
struct QualifiedName;
struct CompiledGrammar;
struct MatcherToken;
struct GroupingExpressionMap;
class Matcher;
class TokenIterator;

enum class GroupByExpressionInfoType : uint8_t { EXPRESSION, EMPTY, CUBE, ROLLUP, GROUPING_SETS };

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
	PEGTransformer(const ParserOptions &options_p, std::span<const MatcherToken> tokens_p)
	    : options(options_p), tokens(tokens_p) {
	}

public:
	//! Bridges between string-typed and Identifier-typed rule results, and takes a rule's strings as Identifiers.
	template <typename T>
	T Transform(ParseResult &parse_result) {
		if constexpr (std::is_same_v<T, std::string> || std::is_same_v<T, Identifier>) {
			switch (parse_result.type) {
			case ParseResultType::IDENTIFIER:
				return parse_result.Cast<IdentifierParseResult>().identifier;
			case ParseResultType::KEYWORD:
				return T(FoldKeyword(parse_result));
			case ParseResultType::STRING:
				return T(parse_result.Cast<StringLiteralParseResult>().result);
			case ParseResultType::OPERATOR:
				return T(parse_result.Cast<OperatorParseResult>().operator_token);
			default:
				break;
			}
		}
		auto &transform = GetTransform(parse_result);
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
				return StringsToIdentifiers(Run<std::vector<std::string>>(transform, parse_result));
			}
		}
		ThrowUnexpectedResult(parse_result);
	}

	template <typename T>
	std::vector<T> TransformAll(std::span<std::reference_wrapper<ParseResult>> parse_results) {
		std::vector<T> results;
		results.reserve(parse_results.size());
		for (auto &parse_result : parse_results) {
			results.push_back(Transform<T>(parse_result.get()));
		}
		return results;
	}

	template <typename T>
	void TransformOptional(ListParseResult &list_pr, idx_t child_idx, T &target) {
		auto &opt = list_pr.Child<OptionalParseResult>(child_idx);
		if (opt.HasResult()) {
			target = Transform<T>(opt.GetResult());
		}
	}

	QueryLocation GetLocation(const ParseResult &parse_result) const {
		const auto [begin, end] = parse_result.tokens;
		D_ASSERT(begin < end && end <= tokens.size());
		const auto offset = tokens[begin].offset;
		auto &last = tokens[end - 1];
		return QueryLocation(offset, last.offset + last.text.size() - offset);
	}

	static bool HasTransform(const ParseResult &parse_result) {
		auto rule = parse_result.GetRule();
		return rule && rule->transform;
	}

	void ClearParameters();
	static void ParamTypeCheck(PreparedParamType last_type, PreparedParamType new_type);
	void SetParam(const Identifier &name, idx_t index, PreparedParamType type);
	bool GetParam(const Identifier &name, idx_t &index, PreparedParamType type);
	void SetParamCount(idx_t new_count);
	idx_t ParamCount() const;
	std::unique_ptr<SQLStatement> CreatePivotStatement(std::unique_ptr<SQLStatement> statement);
	std::unique_ptr<SQLStatement> GenerateCreateEnumStmt(std::unique_ptr<CreatePivotEntry> entry);
	void PivotEntryCheck(const std::string &type);
	void ExtractCTEsRecursive(CommonTableExpressionMap &cte_map);
	bool IsWindowFrameDefault(WindowBoundary start, WindowBoundary end);
	void RegisterWindowClause(const Identifier &window_name, const WindowExpression &window);
	std::unique_ptr<WindowExpression> GetWindowClause(const Identifier &window_name);
	std::string FoldKeyword(ParseResult &keyword) const {
		return FoldIdentifier(keyword.Cast<KeywordParseResult>().keyword, options.identifier_case_mode);
	}
	void AddDepth(idx_t levels) {
		height += levels;
	}
	idx_t StatementHeight() const {
		return height;
	}

private:
	static const RuleTransform &GetTransform(const ParseResult &parse_result) {
		if (!HasTransform(parse_result)) {
			ThrowMissingTransform(parse_result);
		}
		return parse_result.GetRule()->transform;
	}
	[[noreturn]] static void ThrowMissingTransform(const ParseResult &parse_result);
	[[noreturn]] static void ThrowUnexpectedResult(const ParseResult &parse_result);

	template <typename T>
	T Run(const RuleTransform &transform, ParseResult &parse_result) {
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
	void VerifyHeight(const ParseResult &parse_result, ParsedExpression &expr) const;

	template <typename T>
	void VerifyResultHeight(const ParseResult &parse_result, const T &result) const {
		if constexpr (std::is_same_v<T, std::unique_ptr<ParsedExpression>> ||
		              std::is_same_v<T, std::unique_ptr<WindowExpression>>) {
			if (result) {
				VerifyHeight(parse_result, *result);
			}
		} else if constexpr (std::is_same_v<T, std::vector<std::unique_ptr<ParsedExpression>>>) {
			for (auto &entry : result) {
				VerifyResultHeight(parse_result, entry);
			}
		} else if constexpr (std::is_same_v<T, std::pair<Identifier, std::unique_ptr<ParsedExpression>>> ||
		                     std::is_same_v<T, std::pair<std::string, std::unique_ptr<ParsedExpression>>>) {
			VerifyResultHeight(parse_result, result.second);
		}
	}
#endif

public:
	identifier_map_t<idx_t> named_parameter_map;
	idx_t prepared_statement_parameter_index = 0;

	identifier_map_t<NamedWindow> *named_windows = nullptr;

	std::vector<std::unique_ptr<CreatePivotEntry>> pivot_entries;
	std::vector<std::reference_wrapper<CommonTableExpressionMap>> stored_cte_map;

	//! When parsing a top-level SELECT ... INTO target, captures the target table.
	//! Consumed and cleared at the statement boundary. select_depth counts the
	//! SelectStatementInternal frames currently on the stack; INTO is rejected
	//! whenever more than one frame is active (i.e. a nested SELECT).
	std::unique_ptr<BaseTableRef> select_into_target;
	idx_t select_depth = 0;

	PreparedParamType last_param_type = PreparedParamType::INVALID;
	bool in_window_definition = false;
	bool has_anonymous_parameters = false;

	const ParserOptions &options;

private:
	const std::span<const MatcherToken> tokens;
	idx_t height = 0;
};

inline ParseResult &GetChoiceResult(ParseResult &parse_result) {
	return parse_result.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
}

template <typename T>
T TransformChoice(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.Transform<T>(GetChoiceResult(parse_result));
}

template <typename T>
T TransformChoiceIfAny(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &choice_result = GetChoiceResult(parse_result);
	return PEGTransformer::HasTransform(choice_result) ? transformer.Transform<T>(choice_result) : T();
}

class PEGTransformerFactory {
public:
	static void RegisterDefaultTransforms(ParsedGrammar &grammar);

	static ParseResult &ExtractResultFromParens(ParseResult &parse_result);
	static std::span<std::reference_wrapper<ParseResult>> ExtractParseResultsFromList(ParseResult &parse_result);
	static bool ExpressionIsEmptyStar(const ParsedExpression &expr);
	static QualifiedName StringToQualifiedName(std::span<const std::string> input);
	static QualifiedName QualifyName(const Identifier &catalog, std::span<const Identifier> schemas, const Identifier &name);
	static QualifiedColumnName StringToQualifiedColumnName(const std::vector<std::string> &input);
	static LogicalType GetIntervalTargetType(DatePartSpecifier date_part);
	static LogicalType ApplyColumnCollation(const std::optional<LogicalType> &type, std::unique_ptr<ParsedExpression> collation);
	static std::unique_ptr<ParsedExpression> NestedType(Identifier name,
	                                                    child_list_t<std::unique_ptr<ParsedExpression>> children);
	static void AddGroupByExpression(std::unique_ptr<ParsedExpression> expression, GroupingExpressionMap &map,
	                                 GroupByNode &result, std::vector<ProjectionIndex> &result_set);
	static std::vector<GroupingSet> GroupByExpressionUnfolding(GroupByExpressionInfo &group_by_expr,
	                                                      GroupingExpressionMap &map, GroupByNode &result);
	static std::unique_ptr<ResultModifier> VerifyLimitOffset(LimitPercentResult &limit, LimitPercentResult &offset);
	static std::unique_ptr<QueryNode> ToRecursiveCTE(std::unique_ptr<QueryNode> node, const Identifier &name,
	                                            std::vector<Identifier> &aliases,
	                                            std::vector<std::unique_ptr<ParsedExpression>> &key_targets);
	static void WrapRecursiveView(std::unique_ptr<CreateViewInfo> &info, std::unique_ptr<QueryNode> inner_node);
	static void ConvertToRecursiveView(std::unique_ptr<CreateViewInfo> &info, std::unique_ptr<QueryNode> &node);
	static void VerifyColumnRefs(const ParsedExpression &expr);
	static void RemoveOrderQualificationRecursive(std::unique_ptr<ParsedExpression> &root_expr);
	static bool TransformPivotInList(std::unique_ptr<ParsedExpression> &expr, PivotColumnEntry &entry);
	static void AddPivotEntry(PEGTransformer &transformer, std::string enum_name, std::unique_ptr<SelectNode> base,
	                          std::unique_ptr<ParsedExpression> column, std::unique_ptr<QueryNode> subquery, bool has_parameters);
	static Value GetConstantExpressionValue(std::unique_ptr<ParsedExpression> &expr);
	static Value ConstantOptionValue(const ParsedExpression &value, std::string_view option_kind);
	static void SplitGenericOptions(const std::vector<GenericCopyOption> &options_in,
	                                case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &parsed_options,
	                                irs::containers::NodeHashMap<std::string, Value> &options, const char *statement_name);
	//! Fold `(k v, ...)` into unbound expressions, for statements that resolve every option at bind time
	//! instead of splitting literals out at parse time. Validates like SplitGenericOptions.
	static void CollectGenericOptions(const std::vector<GenericCopyOption> &options_in,
	                                  case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &options,
	                                  const char *statement_name);
	static void AddToMultiStatement(const std::unique_ptr<MultiStatement> &multi_statement,
	                                std::unique_ptr<AlterInfo> alter_info);
	static std::unique_ptr<DropStatement> MakeDropStatement(std::unique_ptr<DropInfo> info, std::vector<QualifiedName> names);
	static bool TransformFunctionArgumentTypes(PEGTransformer &transformer, OptionalParseResult &signature,
	                                           std::vector<LogicalType> &types);
	static ObjectReference TransformRoutineReference(PEGTransformer &transformer, ParseResult &routine);
	static void TransformRoutineKind(ParseResult &kind, bool &include_functions, bool &include_procedures);
	static void AddUpdateToMultiStatement(const std::unique_ptr<MultiStatement> &multi_statement, const std::string &column_name,
	                                      const AlterEntryData &table_data,
	                                      const std::unique_ptr<ParsedExpression> &original_expression);
	static std::unique_ptr<MultiStatement> TransformAndMaterializeAlter(AlterEntryData &data,
	                                                               std::unique_ptr<AlterInfo> info_with_null_placeholder,
	                                                               const std::string &column_name,
	                                                               std::unique_ptr<ParsedExpression> expression,
	                                                               std::unique_ptr<SQLStatement> before_update);
	static bool TransformSerialType(LogicalType &type);
	static RoleSpec TransformOwnerRoleSpec(PEGTransformer &transformer, ParseResult &owner_role_spec);
	static void CollectConfigClause(PEGTransformer &transformer, ParseResult &config, std::vector<std::string> &set_config,
	                                std::vector<std::string> &reset_config, bool &reset_all_config);

#include "iresearch/parser/peg/transformer/peg_transformer_declarations.gen.inc"

	static std::span<const GeneratedRuleTransform> GeneratedTransforms();

	static std::string ExtractFormat(const std::string &file_path);
	static std::string ResolveCopyFormat(const std::string &format, const std::string &file_path);
};

} // namespace duckdb
