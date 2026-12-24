#pragma once

#include <deque>
#include "iresearch/parser/peg/ast/unpivot_name_values.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/parser/peg/transformer/parse_result.hpp"
#include "iresearch/parser/peg/transformer/transform_result.hpp"
#include "iresearch/common/arena_containers/arena_ptr.hpp"
#include "iresearch/common/arena_containers/arena_vector.hpp"
#include "iresearch/parser/peg/ast/ddl.hpp"
#include "iresearch/parser/peg/ast/distinct_clause.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option_value.hpp"
#include "iresearch/parser/peg/ast/insert_values.hpp"
#include "iresearch/parser/peg/ast/join_prefix.hpp"
#include "iresearch/parser/peg/ast/join_qualifier.hpp"
#include "iresearch/parser/peg/ast/limit_percent_result.hpp"
#include "iresearch/parser/peg/ast/on_conflict_expression_target.hpp"
#include "iresearch/parser/peg/ast/setting_info.hpp"
#include "iresearch/parser/peg/ast/table_alias.hpp"
#include "iresearch/parser/peg/ast/cast_arguments.hpp"
#include "iresearch/parser/peg/ast/expression_chain.hpp"
#include "iresearch/parser/peg/ast/method_arguments.hpp"
#include "iresearch/parser/peg/ast/trim_arguments.hpp"
#include "iresearch/parser/peg/ast/window_frame.hpp"
#include <optional>
#include "catalog/kind.h"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/parser_options.hpp"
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
#include "iresearch/parser/statement/discard_statement.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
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

#include "iresearch/parser/peg/transformer/peg_transformer_result_types.gen.inc"

class PEGTransformer;
class TransformStack;
class TransformProcess;
class GeneratedTransformProcess;

using transform_process_initialize_t = void (*)(PEGTransformer &transformer, GeneratedTransformProcess &process);
using transform_process_finalize_t = arena_ptr<TransformResultValue> (*)(PEGTransformer &transformer,
                                                                         GeneratedTransformProcess &process);

struct TransformFrameOps {
	const char *name;
	transform_process_initialize_t initialize;
	transform_process_finalize_t finalize;
	bool collapsible = false;
};

template <typename T>
std::unique_ptr<TypedTransformResult<T>> TryBridgeTransformResultValue(TransformResultValue &base_result);

//! Input to start a transformer execution. The rule can be supplied explicitly for transparent parse nodes.
struct TransformInput {
	TransformInput(ParseResult &parse_result_p) // NOLINT(google-explicit-constructor): enables braced PushChild calls.
	    : parse_result(parse_result_p) {
	}
	TransformInput(const CompiledGrammarRule &rule_p, ParseResult &parse_result_p)
	    : rule(rule_p), parse_result(parse_result_p) {
	}

	optional_ptr<const CompiledGrammarRule> GetRule() const {
		// A collapsed result stands in for a rule that would have returned it unchanged; transform it as itself
		if (parse_result.collapsed) {
			return parse_result.GetRule();
		}
		return rule ? rule : parse_result.GetRule();
	}

	optional_ptr<const CompiledGrammarRule> rule;
	ParseResult &parse_result;
};

//! Produced by TransformProcess::Resume to control the next execution step.
class TransformStep {
public:
	static TransformStep Child(TransformInput input);
	static TransformStep Complete(arena_ptr<TransformResultValue> result);

	std::optional<TransformInput> GetChild();
	arena_ptr<TransformResultValue> TakeResult();

private:
	TransformStep(std::optional<TransformInput> child_p, arena_ptr<TransformResultValue> result_p)
	    : child(std::move(child_p)), result(std::move(result_p)) {
	}

private:
	std::optional<TransformInput> child;
	arena_ptr<TransformResultValue> result;
};

class TransformProcess {
public:
	virtual ~TransformProcess() = default;

	//! Resume transforming, optionally with the result of the previously requested child.
	virtual TransformStep Resume(arena_ptr<TransformResultValue> child_result) = 0;
};

class GeneratedTransformProcess final : public TransformProcess {
public:
	GeneratedTransformProcess(PEGTransformer &transformer, TransformInput input, const TransformFrameOps &info);
	~GeneratedTransformProcess() override;

	void ReserveChildSlots(idx_t count);
	void SetChildResult(idx_t slot, arena_ptr<TransformResultValue> result);
	void PushChild(TransformInput input, idx_t slot);
	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override;
	bool HasPendingChild() const {
		return pending_count > 0;
	}
	TransformInput PopPendingChild(idx_t &slot) {
		auto &child = pending_children[--pending_count];
		slot = child.slot;
		TransformInput input(child.parse_result.get());
		input.rule = child.rule;
		return input;
	}
	arena_ptr<TransformResultValue> Finalize() {
		return info.finalize(transformer, *this);
	}

	template <class T>
	T TakeResult(idx_t slot) {
		if (slot >= child_results.size() || !child_results[slot]) {
			ThrowMissingResult(slot);
		}
		auto *result_value = TryGetTransformResult<T>(*child_results[slot]);
		if (!result_value) {
			auto bridged = TryBridgeTransformResultValue<T>(*child_results[slot]);
			if (bridged) {
				auto bridged_result = std::move(bridged->value);
				child_results[slot].reset();
				return bridged_result;
			}
			ThrowUnexpectedResult(slot);
		}
		auto result = std::move(*result_value);
		auto box = static_cast<TypedTransformResult<T> *>(child_results[slot].release());
		box->TypedTransformResult<T>::~TypedTransformResult();
		return result;
	}

	template <class T>
	T &GetResult(idx_t slot) {
		if (slot >= child_results.size() || !child_results[slot]) {
			ThrowMissingResult(slot);
		}
		auto *result_value = TryGetTransformResult<T>(*child_results[slot]);
		if (!result_value) {
			ThrowUnexpectedResult(slot);
		}
		return *result_value;
	}

	struct ChildResultSlots {
		arena_ptr<TransformResultValue> &operator[](idx_t index) {
			return slots[index];
		}
		idx_t size() const {
			return count;
		}

		arena_ptr<TransformResultValue> *slots = nullptr;
		idx_t count = 0;
	};

	ParseResult &parse_result;
	const TransformFrameOps &info;
	idx_t manual_state = 0;
	ChildResultSlots child_results;

private:
	[[noreturn]] DUCKDB_API void ThrowMissingResult(idx_t slot) const;
	[[noreturn]] DUCKDB_API void ThrowUnexpectedResult(idx_t slot) const;
	DUCKDB_API void ResizeChildSlots(idx_t count);

private:
	struct PendingChild {
		optional_ptr<const CompiledGrammarRule> rule;
		idx_t slot;
		std::reference_wrapper<ParseResult> parse_result;
	};

	TransformStep NextStep();

private:
	PEGTransformer &transformer;
	PendingChild *pending_children = nullptr;
	idx_t pending_count = 0;
	idx_t pending_capacity = 0;
	optional_idx child_result_slot;
	bool completed = false;
};

struct TransformStackFrame {
	explicit TransformStackFrame(TransformInput input);

	optional_ptr<const CompiledGrammarRule> rule;
	ParseResult &parse_result;
	arena_ptr<TransformProcess> process;
	arena_ptr<TransformResultValue> child_result;
	idx_t height = 0;
};

class TransformStack {
public:
	explicit TransformStack(PEGTransformer &transformer);
	arena_ptr<TransformResultValue> Execute(TransformInput input);

	template <class T>
	T Execute(TransformInput input) {
		auto base_result = Execute(input);
		auto *result_value = TryGetTransformResult<T>(*base_result);
		if (!result_value) {
			throw InternalException("Unexpected transformer result type for root rule '%s'", input.parse_result.Name());
		}
		return std::move(*result_value);
	}

	idx_t Height() const {
		return height;
	}

#ifdef DEBUG
#endif

private:
	static constexpr idx_t INITIAL_FRAME_CAPACITY = 32;
	static constexpr idx_t MAX_RECURSION_DEPTH = 1024;

	arena_ptr<TransformResultValue> ExecuteRecursive(TransformInput input, idx_t depth, idx_t &result_height);
	template <class PROCESS>
	arena_ptr<TransformResultValue> RunProcess(PROCESS &process, TransformStackFrame &frame, idx_t depth);
	arena_ptr<TransformResultValue> RunProcess(GeneratedTransformProcess &process, TransformStackFrame &frame,
	                                           idx_t depth);
	arena_ptr<TransformResultValue> FinishFrame(TransformStackFrame &frame, arena_ptr<TransformResultValue> result,
	                                            idx_t &result_height);
	arena_ptr<TransformResultValue> ExecuteFrames(TransformInput input, idx_t &result_height);
	void PushFrame(TransformInput input);
	void InitializeFrame(TransformStackFrame &frame);
	arena_ptr<TransformResultValue> ExecuteFrame(TransformStackFrame &frame);

private:
	PEGTransformer &transformer;
	std::span<const std::pair<std::string_view, const TransformFrameOps *>> generated_ops;
	std::vector<TransformStackFrame> frames;
	idx_t height = 0;
};

struct NamedWindow {
	std::unique_ptr<WindowExpression> window;
	idx_t height;
};

class PEGTransformer {
public:
	PEGTransformer(ArenaAllocator &allocator, TokenIterator &token_iterator, ParserOptions &options_p,
	               const CompiledGrammar &grammar_p);

public:
	template <typename T>
	T Transform(ParseResult &parse_result) {
		auto base_result = TransformInternal(parse_result);

		auto *result_value = TryGetTransformResult<T>(*base_result);
		if (!result_value) {
			// allow transparent bridging between string-typed and Identifier-typed rules
			auto bridged = TryBridgeTransformResult<T>(*base_result);
			if (bridged) {
				auto bridged_result = std::move(bridged->value);
				SetResultLocation(bridged_result, parse_result.GetLocation());
				return bridged_result;
			}
			throw InternalException("Transformer for rule '%s' returned an unexpected type.", parse_result.Name());
		}

		auto result = std::move(*result_value);
		SetResultLocation(result, parse_result.GetLocation());
		return result;
	}

	//! Bridge between string-typed and Identifier-typed rule results (and their vector forms).
	//! The generic form performs no bridging; the specializations below convert transparently.
	template <typename T>
	static std::unique_ptr<TypedTransformResult<T>> TryBridgeTransformResult(TransformResultValue &base_result) {
		return TryBridgeTransformResultValue<T>(base_result);
	}

	template <typename T>
	T Transform(ListParseResult &parse_result, idx_t child_index) {
		auto &child_parse_result = parse_result.GetChild(child_index);
		return Transform<T>(child_parse_result);
	}

	template <typename T>
	void TransformOptional(ListParseResult &list_pr, idx_t child_idx, T &target) {
		auto &opt = list_pr.Child<OptionalParseResult>(child_idx);
		if (opt.HasResult()) {
			target = Transform<T>(opt.GetResult());
		}
	}

	// Make overloads return raw pointers, as ownership is handled by the ArenaAllocator.
	template <class T, typename... Args>
	T *Make(Args &&...args) {
		return allocator.Make<T>(std::forward<Args>(args)...);
	}

	template <class T>
	arena_ptr<TransformResultValue> MakeResult(T value) {
		return arena_ptr<TransformResultValue>(allocator.Make<TypedTransformResult<T>>(std::move(value)));
	}

	template <class PROCESS, typename... Args>
	arena_ptr<TransformProcess> MakeProcess(Args &&...args) {
		return arena_ptr<TransformProcess>(allocator.Make<PROCESS>(std::forward<Args>(args)...));
	}

	void Clear();
	void ClearParameters();
	static void ParamTypeCheck(PreparedParamType last_type, PreparedParamType new_type);
	void SetParam(const Identifier &name, idx_t index, PreparedParamType type);
	bool GetParam(const Identifier &name, idx_t &index, PreparedParamType type);
	void SetParamCount(idx_t new_count);
	idx_t ParamCount() const;
	void PivotEntryCheck(std::string_view type) const;
	void ExtractCTEsRecursive(CommonTableExpressionMap &cte_map);
	bool IsWindowFrameDefault(WindowBoundary start, WindowBoundary end);
	void RegisterWindowClause(const Identifier &window_name, const WindowExpression &window);
	std::unique_ptr<WindowExpression> GetWindowClause(const Identifier &window_name);
	void SetQueryLocation(ParsedExpression &expr, QueryLocation query_location);
	void SetQueryLocation(TableRef &ref, QueryLocation query_location);

private:
	arena_ptr<TransformResultValue> TransformInternal(ParseResult &parse_result);
	void SetResultLocation(ParseResult &parse_result, TransformResultValue &result);

	template <typename T>
	void SetResultLocation(T &, QueryLocation) {
	}
	void SetResultLocation(std::unique_ptr<ParsedExpression> &expr, QueryLocation location) {
		if (!expr) {
			return;
		}
		if (location.IsValid() && !expr->HasQueryLocation()) {
			SetQueryLocation(*expr, location);
		}
	}
	void SetResultLocation(std::unique_ptr<TableRef> &ref, QueryLocation location) {
		if (!ref) {
			return;
		}
		if (location.IsValid() && !ref->query_location.IsValid()) {
			SetQueryLocation(*ref, location);
		}
	}

public:
	ArenaAllocator &allocator;
	TokenIterator &token_iterator;
	identifier_map_t<idx_t> named_parameter_map;
	idx_t prepared_statement_parameter_index = 0;

	std::deque<identifier_map_t<NamedWindow>> window_clauses;

	std::string pivot_on_data;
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

	void AddDepth(idx_t levels);
	idx_t StatementHeight() const {
		return statement_height;
	}

	ParserOptions options;
	const CompiledGrammar &grammar;

private:
#ifdef D_ASSERT_IS_ENABLED
	void VerifyResultHeight(const ParseResult &parse_result, TransformResultValue &result, idx_t height);
#endif

private:
	optional_ptr<TransformStackFrame> running_frame;
	idx_t statement_height = 0;

	friend class GeneratedTransformProcess;
	friend class TransformStack;
};

inline void GeneratedTransformProcess::ReserveChildSlots(idx_t count) {
	if (count == child_results.count && count <= pending_capacity) {
		return;
	}
	if (child_results.count != 0 || pending_count != 0) {
		ResizeChildSlots(count);
		return;
	}
	auto data =
	    transformer.allocator.AllocateAligned(count * (sizeof(arena_ptr<TransformResultValue>) + sizeof(PendingChild)));
	auto slots = reinterpret_cast<arena_ptr<TransformResultValue> *>(data);
	for (idx_t i = 0; i < count; i++) {
		new (slots + i) arena_ptr<TransformResultValue>();
	}
	child_results.slots = slots;
	child_results.count = count;
	pending_children = reinterpret_cast<PendingChild *>(data + count * sizeof(arena_ptr<TransformResultValue>));
	pending_capacity = count;
}

template <typename T>
inline std::unique_ptr<TypedTransformResult<T>> TryBridgeTransformResultValue(TransformResultValue &base_result) {
	return nullptr;
}

//! Transparent bridging between string-typed and Identifier-typed transform results.
template <>
inline std::unique_ptr<TypedTransformResult<std::string>>
TryBridgeTransformResultValue<std::string>(TransformResultValue &base_result) {
	if (auto *ident = TryGetTransformResult<Identifier>(base_result)) {
		return std::make_unique<TypedTransformResult<std::string>>(ident->GetIdentifierName());
	}
	return nullptr;
}

template <>
inline std::unique_ptr<TypedTransformResult<Identifier>>
TryBridgeTransformResultValue<Identifier>(TransformResultValue &base_result) {
	if (auto *str = TryGetTransformResult<std::string>(base_result)) {
		return std::make_unique<TypedTransformResult<Identifier>>(Identifier(*str));
	}
	return nullptr;
}

template <>
inline std::unique_ptr<TypedTransformResult<std::vector<std::string>>>
TryBridgeTransformResultValue<std::vector<std::string>>(TransformResultValue &base_result) {
	if (auto *idents = TryGetTransformResult<std::vector<Identifier>>(base_result)) {
		return std::make_unique<TypedTransformResult<std::vector<std::string>>>(IdentifiersToStrings(*idents));
	}
	return nullptr;
}

template <>
inline std::unique_ptr<TypedTransformResult<std::vector<Identifier>>>
TryBridgeTransformResultValue<std::vector<Identifier>>(TransformResultValue &base_result) {
	if (auto *strs = TryGetTransformResult<std::vector<std::string>>(base_result)) {
		return std::make_unique<TypedTransformResult<std::vector<Identifier>>>(StringsToIdentifiers(*strs));
	}
	return nullptr;
}

class PEGTransformerFactory {
public:
	static void RegisterDefaultTransforms(ParsedGrammar &grammar);

	//! Match a single TopLevelStatement from `tokens` starting at `token_cursor` and transform it
	//! into a SQLStatement. Returns nullptr if the matched TLS was separator-only (no statement).
	//! Throws on syntax error. `token_cursor` is in/out: it's the token index where matching
	//! starts, and on return holds the token index immediately past the last consumed token.
	static std::unique_ptr<SQLStatement> TransformTopLevelStatement(TokenIterator &token_iterator, ParserOptions &options,
	                                                           const CompiledGrammar &grammar,
	                                                           ParseResultAllocator &parse_result_allocator,
	                                                           idx_t &height);
	static ParseResult &ExtractResultFromParens(ParseResult &parse_result);
	static std::vector<std::reference_wrapper<ParseResult>> ExtractParseResultsFromList(ParseResult &parse_result);
	static bool ExpressionIsEmptyStar(const ParsedExpression &expr);
	static LogicalType GetIntervalTargetType(DatePartSpecifier date_part);

	[[noreturn]] static void ThrowRedundantOptions();
	static void RequireName(std::string_view name);
	static std::string KeywordsOf(ParseResult &parse_result);
	static ObjectType ObjectTypeOf(ParseResult &parse_result);
	static std::string_view AliasedSetting(ParseResult &alias);
	static QualifiedName JoinParts(const std::optional<Identifier> &place, std::span<const Identifier> schemas,
	                               const Identifier &name);
	static std::string ConstantText(const ParsedExpression &expression);
	static int64_t IntegerOf(const ParsedExpression &expression);
	static sdb::catalog::Options ValuesOf(const ParsedOptions &options);
	static ObjectName NameOf(ObjectType type, const QualifiedName &name);
	static AlterTarget TargetOf(ObjectType type, const std::optional<bool> &if_exists, const QualifiedName &name);
	static std::unique_ptr<AlterInfo> DomainChange(AlterDomainInfo::Action action);
	static void CheckConflict(std::string_view conflict, const Identifier &table);
	static LogicalType WithCollation(const LogicalType &type, std::string_view collation);
	static std::vector<ParsedSortKey> SortKeysOf(std::vector<OrderByNode> orders);
	static FunctionClause Merge(std::vector<FunctionClause> clauses);
	static void Merge(SequenceOptions &merged, const SequenceOptions &added);

	static void AddGroupByExpression(std::unique_ptr<ParsedExpression> expression, GroupingExpressionMap &map,
	                                 GroupByNode &result, std::vector<ProjectionIndex> &result_set);
	static std::vector<GroupingSet> GroupByExpressionUnfolding(GroupByExpressionInfo &group_by_expr,
	                                                      GroupingExpressionMap &map, GroupByNode &result);
	static std::unique_ptr<ResultModifier> VerifyLimitOffset(LimitPercentResult &limit, LimitPercentResult &offset);
	static std::unique_ptr<QueryNode> ToRecursiveCTE(std::unique_ptr<QueryNode> node, const Identifier &name,
	                                            const std::vector<Identifier> &aliases,
	                                            std::span<const std::unique_ptr<ParsedExpression>> key_targets);
	static void RemoveOrderQualificationRecursive(std::unique_ptr<ParsedExpression> &root_expr);
	static bool TransformPivotInList(std::unique_ptr<ParsedExpression> &expr, PivotColumnEntry &entry);

	static void InitializePivotStatementTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizePivotStatementTrampoline(PEGTransformer &transformer,
	                                                                        GeneratedTransformProcess &process);
	static void InitializeUnpivotStatementTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeUnpivotStatementTrampoline(PEGTransformer &transformer,
	                                                                          GeneratedTransformProcess &process);
	static void InitializeLiteralExpressionTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeLiteralExpressionTrampoline(PEGTransformer &transformer,
	                                                                           GeneratedTransformProcess &process);
	static void InitializePrefixExpressionTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizePrefixExpressionTrampoline(PEGTransformer &transformer,
	                                                                          GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizePrefixedCustomExpressionTrampoline(PEGTransformer &transformer,
	                                                                                  GeneratedTransformProcess &process);
	static void InitializeOverClauseTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeOverClauseTrampoline(PEGTransformer &transformer,
	                                                                    GeneratedTransformProcess &process);
	static void InitializeSelectStatementInternalTrampoline(PEGTransformer &transformer,
	                                                        GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue>
	FinalizeSelectStatementInternalTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static void InitializeSimpleSelectTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeSimpleSelectTrampoline(PEGTransformer &transformer,
	                                                                      GeneratedTransformProcess &process);
	static void InitializeTableRefTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeTableRefTrampoline(PEGTransformer &transformer,
	                                                                  GeneratedTransformProcess &process);
	static void InitializeWithClauseTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeWithClauseTrampoline(PEGTransformer &transformer,
	                                                                    GeneratedTransformProcess &process);
	static void InitializeWindowDefinitionTrampoline(PEGTransformer &transformer, GeneratedTransformProcess &process);
	static arena_ptr<TransformResultValue> FinalizeWindowDefinitionTrampoline(PEGTransformer &transformer,
	                                                                          GeneratedTransformProcess &process);

#include "iresearch/parser/peg/transformer/peg_transformer_trampolines.gen.inc"

	PEGTransformerFactory(const PEGTransformerFactory &) = delete;

	static std::span<const std::pair<std::string_view, const TransformFrameOps *>> GeneratedTransformFrameOps();

	static std::string TransformIdentifierOrKeyword(PEGTransformer &transformer, ParseResult &parse_result);

private:
	explicit PEGTransformerFactory(ParsedGrammar &grammar_p);
	ParsedGrammar &grammar;
};

} // namespace duckdb
