#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/ascii.h>
#include <fast_float/fast_float.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/parser/expression_depth_check.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "utf8proc_wrapper.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string_view ParseResult::Name() const {
	if (rule) {
		return rule->name;
	}
	switch (type) {
	case ParseResultType::CHOICE:
		return static_cast<const ChoiceParseResult &>(*this).GetResult().Name();
	case ParseResultType::OPTIONAL: {
		auto &optional = static_cast<const OptionalParseResult &>(*this);
		return optional.HasResult() ? optional.GetResult().Name() : std::string_view();
	}
	default:
		return std::string_view();
	}
}

void ParseResult::ThrowCastError(ParseResultType target) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Failed to cast parse result of type ", ParseResultToString(target), " to type ",
	                        ParseResultToString(type), " for rule ", Name()));
}

void ParseResult::ThrowChildIndexError() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Child index out of bounds"));
}

static uint32_t ReadUnicodeEscape(std::string_view text, size_t &pos, QueryLocation location) {
	const size_t digits = text[pos] == 'u' ? 4 : 8;
	if (pos + digits >= text.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE), ERR_MSG("invalid Unicode escape"),
		                ERR_HINT("Unicode escapes must be \\uXXXX or \\UXXXXXXXX."), CURSOR_POS(location));
	}
	uint32_t code_point = 0;
	for (size_t k = 1; k <= digits; k++) {
		if (!absl::ascii_isxdigit(text[pos + k])) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE), ERR_MSG("invalid Unicode escape"),
			                ERR_HINT("Unicode escapes must be \\uXXXX or \\UXXXXXXXX."), CURSOR_POS(location));
		}
		code_point = (code_point << 4) | StringUtil::GetHexValue(text[pos + k]);
	}
	pos += digits;
	return code_point;
}

static void AppendUnicodeEscape(std::string_view text, size_t &pos, std::string &out, QueryLocation location) {
	auto code_point = ReadUnicodeEscape(text, pos, location);
	if (code_point >= 0xD800 && code_point <= 0xDBFF) {
		if (pos + 2 >= text.size() || text[pos + 1] != '\\' || (text[pos + 2] != 'u' && text[pos + 2] != 'U')) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("invalid Unicode surrogate pair"),
			                CURSOR_POS(location));
		}
		pos += 2;
		const auto low = ReadUnicodeEscape(text, pos, location);
		if (low < 0xDC00 || low > 0xDFFF) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("invalid Unicode surrogate pair"),
			                CURSOR_POS(location));
		}
		code_point = 0x10000 + ((code_point - 0xD800) << 10) + (low - 0xDC00);
	} else if (code_point >= 0xDC00 && code_point <= 0xDFFF) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("invalid Unicode surrogate pair"),
		                CURSOR_POS(location));
	}
	if (code_point == 0 || code_point > 0x10FFFF) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("invalid Unicode escape value"), CURSOR_POS(location));
	}
	char utf8[4];
	int size = 0;
	Utf8Proc::CodepointToUtf8(static_cast<int>(code_point), size, utf8);
	out.append(utf8, static_cast<size_t>(size));
}

std::unique_ptr<ParsedExpression> StringLiteralParseResult::ToExpression() {
	switch (string_type) {
	case SpecialStringCharacter::STANDARD:
		return ConstantExpression::String(std::string(result));
	case SpecialStringCharacter::NATIONAL_STRING:
		return std::make_unique<CastExpression>(LogicalType::VARCHAR, ConstantExpression::String(std::string(result)));
	case SpecialStringCharacter::HEXADECIMAL_STRING:
		// result contains raw hex digits (e.g. "FF" for X'FF')
		return ConstantExpression::Hex(std::string(result), location);
	case SpecialStringCharacter::BIT_STRING:
		return ConstantExpression::Bit(std::string(result), location);
	case SpecialStringCharacter::ESCAPE_STRING:
		std::string escaped_result;
		escaped_result.reserve(result.size());

		for (size_t i = 0; i < result.size(); ++i) {
			if (result[i] == '\\' && i + 1 < result.size()) {
				i++;
				switch (result[i]) {
				case 'b':
					escaped_result += '\b';
					break;
				case 'f':
					escaped_result += '\f';
					break;
				case '0':
				case '1':
				case '2':
				case '3':
				case '4':
				case '5':
				case '6':
				case '7': {
					size_t oct_start = i;
					size_t oct_end = oct_start + 1;
					while (oct_end < result.size() && oct_end - oct_start < 3 && result[oct_end] >= '0' &&
					       result[oct_end] <= '7') {
						oct_end++;
					}
					uint32_t code_unit = 0;
					[[maybe_unused]] const auto parsed =
					    fast_float::from_chars(result.data() + oct_start, result.data() + oct_end, code_unit, 8);
					D_ASSERT(parsed.ec == std::errc() && parsed.ptr == result.data() + oct_end);
					escaped_result += static_cast<char>(code_unit);
					i = oct_end - 1;
					break;
				}
				case 'x': {
					size_t hex_start = i + 1;
					size_t hex_end = hex_start;
					while (hex_end < result.size() && hex_end - hex_start < 2 &&
					       absl::ascii_isxdigit(result[hex_end])) {
						hex_end++;
					}
					if (hex_end > hex_start) {
						uint32_t code_unit = 0;
						[[maybe_unused]] const auto parsed =
						    fast_float::from_chars(result.data() + hex_start, result.data() + hex_end, code_unit, 16);
						D_ASSERT(parsed.ec == std::errc() && parsed.ptr == result.data() + hex_end);
						escaped_result += static_cast<char>(code_unit);
						i = hex_end - 1;
					} else {
						escaped_result += 'x';
					}
					break;
				}
				case 'u':
				case 'U':
					AppendUnicodeEscape(result, i, escaped_result, location);
					break;
				case 'n':
					escaped_result += '\n';
					break;
				case 't':
					escaped_result += '\t';
					break;
				case 'r':
					escaped_result += '\r';
					break;
				case '\\':
					escaped_result += '\\';
					break;
				case '\'':
					escaped_result += '\'';
					break;
				default:
					escaped_result += result[i];
					break;
				}
			} else {
				escaped_result += result[i];
			}
		}
		if (escaped_result.find('\0') != std::string::npos) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
			                ERR_MSG("Null character not permitted in escape string literal"), CURSOR_POS(location));
		}
		UnicodeInvalidReason reason;
		size_t pos;
		auto utf_validity = Utf8Proc::Analyze(escaped_result.c_str(), escaped_result.size(), &reason, &pos);
		if (utf_validity == UnicodeType::INVALID) {
			const char *reason_str =
			    reason == UnicodeInvalidReason::BYTE_MISMATCH ? "byte mismatch" : "invalid unicode codepoint";
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
			                ERR_MSG("Invalid UTF-8 in escape string literal at byte offset ", pos, ": ", reason_str),
			                CURSOR_POS(location));
		}
		return ConstantExpression::String(std::move(escaped_result));
	}
	return ConstantExpression::String(std::string(result));
}

void ParseResult::ThrowEmptyOptionalError() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("OptionalParseResult is null"));
}

TransformStep TransformStep::Child(TransformInput input) {
	return TransformStep(input, nullptr);
}

TransformStep TransformStep::Complete(arena_ptr<TransformResultValue> result) {
	D_ASSERT(result);
	return TransformStep(std::nullopt, std::move(result));
}

std::optional<TransformInput> TransformStep::GetChild() {
	return child;
}

arena_ptr<TransformResultValue> TransformStep::TakeResult() {
	D_ASSERT(!child);
	D_ASSERT(result);
	return std::move(result);
}

GeneratedTransformProcess::GeneratedTransformProcess(PEGTransformer &transformer_p, TransformInput input,
                                                     const TransformFrameOps &info_p)
    : parse_result(input.parse_result), info(info_p), transformer(transformer_p) {
	if (!info.initialize || !info.finalize) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Incomplete transformer process for rule '", info.name, "'"));
	}
	info.initialize(transformer, *this);
}

GeneratedTransformProcess::~GeneratedTransformProcess() {
	for (idx_t i = 0; i < child_results.count; i++) {
		std::destroy_at(child_results.slots + i);
	}
}

void GeneratedTransformProcess::ResizeChildSlots(idx_t count) {
	auto data =
	    transformer.allocator.AllocateAligned(count * (sizeof(arena_ptr<TransformResultValue>) + sizeof(PendingChild)));
	auto slots = reinterpret_cast<arena_ptr<TransformResultValue> *>(data);
	auto pending = reinterpret_cast<PendingChild *>(data + count * sizeof(arena_ptr<TransformResultValue>));
	for (idx_t i = 0; i < count; i++) {
		if (i < child_results.count) {
			new (slots + i) arena_ptr<TransformResultValue>(std::move(child_results.slots[i]));
		} else {
			new (slots + i) arena_ptr<TransformResultValue>();
		}
	}
	for (idx_t i = 0; i < child_results.count; i++) {
		std::destroy_at(child_results.slots + i);
	}
	for (idx_t i = 0; i < pending_count; i++) {
		new (pending + i) PendingChild(pending_children[i]);
	}
	child_results.slots = slots;
	child_results.count = count;
	pending_children = pending;
	pending_capacity = count;
}

void GeneratedTransformProcess::ThrowMissingResult(idx_t slot) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Missing transformer result for slot ", slot, " in rule '", info.name, "'"));
}

void GeneratedTransformProcess::ThrowUnexpectedResult(idx_t slot) const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Unexpected transformer result type for slot ", slot, " in rule '", info.name, "'"));
}

void GeneratedTransformProcess::SetChildResult(idx_t slot, arena_ptr<TransformResultValue> result) {
	if (slot >= child_results.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Invalid transformer result slot ", slot, " for rule '", info.name, "'"));
	}
	if (!result) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot set nullptr transformer result for slot ", slot, " in rule '", info.name, "'"));
	}
	if (child_results[slot]) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Duplicate transformer result for slot ", slot, " in rule '", info.name, "'"));
	}
	child_results[slot] = std::move(result);
}

void GeneratedTransformProcess::PushChild(TransformInput input, idx_t slot) {
	if (slot >= child_results.size() || pending_count >= pending_capacity) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Invalid transformer child slot ", slot, " for rule '", info.name, "'"));
	}
	new (pending_children + pending_count++) PendingChild {input.rule, slot, input.parse_result};
}

TransformStep GeneratedTransformProcess::NextStep() {
	if (pending_count > 0) {
		auto &child = pending_children[--pending_count];
		child_result_slot = child.slot;
		TransformInput input(child.parse_result.get());
		input.rule = child.rule;
		return TransformStep::Child(input);
	}
	auto result = info.finalize(transformer, *this);
	if (result) {
		completed = true;
		return TransformStep::Complete(std::move(result));
	}
	if (pending_count == 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Transformer process for rule '", info.name,
		                        "' returned nullptr without requesting a child"));
	}
	return NextStep();
}

arena_ptr<TransformProcess> CompiledGrammarRule::StartTransform(PEGTransformer &transformer,
                                                                ParseResult &parse_result) const {
	if (!transform_process) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No transform process found for rule '", parse_result.Name(), "'"));
	}
	auto result = transform_process(transformer, parse_result);
	if (!result) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Transform process factory for rule '", parse_result.Name(), "' returned a nullptr"));
	}
	return result;
}

TransformStep GeneratedTransformProcess::Resume(arena_ptr<TransformResultValue> child_result) {
	D_ASSERT(!completed);
	D_ASSERT(child_result_slot.IsValid() == bool(child_result));
	if (child_result) {
		SetChildResult(child_result_slot.GetIndex(), std::move(child_result));
		child_result_slot = optional_idx();
	}
	return NextStep();
}

TransformStackFrame::TransformStackFrame(TransformInput input)
    : rule(input.GetRule()), parse_result(input.parse_result) {
}

TransformStack::TransformStack(PEGTransformer &transformer_p)
    : transformer(transformer_p), generated_ops(PEGTransformerFactory::GeneratedTransformFrameOps()) {
}

void TransformStack::PushFrame(TransformInput input) {
	frames.emplace_back(input);
}

void TransformStack::InitializeFrame(TransformStackFrame &frame) {
	if (!frame.rule) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("No registered data exists for rule '", frame.parse_result.Name(), "'"));
	}
	frame.process = frame.rule->StartTransform(transformer, frame.parse_result);
}

arena_ptr<TransformResultValue> TransformStack::ExecuteFrame(TransformStackFrame &frame) {
	transformer.running_frame = frame;
	if (!frame.process) {
		InitializeFrame(frame);
	}
	D_ASSERT(frame.process);
	auto step = frame.process->Resume(std::move(frame.child_result));
	auto child = step.GetChild();
	if (!child) {
		return step.TakeResult();
	}
	PushFrame(*child);
	return nullptr;
}

arena_ptr<TransformResultValue>
TransformStack::FinishFrame(TransformStackFrame &frame, arena_ptr<TransformResultValue> result, idx_t &result_height) {
	result_height = frame.height + 1;
#ifdef D_ASSERT_IS_ENABLED
	transformer.VerifyResultHeight(frame.parse_result, *result, result_height);
#endif
	transformer.SetResultLocation(frame.parse_result, *result);
	return result;
}

template <class PROCESS>
arena_ptr<TransformResultValue> TransformStack::RunProcess(PROCESS &process, TransformStackFrame &frame, idx_t depth) {
	arena_ptr<TransformResultValue> child_result;
	while (true) {
		transformer.running_frame = frame;
		auto step = process.Resume(std::move(child_result));
		auto child = step.GetChild();
		if (!child) {
			return step.TakeResult();
		}
		idx_t child_height;
		child_result = ExecuteRecursive(*child, depth + 1, child_height);
		frame.height = MaxValue(frame.height, child_height);
	}
}

arena_ptr<TransformResultValue> TransformStack::RunProcess(GeneratedTransformProcess &process,
                                                           TransformStackFrame &frame, idx_t depth) {
	while (true) {
		while (process.HasPendingChild()) {
			idx_t slot;
			auto child = process.PopPendingChild(slot);
			idx_t child_height;
			auto child_result = ExecuteRecursive(child, depth + 1, child_height);
			frame.height = MaxValue(frame.height, child_height);
			process.SetChildResult(slot, std::move(child_result));
		}
		transformer.running_frame = frame;
		auto result = process.Finalize();
		if (result) {
			return result;
		}
		if (!process.HasPendingChild()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Transformer process for rule '", process.info.name,
			                        "' returned nullptr without requesting a child"));
		}
	}
}

arena_ptr<TransformResultValue> TransformStack::ExecuteRecursive(TransformInput input, idx_t depth,
                                                                 idx_t &result_height) {
	if (depth >= MAX_RECURSION_DEPTH) {
		return ExecuteFrames(input, result_height);
	}
	TransformStackFrame frame(input);
	if (!frame.rule) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("No registered data exists for rule '", frame.parse_result.Name(), "'"));
	}
	transformer.running_frame = frame;
	arena_ptr<TransformResultValue> result;
	auto generated_transform = frame.rule->generated_transform;
	if (generated_transform.IsValid()) {
		GeneratedTransformProcess process(transformer, TransformInput {frame.parse_result},
		                                  *generated_ops[generated_transform.GetIndex()].second);
		result = RunProcess(process, frame, depth);
	} else {
		auto process = frame.rule->StartTransform(transformer, frame.parse_result);
		result = RunProcess(*process, frame, depth);
	}
	return FinishFrame(frame, std::move(result), result_height);
}

arena_ptr<TransformResultValue> TransformStack::ExecuteFrames(TransformInput input, idx_t &result_height) {
	D_ASSERT(frames.empty());
	if (frames.capacity() == 0) {
		frames.reserve(INITIAL_FRAME_CAPACITY);
	}
	PushFrame(input);
	while (!frames.empty()) {
		auto &frame = frames.back();
		auto result = ExecuteFrame(frame);
		if (!result) {
			continue;
		}
		idx_t frame_height;
		result = FinishFrame(frame, std::move(result), frame_height);
		frames.pop_back();
		if (frames.empty()) {
			result_height = frame_height;
			return result;
		}
		auto &parent = frames.back();
		D_ASSERT(!parent.child_result);
		parent.child_result = std::move(result);
		parent.height = MaxValue(parent.height, frame_height);
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Transformer stack completed without a result"));
}

arena_ptr<TransformResultValue> TransformStack::Execute(TransformInput input) {
	D_ASSERT(frames.empty());
	return ExecuteRecursive(input, 0, height);
}

#ifdef DEBUG
#endif

arena_ptr<TransformResultValue> PEGTransformer::TransformInternal(ParseResult &parse_result) {
	auto rule = parse_result.GetRule();
	if (!rule) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("No registered data exists for rule '", parse_result.Name(), "'"));
	}
	TransformInput input {*rule, parse_result};
	auto caller = running_frame;
	TransformStack stack(*this);
	auto result = stack.Execute(input);
	running_frame = caller;
	if (caller) {
		caller->height = MaxValue(caller->height, stack.Height());
	} else {
		statement_height = MaxValue(statement_height, stack.Height());
	}
	return result;
}

PEGTransformer::PEGTransformer(ArenaAllocator &allocator, TokenIterator &token_iterator, ParserOptions &options_p,
                               const CompiledGrammar &grammar_p)
    : allocator(allocator), token_iterator(token_iterator), options(options_p), grammar(grammar_p) {
}

void PEGTransformer::AddDepth(idx_t levels) {
	running_frame->height += levels;
}

#ifdef D_ASSERT_IS_ENABLED
void PEGTransformer::VerifyResultHeight(const ParseResult &parse_result, TransformResultValue &result, idx_t height) {
	DUCKDB_DEBUG_VERIFY_GUARD();
	ExpressionDepthCheck measure;
	auto verify = [&](ParsedExpression *expr) {
		if (expr) {
			measure.Verify(*expr);
		}
	};
	if (auto expr = TryGetTransformResult<std::unique_ptr<ParsedExpression>>(result)) {
		verify(expr->get());
	} else if (auto window = TryGetTransformResult<std::unique_ptr<WindowExpression>>(result)) {
		verify(window->get());
	} else if (auto list = TryGetTransformResult<std::vector<std::unique_ptr<ParsedExpression>>>(result)) {
		for (auto &entry : *list) {
			verify(entry.get());
		}
	} else if (auto named = TryGetTransformResult<std::pair<Identifier, std::unique_ptr<ParsedExpression>>>(result)) {
		verify(named->second.get());
	} else if (auto named_string = TryGetTransformResult<std::pair<std::string, std::unique_ptr<ParsedExpression>>>(result)) {
		verify(named_string->second.get());
	} else if (auto update_set = TryGetTransformResult<UpdateSetElement>(result)) {
		verify(update_set->expression.get());
	}
	if (measure.deepest > height) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Rule ", parse_result.Name(), " built an expression ", measure.deepest,
		                        " levels deep at height ", height));
	}
}
#endif

void PEGTransformer::SetResultLocation(ParseResult &parse_result, TransformResultValue &result) {
	if (!parse_result.location.IsValid()) {
		return;
	}
	auto expression_result = TryGetTransformResult<std::unique_ptr<ParsedExpression>>(result);
	if (expression_result && *expression_result && !(*expression_result)->HasQueryLocation()) {
		SetQueryLocation(**expression_result, parse_result.GetLocation());
		return;
	}
	auto table_ref_result = TryGetTransformResult<std::unique_ptr<TableRef>>(result);
	if (table_ref_result && *table_ref_result && !(*table_ref_result)->query_location.IsValid()) {
		SetQueryLocation(**table_ref_result, parse_result.GetLocation());
	}
	auto base_table_result = TryGetTransformResult<std::unique_ptr<BaseTableRef>>(result);
	if (base_table_result && *base_table_result && !(*base_table_result)->query_location.IsValid()) {
		SetQueryLocation(**base_table_result, parse_result.GetLocation());
	}
}

void PEGTransformer::ParamTypeCheck(PreparedParamType last_type, PreparedParamType new_type) {
	// Mixing positional/auto-increment and named parameters is not supported
	if (last_type == PreparedParamType::INVALID) {
		return;
	}
	if (last_type == PreparedParamType::NAMED) {
		if (new_type != PreparedParamType::NAMED) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Mixing named and positional parameters is not supported yet"));
		}
	}
	if (last_type != PreparedParamType::NAMED) {
		if (new_type == PreparedParamType::NAMED) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Mixing named and positional parameters is not supported yet"));
		}
	}
}

bool PEGTransformer::GetParam(const Identifier &identifier, idx_t &index, PreparedParamType type) {
	ParamTypeCheck(last_param_type, type);
	auto entry = named_parameter_map.find(identifier);
	if (entry == named_parameter_map.end()) {
		return false;
	}
	index = entry->second;
	return true;
}

void PEGTransformer::SetParam(const Identifier &identifier, idx_t index, PreparedParamType type) {
	ParamTypeCheck(last_param_type, type);
	last_param_type = type;
	D_ASSERT(!named_parameter_map.count(identifier));
	named_parameter_map[identifier] = index;
}

void PEGTransformer::ClearParameters() {
	prepared_statement_parameter_index = 0;
	last_param_type = PreparedParamType::INVALID;
	named_parameter_map.clear();
	has_anonymous_parameters = false;
}

void PEGTransformer::Clear() {
	ClearParameters();
	pivot_entries.clear();
	stored_cte_map.clear();
	window_clauses.clear();
}

idx_t PEGTransformer::ParamCount() const {
	return prepared_statement_parameter_index;
}

void PEGTransformer::SetParamCount(idx_t new_count) {
	prepared_statement_parameter_index = new_count;
}

std::unique_ptr<SQLStatement> PEGTransformer::GenerateCreateEnumStmt(std::unique_ptr<CreatePivotEntry> entry) {
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateTypeInfo>();
	info->temporary = true;
	info->internal = false;
	info->SetQualifiedName(QualifiedName(Identifier(std::move(entry->enum_name))));
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;

	// generate the query that will result in the enum creation
	std::unique_ptr<QueryNode> subselect;
	if (!entry->subquery) {
		auto select_node = std::move(entry->base);
		auto columnref = entry->column->Copy();
		auto cast = std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(columnref));
		select_node->select_list.push_back(std::move(cast));

		auto is_not_null =
		    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(entry->column));
		select_node->where_clause = std::move(is_not_null);

		// order by the column
		select_node->modifiers.push_back(std::make_unique<DistinctModifier>());
		auto modifier = std::make_unique<OrderModifier>();
		modifier->orders.emplace_back(OrderType::ASCENDING, OrderByNullType::ORDER_DEFAULT,
		                              ConstantExpression::Integer(1));
		select_node->modifiers.push_back(std::move(modifier));
		subselect = std::move(select_node);
	} else {
		subselect = std::move(entry->subquery);
	}

	auto select = std::make_unique<SelectStatement>();
	select->node = std::move(subselect);
	info->query = std::move(select);
	info->type = LogicalType::INVALID;

	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformer::CreatePivotStatement(std::unique_ptr<SQLStatement> statement) {
	auto result = std::make_unique<MultiStatement>();
	for (auto &pivot : pivot_entries) {
		if (pivot->has_parameters) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("PIVOT statements with pivot elements extracted from the data cannot have "
			                        "parameters in their source.\nIn order to use parameters the PIVOT values must be "
			                        "manually specified, e.g.:\nPIVOT ... ON ",
			                        pivot->column->ToString(), " IN (val1, val2, ...)"));
		}
		auto enum_stmt = GenerateCreateEnumStmt(std::move(pivot));
		enum_stmt->query = enum_stmt->ToString();
		result->statements.push_back(std::move(enum_stmt));
	}
	result->stmt_location = statement->stmt_location;
	statement->query = statement->ToString();
	result->written_statement = result->statements.size();
	result->statements.push_back(std::move(statement));
	return std::move(result);
}

void PEGTransformer::PivotEntryCheck(const std::string &type) {
	if (!pivot_entries.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("PIVOT statements with pivot elements extracted from the data cannot be used in ", type,
		                        "s.\nIn order to use PIVOT in a ", type,
		                        " the PIVOT values must be manually specified, e.g.:\nPIVOT ... ON ",
		                        pivot_entries[0]->column->ToString(), " IN (val1, val2, ...)"));
	}
}

void PEGTransformer::ExtractCTEsRecursive(CommonTableExpressionMap &cte_map) {
	// Traverse the stack from the most recent scope back to the global scope
	// Use reverse iterator if you push new scopes to the back
	for (auto it = stored_cte_map.rbegin(); it != stored_cte_map.rend(); ++it) {
		auto &current_scope = it->get();
		for (auto &entry : current_scope.map) {
			// Check if this CTE name is already in our result map
			if (cte_map.map.find(entry.first) == cte_map.map.end()) {
				cte_map.map[entry.first] = entry.second->Copy();
			}
		}
	}
}

bool PEGTransformer::IsWindowFrameDefault(WindowBoundary start, WindowBoundary end) {
	bool start_is_default = (start == WindowBoundary::UNBOUNDED_PRECEDING);
	bool end_is_default = (end == WindowBoundary::CURRENT_ROW_RANGE);
	return start_is_default && end_is_default;
}

void PEGTransformer::RegisterWindowClause(const Identifier &window_name, QueryLocation definition_location,
                                          const WindowExpression &window) {
	if (window_clauses.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("WINDOW clause registered outside of a SELECT"));
	}
	auto &current_windows = window_clauses.back();
	if (current_windows.find(window_name) != current_windows.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                ERR_MSG("window ", SQLQuotedIdentifier::ToString(window_name), " is already defined"),
		                CURSOR_POS(definition_location));
	}
	D_ASSERT(running_frame);
	current_windows[window_name] = {irs::utils::downCast<WindowExpression>(window.Copy()),
	                                running_frame->height};
}

std::unique_ptr<WindowExpression> PEGTransformer::GetWindowClause(const Identifier &window_name) {
	if (window_clauses.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("window ", SQLQuotedIdentifier::ToString(window_name), " does not exist"));
	}
	auto &current_windows = window_clauses.back();
	auto it = current_windows.find(window_name);
	if (it == current_windows.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("window ", SQLQuotedIdentifier::ToString(window_name), " does not exist"));
	}
	if (running_frame) {
		running_frame->height = MaxValue(running_frame->height, it->second.height);
	}
	return irs::utils::downCast<WindowExpression>(it->second.window->Copy());
}

void PEGTransformer::SetQueryLocation(ParsedExpression &expr, QueryLocation query_location) {
	expr.SetQueryLocation(query_location);
}

void PEGTransformer::SetQueryLocation(TableRef &ref, QueryLocation query_location) {
	ref.query_location = query_location;
}

} // namespace duckdb
