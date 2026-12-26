#pragma once

namespace duckdb {

class ParseResult;
class PEGTransformer;

template <typename T>
using rule_transform_function_t = T (*)(PEGTransformer &transformer, ParseResult &parse_result);

template <typename T>
inline constexpr char RESULT_TYPE_ID = 0;

class RuleTransform {
public:
	RuleTransform() = default;

	template <typename T>
	static RuleTransform Create(rule_transform_function_t<T> function) {
		RuleTransform transform;
		transform.result_type = &RESULT_TYPE_ID<T>;
		transform.function = reinterpret_cast<void (*)()>(function);
		return transform;
	}

	explicit operator bool() const {
		return function;
	}

	template <typename T>
	bool Returns() const {
		return result_type == &RESULT_TYPE_ID<T>;
	}

	template <typename T>
	T Run(PEGTransformer &transformer, ParseResult &parse_result) const {
		return reinterpret_cast<rule_transform_function_t<T>>(function)(transformer, parse_result);
	}

private:
	const char *result_type = nullptr;
	void (*function)() = nullptr;
};

} // namespace duckdb
