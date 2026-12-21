#include "iresearch/formats/value_parsers.hpp"

namespace duckdb {

bool HasValueParser(const LogicalType &type) {
	static const StrpTimeFormat NO_FORMAT;
	const ValueParseContext context {&NO_FORMAT, &NO_FORMAT, nullptr, '.'};
	return VisitValueParser<TextForm::DuckDB>(
	    type, context, [](auto, auto) { return true; }, [] { return false; });
}

bool ParsesTextDirectly(const LogicalType &type, char thousands_separator, bool zone_names) {
	if (thousands_separator != '\0' && type.IsNumeric()) {
		return false;
	}
	if (zone_names && type.id() == LogicalTypeId::TIMESTAMP_TZ) {
		return false;
	}
	return HasValueParser(type);
}

bool ValueParses(const LogicalType &type, const char *value, idx_t size, const ValueParseContext &context) {
	return WithValueParser<TextForm::DuckDBStrict>(type, context, [&](auto parsed, auto parse) {
		typename decltype(parsed)::type out;
		return parse(value, size, out);
	});
}

} // namespace duckdb
