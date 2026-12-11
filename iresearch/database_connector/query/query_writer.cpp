#include "iresearch/database_connector/query/query_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <cstdint>

#include "iresearch/common/types/blob.hpp"

namespace dbconnector {
namespace query {

QueryWriter::Config QueryWriter::CreateConfig(char quote, QuoteEscapeStyle escape_style,
                                              std::string_view blob_literal_prefix,
                                              std::string_view blob_literal_suffix, Dialect dialect) {
	Config res;
	res.quote = quote;
	res.escape_style = escape_style;
	res.blob_literal_prefix = blob_literal_prefix;
	res.blob_literal_suffix = blob_literal_suffix;
	res.dialect = dialect;
	return res;
}

void QueryWriter::AppendQuotedAndEscaped(std::string &out, const QueryWriter::Config &config, std::string_view text) {
	out.push_back(config.quote);
	for (auto c : text) {
		if (c == config.quote) {
			switch (config.escape_style) {
			case QuoteEscapeStyle::BACKSLASH:
				out.push_back('\\');
				break;
			case QuoteEscapeStyle::DOUBLE_QUOTE:
				out.push_back(config.quote);
				break;
			default:
				throw QueryWriterException(absl::StrCat("Invalid unsupported escape style specified: ",
				                                        static_cast<int>(config.escape_style)));
			}
			out.push_back(config.quote);
		} else if (c == '\\' && config.escape_style == QuoteEscapeStyle::BACKSLASH) {
			out.push_back('\\');
			out.push_back('\\');
		} else {
			out.push_back(c);
		}
	}
	out.push_back(config.quote);
}

std::string QueryWriter::WriteQuotedAndEscaped(const QueryWriter::Config &config, std::string_view text) {
	std::string result;
	result.reserve(text.length() + 2);
	AppendQuotedAndEscaped(result, config, text);
	return result;
}

std::string QueryWriter::EncodeBlob(const QueryWriter::Config &config, std::string_view val) {
	const auto &prefix = config.blob_literal_prefix;
	const auto &suffix = config.blob_literal_suffix;
	std::string result;
	result.resize_and_overwrite(prefix.size() + val.size() * 2 + suffix.size(), [&](char *out, size_t size) {
		out = absl::c_copy(prefix, out);
		for (const auto c : val) {
			const auto byte_val = static_cast<uint8_t>(c);
			*out++ = duckdb::Blob::HEX_TABLE[byte_val >> 4];
			*out++ = duckdb::Blob::HEX_TABLE[byte_val & 0x0F];
		}
		absl::c_copy(suffix, out);
		return size;
	});
	return result;
}

std::string QueryWriter::WriteConstant(const QueryWriter::Config &config, const duckdb::Value &val) {
	using namespace duckdb;

	// Every typed branch below assumes a non-NULL payload (StringValue::Get
	// throws InternalException on NULL; ToString renders the word NULL inside
	// a typed cast).
	if (val.IsNull()) {
		return "NULL";
	}
	// ClickHouse parses a bare literal wider than (U)Int64 as Float64, losing
	// precision; render (U)HugeInt and Decimal via exact typed casts instead.
	if (config.dialect == Dialect::ClickHouse) {
		switch (val.type().id()) {
		case LogicalTypeId::HUGEINT:
			return absl::StrCat("toInt128('", val.ToString(), "')");
		case LogicalTypeId::UHUGEINT:
			return absl::StrCat("toUInt128('", val.ToString(), "')");
		case LogicalTypeId::DECIMAL:
			return absl::StrCat("toDecimal128('", val.ToString(), "', ", DecimalType::GetScale(val.type()), ")");
		default:
			break;
		}
	}
	if (val.type().id() == LogicalTypeId::DOUBLE) {
		// ERROR:  type "double" does not exist - 'nan'::DOUBLE
		auto dval = DoubleValue::Get(val);
		if (std::isnan(dval)) {
			return "'nan'::DOUBLE PRECISION";
		}
		if (std::isinf(dval)) {
			return dval < 0 ? "'-inf'::DOUBLE PRECISION" : "'inf'::DOUBLE PRECISION";
		}
		if (dval == 0 && std::signbit(dval)) {
			return "'-0'::DOUBLE PRECISION";
		}
		// pass through
	}
	if (val.type().id() == LogicalTypeId::FLOAT) {
		return absl::StrCat("'", val.ToString(), "'::REAL");
	}
	if (val.type().IsNumeric() || val.type().id() == LogicalTypeId::BOOLEAN) {
		return val.ToSQLString();
	}
	if (val.type().id() == LogicalTypeId::BLOB) {
		return EncodeBlob(config, StringValue::Get(val));
	}
	// TIMESTAMP_TZ deliberately falls through to the VARCHAR cast below: it
	// renders WITH the UTC offset ('... 12:00:00+00'), which the remote parses
	// as the correct instant regardless of its session time zone. Casting to
	// naive TIMESTAMP first (the old behaviour) dropped the offset, so a
	// non-UTC remote session re-interpreted the wall time in its own zone --
	// silently shifted comparisons.
	// A plain string constant: quote + escape per the config's escape_style so the
	// literal is valid in the target dialect (ClickHouse treats backslash as an
	// escape inside '...', so its BACKSLASH style escapes both ' and \; postgres'
	// DOUBLE_QUOTE style doubles ' and leaves \ literal -- matching ToSQLString).
	if (val.type().id() == LogicalTypeId::VARCHAR) {
		return WriteQuotedAndEscaped(config, StringValue::Get(val));
	}
	return val.DefaultCastAs(LogicalType::VARCHAR).ToSQLString();
}

} // namespace query
} // namespace dbconnector
