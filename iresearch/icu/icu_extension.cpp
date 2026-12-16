#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/time_zone_names.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/parser/parsed_data/create_collation_info.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/icu/icu-current.hpp"
#include "iresearch/icu/icu-dateadd.hpp"
#include "iresearch/icu/icu-datepart.hpp"
#include "iresearch/icu/icu-datesub.hpp"
#include "iresearch/icu/icu-datetrunc.hpp"
#include "iresearch/icu/icu-list-range.hpp"
#include "iresearch/icu/icu-makedate.hpp"
#include "iresearch/icu/icu-strptime.hpp"
#include "iresearch/icu/icu-table-range.hpp"
#include "iresearch/icu/icu-timebucket.hpp"
#include "iresearch/icu/icu-timezone.hpp"
#include "iresearch/icu/icu-zone-transitions.hpp"
#include "iresearch/optimizer/rule/monotone_predicate.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/icu/icu-helpers.hpp"
#include "iresearch/icu/collation/collation_collator.hpp"
#include "iresearch/icu/datetime/calendar.hpp"
#include "iresearch/icu/datetime/timezone.hpp"
#include "iresearch/main/builtin_extensions.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cassert>

namespace duckdb {

//! The collation settings of the tagged collations that are registered by the extension
static collation::CollationSettings SettingsFromTag(const std::string &tag) {
	collation::CollationSettings settings;
	// "und-u-ks-level1-kc-true": compare at the primary level, but keep case differences
	if (tag == "und-u-ks-level1-kc-true") {
		settings.strength = collation::CollationStrength::PRIMARY;
		settings.case_level = true;
		return settings;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("Unknown collation tag ", tag));
}

struct IcuBindData : public FunctionData {
	collation::Collator collator;
	std::string language;
	std::string country;
	std::string tag;

	IcuBindData(std::string language_p, std::string country_p)
	    : collator(country_p.empty() ? language_p : absl::StrCat(language_p, "_", country_p)),
	      language(std::move(language_p)),
	      country(std::move(country_p)) {
	}

	explicit IcuBindData(std::string tag_p) : collator(SettingsFromTag(tag_p)), tag(std::move(tag_p)) {
	}

	static std::unique_ptr<FunctionData> CreateInstance(const std::string &language, const std::string &country,
	                                                       const std::string &tag) {
		//! give priority to tagged collation
		if (!tag.empty()) {
			return std::make_unique<IcuBindData>(tag);
		} else {
			return std::make_unique<IcuBindData>(language, country);
		}
	}

	std::unique_ptr<FunctionData> Copy() const override {
		return CreateInstance(language, country, tag);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<IcuBindData>();
		return language == other.language && country == other.country && tag == other.tag;
	}

	static void Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
	                      const BoundScalarFunction &function) {
		auto &bind_data = bind_data_p->Cast<IcuBindData>();
		serializer.WriteProperty(100, "language", bind_data.language);
		serializer.WriteProperty(101, "country", bind_data.country);
		serializer.WritePropertyWithDefault<std::string>(102, "tag", bind_data.tag);
	}

	static std::unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundScalarFunction &function) {
		std::string language;
		std::string country;
		std::string tag;
		deserializer.ReadProperty(100, "language", language);
		deserializer.ReadProperty(101, "country", country);
		deserializer.ReadPropertyWithDefault<std::string>(102, "tag", tag);
		return CreateInstance(language, country, tag);
	}

	//! The prefix of the collation functions, and of the ones that are kept for backwards
	//! compatibility, which return the sort key in hexadecimal instead of as a blob
	static const std::string FUNCTION_PREFIX;
	static const std::string HEX_FUNCTION_PREFIX;

	static std::string EncodeFunctionName(const std::string &collation) {
		return FUNCTION_PREFIX + collation;
	}
	static std::string EncodeHexFunctionName(const std::string &collation) {
		return HEX_FUNCTION_PREFIX + collation;
	}
	static std::string DecodeFunctionName(const Identifier &fname) {
		auto &name = fname.GetIdentifierName();
		auto prefix = absl::StartsWith(name, HEX_FUNCTION_PREFIX) ? HEX_FUNCTION_PREFIX : FUNCTION_PREFIX;
		return name.substr(prefix.size());
	}
};

const std::string IcuBindData::FUNCTION_PREFIX = "collate_";
const std::string IcuBindData::HEX_FUNCTION_PREFIX = "icu_collate_";

//! The two hexadecimal characters of every byte value
static const uint16_t &HexDigits(uint8_t byte) {
	static const auto HEX_PAIRS = []() {
		const char digits[] = "0123456789ABCDEF";
		std::array<uint16_t, 256> pairs {};
		for (idx_t value = 0; value < 256; value++) {
			auto low = static_cast<uint16_t>(digits[value % 16]);
			auto high = static_cast<uint16_t>(digits[value / 16]);
			// the pair is stored in the order it is written to memory
			pairs[value] = static_cast<uint16_t>(high | (low << 8));
		}
		return pairs;
	}();
	return HEX_PAIRS[byte];
}

//! Keeps the buffers the collator works in alive across the chunks of a scan, so that
//! generating sort keys does not allocate
struct CollatorLocalState : public FunctionLocalState {
	collation::CollationBuffer buffer;

	static std::unique_ptr<FunctionLocalState> Init(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
		return std::make_unique<CollatorLocalState>();
	}
};

//! Writes the sort key of every string, either as a blob or in hexadecimal. The hexadecimal
//! form is only used by the functions that are kept for backwards compatibility.
template <bool HEX>
static void ICUCollateFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<IcuBindData>();
	// the collator is immutable, it is shared between the threads that run the function
	auto &collator = info.collator;

	auto &buffer = ExecuteFunctionState::GetFunctionState(state)->Cast<CollatorLocalState>().buffer;
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, [&](string_t input) {
		// create a sort key from the string, the trailing null byte is not part of the result
		collator.GetSortKey(input.GetData(), input.GetSize(), buffer);
		auto &key = buffer.key;
		auto key_size = key.size() - 1;
		if (!HEX) {
			return StringVector::AddStringOrBlob(result, const_char_ptr_cast(key.data()), key_size);
		}
		auto str_result = StringVector::EmptyString(result, key_size * 2);
		auto str_data = str_result.GetDataWriteable();
		for (idx_t i = 0; i < key_size; i++) {
			D_ASSERT(key[i] != 0);
			auto digits = HexDigits(key[i]);
			memcpy(str_data + i * 2, &digits, sizeof(digits));
		}
		str_result.Finalize();
		return str_result;
	});
}

static std::unique_ptr<FunctionData> BindLanguageCollation(std::string_view collation) {
	auto splits = StringUtil::Split(collation, "_");
	if (splits.size() == 1) {
		return std::make_unique<IcuBindData>(std::move(splits[0]), "");
	}
	if (splits.size() == 2) {
		return std::make_unique<IcuBindData>(std::move(splits[0]), std::move(splits[1]));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Expected one or two splits"));
}

static std::unique_ptr<FunctionData> ICUCollateBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();

	//! Return a tagged collator
	if (!bound_function.GetExtraInfo().empty()) {
		return std::make_unique<IcuBindData>(bound_function.GetExtraInfo());
	}

	return BindLanguageCollation(IcuBindData::DecodeFunctionName(bound_function.GetName()));
}

static std::unique_ptr<FunctionData> ICUSortKeyBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();

	auto val = input.GetNonNullConstant(1).CastAs(context, LogicalType::VARCHAR);
	//! Verify tagged collation
	if (!bound_function.GetExtraInfo().empty()) {
		return std::make_unique<IcuBindData>(bound_function.GetExtraInfo());
	}
	return BindLanguageCollation(StringValue::Get(val));
}

//! The function a collation pushes into a query, it writes the sort key as a blob
static ScalarFunction GetCollateFunction(const std::string &collation, const std::string &tag) {
	std::string fname = IcuBindData::EncodeFunctionName(collation);
	ScalarFunction result(Identifier(fname), {}, LogicalType::BLOB, ICUCollateFunction<false>, ICUCollateBind);
	result.GetSignature().AddParameter("str", LogicalType::VARCHAR);
	//! collation tag is added into the Function extra info
	result.extra_info = tag;
	result.SetInitStateCallback(CollatorLocalState::Init);
	result.SetSerializeCallback(IcuBindData::Serialize);
	result.SetDeserializeCallback(IcuBindData::Deserialize);
	return result;
}

//! The function collations used before they wrote blobs, it is kept registered so that
//! queries and plans that call it directly keep working
static ScalarFunction GetICUCollateFunction(const std::string &collation, const std::string &tag) {
	std::string fname = IcuBindData::EncodeHexFunctionName(collation);
	ScalarFunction result(Identifier(fname), {}, LogicalType::VARCHAR, ICUCollateFunction<true>, ICUCollateBind);
	result.GetSignature().AddParameter("str", LogicalType::VARCHAR);
	result.extra_info = tag;
	result.SetInitStateCallback(CollatorLocalState::Init);
	result.SetSerializeCallback(IcuBindData::Serialize);
	result.SetDeserializeCallback(IcuBindData::Deserialize);
	return result;
}

std::unique_ptr<TimeZone> GetKnownTimeZone(std::string_view tz_str) {
	return TimeZone::TryCreate(tz_str);
}

std::unique_ptr<TimeZone> GetNormalizedTimeZone(std::string_view tz_str, std::string *resolved) {
	auto tz = GetKnownTimeZone(tz_str);
	if (tz) {
		return tz;
	}

	if (!tz_str.empty() && (tz_str[0] == '+' || tz_str[0] == '-')) {
		auto mapped = absl::StrCat(tz_str[0] == '+' ? "GMT-" : "GMT+", tz_str.substr(1));
		tz = GetKnownTimeZone(mapped);
		if (tz) {
			if (resolved) {
				*resolved = std::move(mapped);
			}
			return tz;
		}
	}

	//	Map UTC±NN00 to Etc/UTC±N
	do {
		if (tz_str.size() <= 4) {
			break;
		}
		if (tz_str.compare(0, 3, "UTC")) {
			break;
		}

		idx_t pos = 3;
		const auto utc = tz_str[pos++];
		// Invert the sign (UTC and Etc use opposite sign conventions)
		// https://en.wikipedia.org/wiki/Tz_database#Area
		auto sign = utc;
		if (utc == '+') {
			sign = '-';
		} else if (utc == '-') {
			sign = '+';
		} else {
			break;
		}

		auto remainder = tz_str.substr(pos);
		if (!absl::c_all_of(remainder, [](char ch) { return ch == ':' || absl::ascii_isdigit(ch); })) {
			break;
		}

		// Step 1: Strip leading zeros
		remainder.remove_prefix(std::min(remainder.find_first_not_of('0'), remainder.size()));

		// Step 2: Parse hours based on whether colon is present
		std::string_view hours_str;
		auto colon_idx = remainder.find(':');
		if (colon_idx != std::string_view::npos) {
			// Has colon: split by colon, part before colon is hours
			hours_str = remainder.substr(0, colon_idx);
		} else if (remainder.size() <= 2) {
			// 1-2 digits: entire string is hours
			hours_str = remainder;
		} else {
			// No colon, 3+ digits: HHMM format, last 2 are minutes, rest are hours
			hours_str = remainder.substr(0, remainder.size() - 2);
		}

		// Build the mapped timezone string
		auto mapped = absl::StrCat("Etc/GMT", hours_str.empty() ? "+0" : std::string_view(&sign, 1), hours_str);
		// Final sanity check
		tz = GetKnownTimeZone(mapped);
		if (tz) {
			if (resolved) {
				*resolved = std::move(mapped);
			}
			return tz;
		}
	} while (false);

	return nullptr;
}

std::unique_ptr<TimeZone> GetTimeZoneInternal(std::string_view tz_str, std::string *resolved, std::vector<std::string> *candidates) {
	auto tz = GetNormalizedTimeZone(tz_str, resolved);
	if (tz) {
		return tz;
	}

	// Try to be friendlier
	// Go through all the zone names and look for a case insensitive match
	// If we don't find one, make a suggestion
	for (const auto &candidate : TimeZone::GetAvailableIds()) {
		if (absl::EqualsIgnoreCase(candidate, tz_str)) {
			// case insensitive match - return this timezone instead
			if (resolved) {
				*resolved = candidate;
			}
			return TimeZone::TryCreate(candidate);
		}
		if (candidates) {
			candidates->emplace_back(candidate);
		}
	}
	return nullptr;
}

std::unique_ptr<TimeZone> ICUHelpers::TryGetTimeZone(std::string_view tz_str) {
	return GetTimeZoneInternal(tz_str, nullptr, nullptr);
}

std::unique_ptr<TimeZone> ICUHelpers::GetTimeZone(std::string &tz_str, std::string *error_message) {
	std::vector<std::string> candidates;
	std::string resolved;
	auto tz = GetTimeZoneInternal(tz_str, &resolved, &candidates);
	if (tz) {
		if (!resolved.empty()) {
			tz_str = std::move(resolved);
		}
		return tz;
	}
	std::string candidate_str =
	    StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(candidates, tz_str), "Candidate time zones");
	if (error_message) {
		*error_message = absl::StrCat("Unknown TimeZone '", tz_str, "'!\n", candidate_str);
		return nullptr;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Unknown TimeZone '", tz_str, "'!\n", candidate_str));
}

static std::unique_ptr<TimeZone> TryGetAbbreviationTimeZone(std::string_view name) {
	const auto abbreviation = TimeZoneNames::FindAbbreviation(name);
	if (!abbreviation) {
		return nullptr;
	}
	if (!abbreviation->zone.empty()) {
		return TimeZone::TryCreate(abbreviation->zone);
	}
	const auto magnitude = abbreviation->utc_offset < 0 ? -abbreviation->utc_offset : abbreviation->utc_offset;
	return TimeZone::TryCreate(absl::StrCat("GMT", abbreviation->utc_offset < 0 ? "-" : "+",
	                                        absl::Dec(magnitude / 3600, absl::kZeroPad2), ":",
	                                        absl::Dec(magnitude / 60 % 60, absl::kZeroPad2), ":",
	                                        absl::Dec(magnitude % 60, absl::kZeroPad2)));
}

std::unique_ptr<TimeZone> ICUHelpers::TryGetInputTimeZone(std::string_view tz_str) {
	if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
		return tz;
	}
	return TryGetTimeZone(tz_str);
}

std::unique_ptr<TimeZone> ICUHelpers::GetInputTimeZone(std::string &tz_str, std::string *error_message) {
	if (auto tz = TryGetAbbreviationTimeZone(tz_str)) {
		return tz;
	}
	return GetTimeZone(tz_str, error_message);
}

static void SetICUTimeZone(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("TimeZone setting cannot be NULL"));
	}
	auto tz_str = StringValue::Get(parameter);
	ICUHelpers::GetTimeZone(tz_str);
	parameter = Value(tz_str);
}

struct ICUCalendarData : public GlobalTableFunctionState {
	idx_t offset = 0;
};

static std::unique_ptr<FunctionData> ICUCalendarBind(ClientContext &context, TableFunctionBindInput &input,
                                                        std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("name");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> ICUCalendarInit(ClientContext &context,
                                                                    TableFunctionInitInput &input) {
	return std::make_unique<ICUCalendarData>();
}

static void ICUCalendarFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<ICUCalendarData>();
	const auto &types = Calendar::GetAvailableTypes();

	// name, VARCHAR
	auto &name_col = output.data[0];

	idx_t index = 0;
	while (index < STANDARD_VECTOR_SIZE && data.offset < types.size()) {
		name_col.Append(Value(types[data.offset++]));
		++index;
	}
}

static void SetICUCalendar(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Calendar setting cannot be NULL"));
	}
	const auto name = parameter.Value::GetValueUnsafe<std::string>();
	//	Try to be friendlier: look for a case insensitive match, and if we don't find one,
	//	make a suggestion
	for (const auto &candidate : Calendar::GetAvailableTypes()) {
		if (absl::EqualsIgnoreCase(candidate, name)) {
			parameter = Value(candidate);
			return;
		}
	}

	std::string candidate_str = StringUtil::CandidatesMessage(
	    StringUtil::TopNJaroWinkler(Calendar::GetAvailableTypes(), name), "Candidate calendars");

	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("Unknown Calendar '", name, "'!\n", candidate_str));
}

static bool IsTimeZoneName(std::string_view name) {
	thread_local std::string known;
	if (name == known) {
		return true;
	}
	if (TimeZoneNames::FindAbbreviation(name)) {
		return true;
	}
	if (!ICUHelpers::TryGetTimeZone(name)) {
		return false;
	}
	known = name;
	return true;
}

void RegisterIcuExtension(ExtensionLoader &loader) {
	// iterate over all the collations
	for (auto &collation : collation::Collator::GetCollations()) {
		CreateCollationInfo info(Identifier(collation), GetCollateFunction(collation, ""), false, false);
		loader.RegisterCollation(info);
		loader.RegisterFunction(GetICUCollateFunction(collation, ""));
	}

	/**
	 * This collation function is inpired on the Postgres "ignore_accents":
	 * See: https://www.postgresql.org/docs/current/collation.html
	 * CREATE COLLATION ignore_accents (provider = icu, locale = 'und-u-ks-level1-kc-true', deterministic = false);
	 *
	 * Also, according with the source file: postgres/src/backend/utils/adt/pg_locale.c.
	 * "und-u-kc-ks-level1" is converted to the equivalent ICU format locale ID,
	 * e.g. "und@colcaselevel=yes;colstrength=primary"
	 *
	 */
	CreateCollationInfo info("icu_noaccent", GetCollateFunction("noaccent", "und-u-ks-level1-kc-true"), false, false);
	loader.RegisterCollation(info);
	loader.RegisterFunction(GetICUCollateFunction("noaccent", "und-u-ks-level1-kc-true"));

	ScalarFunction sort_key("icu_sort_key", {}, LogicalType::VARCHAR, ICUCollateFunction<true>, ICUSortKeyBind);
	sort_key.GetSignature().AddParameter("str", LogicalType::VARCHAR).AddParameter("collator", LogicalType::VARCHAR);
	sort_key.SetInitStateCallback(CollatorLocalState::Init);
	loader.RegisterFunction(sort_key);

	// Time Zones
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	auto tz = TimeZone::TryCreateDefault();
	// If the host time zone is unknown, fall back to UTC
	std::string tz_string = tz ? tz->GetId() : "UTC";
	config.AddExtensionOption("TimeZone", "The current time zone", LogicalType::VARCHAR, Value(tz_string),
	                          SetICUTimeZone, nullptr, SetScope::SESSION, false, true, false,
	                          SettingAccess {SettingContext::USER});

	RegisterICUCurrentFunctions(loader);
	RegisterICUDateAddFunctions(loader);
	RegisterICUDatePartFunctions(loader);
	RegisterICUDateSubFunctions(loader);
	RegisterICUDateTruncFunctions(loader);
	RegisterICUMakeDateFunctions(loader);
	RegisterICUTableRangeFunctions(loader);
	RegisterICUListRangeFunctions(loader);
	RegisterICUStrptimeFunctions(loader);
	RegisterICUTimeBucketFunctions(loader);
	RegisterICUTimeZoneFunctions(loader);
	MonotonePredicateRule::zone_transitions = ICUZoneTransitions::Collect;
	TimeZoneNames::known = IsTimeZoneName;

	// Calendars
	config.AddExtensionOption("Calendar", "The current calendar", LogicalType::VARCHAR, Value("gregorian"),
	                          SetICUCalendar, nullptr, SetScope::SESSION, false, true);

	TableFunction cal_names("icu_calendar_names", {}, ICUCalendarFunction, ICUCalendarBind, ICUCalendarInit);
	loader.RegisterFunction(cal_names);
}

} // namespace duckdb
