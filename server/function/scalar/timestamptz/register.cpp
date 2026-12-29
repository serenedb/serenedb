////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cassert>

#include "iresearch/types/time_zone_names.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/collation/collator.hpp"
#include "iresearch/utils/icu/datetime/calendar.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/timezone.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/scalar/timestamptz/current.hpp"
#include "server/function/scalar/timestamptz/date_add.hpp"
#include "server/function/scalar/timestamptz/date_part.hpp"
#include "server/function/scalar/timestamptz/date_sub.hpp"
#include "server/function/scalar/timestamptz/date_trunc.hpp"
#include "server/function/scalar/timestamptz/list_range.hpp"
#include "server/function/scalar/timestamptz/make_date.hpp"
#include "server/function/scalar/timestamptz/strptime.hpp"
#include "server/function/scalar/timestamptz/time_bucket.hpp"
#include "server/function/scalar/timestamptz/time_zone.hpp"
#include "server/function/scalar/timestamptz/zone_transitions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/table/timestamptz_range.hpp"
#include "server/optimizer/rule/monotone_predicate.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

//! The collation settings of the tagged collations that are registered by the
//! extension
static collation::CollationSettings SettingsFromTag(const std::string& tag) {
  collation::CollationSettings settings;
  // "und-u-ks-level1-kc-true": compare at the primary level, but keep case
  // differences
  if (tag == "und-u-ks-level1-kc-true") {
    settings.strength = collation::CollationStrength::PRIMARY;
    settings.case_level = true;
    return settings;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Unknown collation tag ", tag));
}

struct CollationTag final : ScalarFunctionInfo {
  explicit CollationTag(std::string tag) : tag(std::move(tag)) {}

  std::string tag;
};

struct IcuBindData : public FunctionData {
  collation::Collator collator;
  std::string language;
  std::string country;
  std::string tag;

  IcuBindData(std::string language_p, std::string country_p)
    : collator(country_p.empty() ? language_p
                                 : absl::StrCat(language_p, "_", country_p)),
      language(std::move(language_p)),
      country(std::move(country_p)) {}

  explicit IcuBindData(std::string tag_p)
    : collator(SettingsFromTag(tag_p)), tag(std::move(tag_p)) {}

  static std::unique_ptr<FunctionData> CreateInstance(
    const std::string& language, const std::string& country,
    const std::string& tag) {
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

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<IcuBindData>(other_p);
    return language == other.language && country == other.country &&
           tag == other.tag;
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundScalarFunction& function) {
    auto& bind_data = downCast<IcuBindData>(*bind_data_p);
    serializer.WriteProperty(100, "language", bind_data.language);
    serializer.WriteProperty(101, "country", bind_data.country);
    serializer.WritePropertyWithDefault<std::string>(102, "tag", bind_data.tag);
  }

  static std::unique_ptr<FunctionData> Deserialize(
    Deserializer& deserializer, BoundScalarFunction& function) {
    std::string language;
    std::string country;
    std::string tag;
    deserializer.ReadProperty(100, "language", language);
    deserializer.ReadProperty(101, "country", country);
    deserializer.ReadPropertyWithDefault<std::string>(102, "tag", tag);
    return CreateInstance(language, country, tag);
  }

  //! The prefix of the collation functions, and of the ones that are kept for
  //! backwards compatibility, which return the sort key in hexadecimal instead
  //! of as a blob
  static const std::string FUNCTION_PREFIX;
  static const std::string HEX_FUNCTION_PREFIX;

  static std::string EncodeFunctionName(const std::string& collation) {
    return FUNCTION_PREFIX + collation;
  }
  static std::string EncodeHexFunctionName(const std::string& collation) {
    return HEX_FUNCTION_PREFIX + collation;
  }
  static std::string DecodeFunctionName(const Identifier& fname) {
    auto& name = fname.GetIdentifierName();
    auto prefix = absl::StartsWith(name, HEX_FUNCTION_PREFIX)
                    ? HEX_FUNCTION_PREFIX
                    : FUNCTION_PREFIX;
    return name.substr(prefix.size());
  }
};

const std::string IcuBindData::FUNCTION_PREFIX = "collate_";
const std::string IcuBindData::HEX_FUNCTION_PREFIX = "icu_collate_";

//! Keeps the buffers the collator works in alive across the chunks of a scan,
//! so that generating sort keys does not allocate
struct CollatorLocalState : public FunctionLocalState {
  collation::CollationBuffer buffer;

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState&, const BoundFunctionExpression&, FunctionData*) {
    return std::make_unique<CollatorLocalState>();
  }
};

//! Writes the sort key of every string, either as a blob or in hexadecimal. The
//! hexadecimal form is only used by the functions that are kept for backwards
//! compatibility.
template<bool HEX>
static void ICUCollateFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<IcuBindData>(*func_expr.BindInfo());
  // the collator is immutable, it is shared between the threads that run the
  // function
  auto& collator = info.collator;

  auto& buffer =
    downCast<CollatorLocalState>(*ExecuteFunctionState::GetFunctionState(state))
      .buffer;
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t input) {
      // create a sort key from the string, the trailing null byte is not part
      // of the result
      collator.GetSortKey(input.GetData(), input.GetSize(), buffer);
      auto& key = buffer.key;
      auto key_size = key.size() - 1;
      if (!HEX) {
        return StringVector::AddStringOrBlob(
          result, const_char_ptr_cast(key.data()), key_size);
      }
      auto str_result = StringVector::EmptyString(result, key_size * 2);
      absl::BytesToHexStringInternal<true>(
        reinterpret_cast<const unsigned char*>(key.data()),
        str_result.GetDataWriteable(), key_size);
      str_result.Finalize();
      return str_result;
    });
}

static std::unique_ptr<FunctionData> BindLanguageCollation(
  std::string_view collation) {
  auto splits = StringUtil::Split(collation, "_");
  if (splits.size() == 1) {
    return std::make_unique<IcuBindData>(std::move(splits[0]), "");
  }
  if (splits.size() == 2) {
    return std::make_unique<IcuBindData>(std::move(splits[0]),
                                         std::move(splits[1]));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Expected one or two splits"));
}

static std::unique_ptr<FunctionData> ICUCollateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();

  //! Return a tagged collator
  if (bound_function.HasExtraFunctionInfo()) {
    return std::make_unique<IcuBindData>(
      downCast<CollationTag>(bound_function.GetExtraFunctionInfo()).tag);
  }

  return BindLanguageCollation(
    IcuBindData::DecodeFunctionName(bound_function.GetName()));
}

static std::unique_ptr<FunctionData> ICUSortKeyBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();

  auto val = input.GetNonNullConstant(1).CastAs(context, LogicalType::VARCHAR);
  return BindLanguageCollation(StringValue::Get(val));
}

template<bool HEX>
static ScalarFunction GetCollateFunction(const std::string& collation,
                                         const std::string& tag) {
  ScalarFunction result(HEX ? IcuBindData::EncodeHexFunctionName(collation)
                            : IcuBindData::EncodeFunctionName(collation),
                        {{"str", LogicalType::VARCHAR}},
                        HEX ? LogicalType::VARCHAR : LogicalType::BLOB,
                        ICUCollateFunction<HEX>, ICUCollateBind);
  if (!tag.empty()) {
    result.SetExtraFunctionInfo<CollationTag>(tag);
  }
  result.SetInitStateCallback(CollatorLocalState::Init);
  result.SetSerializeCallback(IcuBindData::Serialize);
  result.SetDeserializeCallback(IcuBindData::Deserialize);
  return result;
}

struct ICUCalendarData : public GlobalTableFunctionState {
  idx_t offset = 0;
};

static std::unique_ptr<FunctionData> ICUCalendarBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  names.emplace_back("name");
  return_types.emplace_back(LogicalType::VARCHAR);

  return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> ICUCalendarInit(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<ICUCalendarData>();
}

static void ICUCalendarFunction(ClientContext& context,
                                TableFunctionInput& data_p, DataChunk& output) {
  auto& data = downCast<ICUCalendarData>(*data_p.global_state);
  const auto& types = Calendar::GetAvailableTypes();

  // name, VARCHAR
  auto& name_col = output.data[0];

  idx_t index = 0;
  while (index < STANDARD_VECTOR_SIZE && data.offset < types.size()) {
    name_col.Append(Value(types[data.offset++]));
    ++index;
  }
}

void CalendarSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  const auto name = parameter.Value::GetValueUnsafe<std::string>();
  // Try to be friendlier: look for a case insensitive match, and if we don't
  // find one, make a suggestion
  for (const auto& candidate : Calendar::GetAvailableTypes()) {
    if (absl::EqualsIgnoreCase(candidate, name)) {
      parameter = Value(candidate);
      return;
    }
  }

  std::string candidate_str = StringUtil::CandidatesMessage(
    StringUtil::TopNJaroWinkler(Calendar::GetAvailableTypes(), name),
    "Candidate calendars");

  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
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

void RegisterIcu(BuiltinFunctions& loader) {
  const auto add_collation = [&](std::string_view name,
                                 const std::string& collation,
                                 const std::string& tag) {
    auto function = GetCollateFunction<false>(collation, tag);
    loader.AddFunction(function);
    loader.AddCollation(name, std::move(function));
    loader.AddFunction(GetCollateFunction<true>(collation, tag));
  };
  for (auto& collation : collation::Collator::GetCollations()) {
    add_collation(collation, collation, "");
  }

  /**
   * This collation function is inpired on the Postgres "ignore_accents":
   * See: https://www.postgresql.org/docs/current/collation.html
   * CREATE COLLATION ignore_accents (provider = icu, locale =
   * 'und-u-ks-level1-kc-true', deterministic = false);
   *
   * Also, according with the source file:
   * postgres/src/backend/utils/adt/pg_locale.c. "und-u-kc-ks-level1" is
   * converted to the equivalent ICU format locale ID, e.g.
   * "und@colcaselevel=yes;colstrength=primary"
   *
   */
  add_collation("icu_noaccent", "noaccent", "und-u-ks-level1-kc-true");

  ScalarFunction sort_key("icu_sort_key", {}, LogicalType::VARCHAR,
                          ICUCollateFunction<true>, ICUSortKeyBind);
  sort_key.GetSignature()
    .AddParameter("str", LogicalType::VARCHAR)
    .AddParameter("collator", LogicalType::VARCHAR);
  sort_key.SetInitStateCallback(CollatorLocalState::Init);
  loader.AddFunction(sort_key);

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

  TableFunction cal_names("icu_calendar_names", {}, ICUCalendarFunction,
                          ICUCalendarBind, ICUCalendarInit);
  loader.AddFunction(cal_names);
}

}  // namespace duckdb
