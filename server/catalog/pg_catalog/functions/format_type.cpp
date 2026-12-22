////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/catalog/pg_catalog/functions/format_type.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/static_strings.hpp"

#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"

using irs::pg::kInt2;
using irs::pg::kInt4;
using irs::pg::kInt8;
using irs::pg::kNumeric;

namespace sdb::pg {

const IntervalRange* FindIntervalRange(int32_t typmod) {
  const auto range = (typmod >> 16) & kIntervalFullRange;
  if (range == kIntervalFullRange) {
    return nullptr;
  }
  const auto it = absl::c_find_if(
    kIntervalRanges, [&](const IntervalRange& r) { return r.mask == range; });
  if (it == kIntervalRanges.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("invalid INTERVAL typmod: 0x", absl::Hex(typmod)));
  }
  return &*it;
}

std::optional<int32_t> CharMaxLength(int64_t typid, int32_t typmod) {
  if (typmod == -1) {
    return std::nullopt;
  }
  if (typid == irs::pg::kBpchar || typid == irs::pg::kVarchar) {
    return typmod - irs::pg::kVarHdrSz;
  }
  if (typid == irs::pg::kBit || typid == irs::pg::kVarbit) {
    return typmod;
  }
  return std::nullopt;
}

std::optional<int32_t> CharOctetLength(int64_t typid, int32_t typmod) {
  if (typid != irs::pg::kText && typid != irs::pg::kBpchar &&
      typid != irs::pg::kVarchar) {
    return std::nullopt;
  }
  if (typmod == -1) {
    return int32_t{1} << 30;
  }
  const auto length = CharMaxLength(typid, typmod);
  if (!length) {
    return std::nullopt;
  }
  return *length * 4;
}

std::optional<int32_t> NumericPrecision(int64_t typid, int32_t typmod) {
  if (typid == kInt2) {
    return 16;
  }
  if (typid == kInt4) {
    return 32;
  }
  if (typid == kInt8) {
    return 64;
  }
  if (typid == irs::pg::kFloat4) {
    return 24;
  }
  if (typid == irs::pg::kFloat8) {
    return 53;
  }
  if (typid == kNumeric && typmod != -1) {
    return irs::pg::NumericTypmodPrecision(typmod);
  }
  return std::nullopt;
}

std::optional<int32_t> NumericPrecisionRadix(int64_t typid, int32_t) {
  if (typid == kInt2 || typid == kInt4 || typid == kInt8 ||
      typid == irs::pg::kFloat4 || typid == irs::pg::kFloat8) {
    return 2;
  }
  if (typid == kNumeric) {
    return 10;
  }
  return std::nullopt;
}

std::optional<int32_t> NumericScale(int64_t typid, int32_t typmod) {
  if (typid == kInt2 || typid == kInt4 || typid == kInt8) {
    return 0;
  }
  if (typid == kNumeric && typmod != -1) {
    return (typmod - irs::pg::kVarHdrSz) & 0xFFFF;
  }
  return std::nullopt;
}

std::optional<int32_t> DatetimePrecision(int64_t typid, int32_t typmod) {
  if (typid == irs::pg::kDate) {
    return 0;
  }
  if (typid == irs::pg::kTime || typid == irs::pg::kTimestamp ||
      typid == irs::pg::kTimestamptz || typid == irs::pg::kTimetz) {
    return typmod < 0 ? 6 : typmod;
  }
  if (typid == irs::pg::kInterval) {
    return typmod < 0 ||
               (typmod & kIntervalFullPrecision) == kIntervalFullPrecision
             ? 6
             : typmod & kIntervalFullPrecision;
  }
  return std::nullopt;
}

std::optional<std::string> IntervalType(int64_t typid, int32_t typmod) {
  if (typid != irs::pg::kInterval || typmod < 0) {
    return std::nullopt;
  }
  const auto* range = FindIntervalRange(typmod);
  if (!range) {
    return std::nullopt;
  }
  auto fields = absl::AsciiStrToUpper(range->fields);
  const auto precision = typmod & kIntervalFullPrecision;
  if (precision == kIntervalFullPrecision) {
    return fields;
  }
  return absl::StrCat(fields, "(", precision, ")");
}

namespace {

void FormatTypeFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  const auto oids = args.data[0].Values<int64_t>();
  const auto typmods = args.data[1].Values<int32_t>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto oid = oids[row];
    if (!oid.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto typmod = typmods[row];
    const auto text = pg::FormatTypeOut(
      session, static_cast<uint64_t>(oid.GetValue()),
      typmod.IsValid() ? std::optional<int32_t>{typmod.GetValue()}
                       : std::nullopt);
    const auto view = AsView(text);
    writer.WriteValue(duckdb::string_t::Unsafe(view));
  }
}

}  // namespace

void RegisterFormatTypeFunctions(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction format_type_fn{
    "format_type",
    {irs::pg::OID(), duckdb::LogicalType::INTEGER},
    duckdb::LogicalType::VARCHAR,
    FormatTypeFunction,
  };
  // psql calls format_type(oid, NULL); with default null handling the NULL
  // typmod nulls the whole result before the function runs.
  format_type_fn.SetNullHandling(
    duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  RegisterScalar(loader, irs::StaticStrings::kPgCatalogSchema, "format_type",
                 duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
                 InitSession, {format_type_fn});
}

}  // namespace sdb::pg
