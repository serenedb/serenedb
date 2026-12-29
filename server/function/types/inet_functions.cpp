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

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <string.h>

#include <bit>
#include <limits>
#include <memory>
#include <optional>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/html_char_ref.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/generic.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/types/inet_type.hpp"
#include "server/function/types/ip_address.hpp"
#include "server/planner/collation_type.hpp"

namespace duckdb {

//----------------------------------------------------------------------------------------------------------------------
// INET TYPE DEFINITION
//----------------------------------------------------------------------------------------------------------------------
using INET_T = StructTypeTernary<uint8_t, hugeint_t, uint16_t>;

static constexpr idx_t INET_IP_TYPE_IDX = 0;
static constexpr idx_t INET_ADDRESS_IDX = 1;
static constexpr idx_t INET_MASK_IDX = 2;

//----------------------------------------------------------------------------------------------------------------------
// CAST FUNCTIONS
//----------------------------------------------------------------------------------------------------------------------
static uhugeint_t from_compatible_address(hugeint_t compat_addr,
                                          INET_IPAddressType addr_type) {
  uhugeint_t retval;
  memcpy(&retval, &compat_addr, sizeof(uhugeint_t));
  // Only flip the bit for order on IPv6 addresses. It can never be set in IPv4
  if (addr_type == INET_IP_ADDRESS_V6) {
    // The top bit is flipped when storing as the signed hugeint so that sorting
    // works correctly. Flip it back here to have a proper unsigned value.
    retval.upper ^= (((uint64_t)(1)) << 63);
  }
  return retval;
}

static hugeint_t to_compatible_address(uhugeint_t new_addr,
                                       INET_IPAddressType addr_type) {
  if (addr_type == INET_IP_ADDRESS_V6) {
    // Flip the top bit when storing as a signed hugeint_t so that sorting
    // works correctly.
    new_addr.upper ^= (((uint64_t)(1)) << 63);
  }
  // Don't need to flip the bit for IPv4, and the original IPv4 only
  // implementation didn't do the flipping, so maintain compatibility.
  hugeint_t retval;
  memcpy(&retval, &new_addr, sizeof(hugeint_t));
  return retval;
}

//----------------------------------------------------------------------------------------------------------------------
// HTML ESCAPE
//----------------------------------------------------------------------------------------------------------------------
static const EntityEscaper HTML_ESCAPER("&<>");
static const EntityEscaper HTML_QUOTE_ESCAPER("&<>\"'");

static string_t EscapeHTML(Vector& result, const string_t& input,
                           const EntityEscaper& escaper) {
  const auto text = input.AsView();
  auto escaped = StringVector::EmptyString(result, escaper.EscapedSize(text));
  escaper.Write(escaped.GetDataWriteable(), text);
  escaped.Finalize();
  return escaped;
}

namespace {

void AppendUnescaped(std::string& out, uint32_t codepoint) {
  if (codepoint == '\r') {
    out += "\\r";
    return;
  }
  if (codepoint >= 0x80 && codepoint <= 0x9F) {
    absl::StrAppend(&out, "\\x", absl::Hex(codepoint));
    return;
  }
  const bool is_control = (codepoint < 0x20 && codepoint != '\t' &&
                           codepoint != '\n' && codepoint != '\f') ||
                          codepoint == 0x7F;
  const bool is_noncharacter = (codepoint >= 0xFDD0 && codepoint <= 0xFDEF) ||
                               (codepoint & 0xFFFE) == 0xFFFE;
  if (is_control || is_noncharacter) {
    return;
  }
  char bytes[irs::utf8_utils::kMaxCharSize];
  out.append(bytes, irs::utf8_utils::FromChar32(codepoint, bytes));
}

std::optional<string_t> UnescapeHTML(Vector& result, const string_t& input,
                                     std::string& unescaped) {
  const auto text = input.AsView();
  const char* const end = text.data() + text.size();
  const char* pos = text.data();
  const char* copied = pos;
  unescaped.clear();
  while (const auto* amp =
           static_cast<const char*>(memchr(pos, '&', end - pos))) {
    const auto ref = irs::ParseHtmlCharRef(amp, end);
    if (!ref.end) {
      pos = amp + 1;
      continue;
    }
    unescaped.append(copied, amp);
    AppendUnescaped(unescaped, ref.cp[0]);
    if (ref.cp[1] != 0) {
      AppendUnescaped(unescaped, ref.cp[1]);
    }
    pos = copied = ref.end;
  }
  if (copied == text.data()) {
    return std::nullopt;
  }
  unescaped.append(copied, end);
  return StringVector::AddString(result, unescaped);
}

}  // namespace

template<bool WITH_MASK, bool JSON = false>
static bool InetToVarcharCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  INET_T::STRUCT_STATE state;
  state.PrepareVector(source);
  auto result_data = FlatVector::GetDataMutable<string_t>(result);
  for (idx_t i = 0; i < count; i++) {
    auto idx = state.main_data.sel->get_index(i);
    if (!state.main_data.validity.RowIsValid(idx)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }
    INET_T input;
    if (!INET_T::ConstructType(state, i, input)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }
    INET_IPAddress inet;
    inet.type = (INET_IPAddressType)input.a_val;
    inet.address = from_compatible_address(input.b_val, inet.type);
    inet.mask = input.c_val;

    char buffer[256];
    auto text = JSON ? buffer + 1 : buffer;
    const auto text_size = JSON ? sizeof(buffer) - 2 : sizeof(buffer);
    size_t written = WITH_MASK ? cidr_to_string(&inet, text, text_size)
                               : ipaddress_to_string(&inet, text, text_size);
    if (JSON) {
      buffer[0] = '"';
      buffer[written + 1] = '"';
      written += 2;
    }
    result_data[i] = StringVector::AddString(result, buffer, written);
  }
  return true;
}

struct InetResult {
  explicit InetResult(Vector& result_p)
    : result(result_p),
      ip_types(FlatVector::GetDataMutable<uint8_t>(
        StructVector::GetEntries(result)[INET_IP_TYPE_IDX])),
      addresses(FlatVector::GetDataMutable<hugeint_t>(
        StructVector::GetEntries(result)[INET_ADDRESS_IDX])),
      masks(FlatVector::GetDataMutable<uint16_t>(
        StructVector::GetEntries(result)[INET_MASK_IDX])) {}

  void Set(idx_t row, const INET_IPAddress& inet) {
    ip_types[row] = static_cast<uint8_t>(inet.type);
    addresses[row] = to_compatible_address(inet.address, inet.type);
    masks[row] = inet.mask;
  }

  void SetStored(idx_t row, uint8_t ip_type, hugeint_t address, uint16_t mask) {
    ip_types[row] = ip_type;
    addresses[row] = address;
    masks[row] = mask;
  }

  void SetNull(idx_t row) { FlatVector::SetNull(result, row, true); }

  Vector& result;
  uint8_t* ip_types;
  hugeint_t* addresses;
  uint16_t* masks;
};

template<bool CIDR>
static bool TextToInet(Vector& text, idx_t count,
                       optional_ptr<const SelectionVector> rows,
                       InetResult& out, CastParameters& parameters) {
  bool success = true;
  auto values = text.Values<string_t>();
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows ? rows->get_index(i) : i;
    const auto entry = values[i];
    if (!entry.IsValid()) {
      out.SetNull(row);
      continue;
    }
    const auto& input = entry.GetValue();
    const auto inet =
      CIDR ? cidr_from_string(input.GetData(), input.GetSize())
           : ipaddress_from_string(input.GetData(), input.GetSize());
    if (!inet) {
      HandleCastError::AssignError(
        absl::StrCat("invalid input syntax for type ", CIDR ? "cidr" : "inet",
                     ": \"", input.AsView(), "\""),
        parameters, ERRCODE_INVALID_TEXT_REPRESENTATION);
      out.SetNull(row);
      success = false;
      continue;
    }
    if (CIDR && ipaddress_has_host_bits(&*inet)) {
      const auto message =
        absl::StrCat("invalid cidr value: \"", input.AsView(), "\"");
      if (!parameters.error_message) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG(message),
                        ERR_DETAIL("Value has bits set to right of mask."));
      }
      HandleCastError::AssignError(message, parameters,
                                   ERRCODE_INVALID_TEXT_REPRESENTATION);
      out.SetNull(row);
      success = false;
      continue;
    }
    out.Set(row, *inet);
  }
  return success;
}

template<bool CIDR>
static bool VarcharToInetCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  InetResult out(result);
  return TextToInet<CIDR>(source, count, nullptr, out, parameters);
}

struct StructToInetCastData : public BoundCastData {
  StructToInetCastData(BoundCastInfo to_fields_p, BoundCastInfo to_variant_p,
                       BoundCastInfo to_text_p)
    : fields_type(irs::pg::InetStructure()),
      to_fields(std::move(to_fields_p)),
      to_variant(std::move(to_variant_p)),
      to_text(std::move(to_text_p)) {}

  LogicalType fields_type;
  BoundCastInfo to_fields;
  BoundCastInfo to_variant;
  BoundCastInfo to_text;

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<StructToInetCastData>(
      to_fields.Copy(), to_variant.Copy(), to_text.Copy());
  }
};

struct StructToInetLocalState : public FunctionLocalState {
  std::unique_ptr<FunctionLocalState> to_fields;
  std::unique_ptr<FunctionLocalState> to_variant;
  std::unique_ptr<FunctionLocalState> to_text;
};

static std::unique_ptr<FunctionLocalState> InitChildCastLocalState(
  CastLocalStateParameters& parameters, const BoundCastInfo& cast) {
  if (!cast.HasFunction() || !cast.HasInitLocalState()) {
    return nullptr;
  }
  CastLocalStateParameters child_parameters(parameters, cast.GetCastData());
  return cast.InitLocalState(child_parameters);
}

static std::unique_ptr<FunctionLocalState> InitStructToInetLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<StructToInetCastData>(*parameters.cast_data);
  auto result = std::make_unique<StructToInetLocalState>();
  result->to_fields = InitChildCastLocalState(parameters, cast_data.to_fields);
  result->to_variant =
    InitChildCastLocalState(parameters, cast_data.to_variant);
  result->to_text = InitChildCastLocalState(parameters, cast_data.to_text);
  return std::move(result);
}

static bool RunChildCast(const BoundCastInfo& cast,
                         const std::unique_ptr<FunctionLocalState>& local_state,
                         Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  CastParameters child_parameters(parameters, cast.GetCastData(),
                                  local_state.get());
  return cast.Cast(source, result, count, child_parameters);
}

static const char* InvalidInetReason(uint8_t ip_type, hugeint_t address,
                                     uint16_t mask) {
  switch (ip_type) {
    case INET_IP_ADDRESS_V4:
      if (address.upper != 0 ||
          address.lower > std::numeric_limits<uint32_t>::max()) {
        return "the IPv4 address is out of range";
      }
      return mask > IPV4_DEFAULT_MASK ? "the IPv4 mask exceeds 32" : nullptr;
    case INET_IP_ADDRESS_V6:
      return mask > IPV6_DEFAULT_MASK ? "the IPv6 mask exceeds 128" : nullptr;
    default:
      return "ip_type must be 1 (IPv4) or 2 (IPv6)";
  }
}

static bool HasHostBits(uint8_t ip_type, hugeint_t address, uint16_t mask) {
  INET_IPAddress inet;
  inet.type = static_cast<INET_IPAddressType>(ip_type);
  inet.address = from_compatible_address(address, inet.type);
  inet.mask = mask;
  return ipaddress_has_host_bits(&inet);
}

template<bool CIDR>
static bool FieldsToInet(const StructToInetCastData& cast_data,
                         StructToInetLocalState& local_state, Vector& source,
                         idx_t count, optional_ptr<const SelectionVector> rows,
                         InetResult& out, CastParameters& parameters) {
  Vector fields(cast_data.fields_type, count);
  bool success = RunChildCast(cast_data.to_fields, local_state.to_fields,
                              source, fields, count, parameters);
  auto values = fields.Values<VectorStructType<uint8_t, hugeint_t, uint16_t>>();
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows ? rows->get_index(i) : i;
    const auto entry = values[i];
    if (!entry.IsValid()) {
      out.SetNull(row);
      continue;
    }
    const auto ip_type = entry.template GetChildValue<INET_IP_TYPE_IDX>();
    const auto address = entry.template GetChildValue<INET_ADDRESS_IDX>();
    const auto mask = entry.template GetChildValue<INET_MASK_IDX>();
    if (!ip_type.IsValid() || !address.IsValid() || !mask.IsValid()) {
      out.SetNull(row);
      continue;
    }
    auto reason =
      InvalidInetReason(ip_type.GetValueUnsafe(), address.GetValueUnsafe(),
                        mask.GetValueUnsafe());
    if (!reason && CIDR &&
        HasHostBits(ip_type.GetValueUnsafe(), address.GetValueUnsafe(),
                    mask.GetValueUnsafe())) {
      reason = "bits are set to the right of the mask";
    }
    if (reason) {
      HandleCastError::AssignError(
        absl::StrCat("Invalid ", CIDR ? "CIDR" : "INET", " value: ", reason),
        parameters, ERRCODE_INVALID_PARAMETER_VALUE);
      out.SetNull(row);
      success = false;
      continue;
    }
    out.SetStored(row, ip_type.GetValueUnsafe(), address.GetValueUnsafe(),
                  mask.GetValueUnsafe());
  }
  return success;
}

static bool IsJSONString(const string_t& json) {
  const auto data = json.GetData();
  for (idx_t i = 0; i < json.GetSize(); i++) {
    if (data[i] != ' ' && data[i] != '\t' && data[i] != '\n' &&
        data[i] != '\r') {
      return data[i] == '"';
    }
  }
  return false;
}

template<bool CIDR>
static bool JSONOrVariantToInet(const StructToInetCastData& cast_data,
                                StructToInetLocalState& local_state,
                                Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
  SelectionVector text_rows(count);
  SelectionVector field_rows(count);
  idx_t text_count = 0;
  idx_t field_count = 0;
  if (cast_data.to_variant.HasFunction()) {
    auto values = source.Values<string_t>();
    for (idx_t i = 0; i < count; i++) {
      const auto entry = values[i];
      if (entry.IsValid() && IsJSONString(entry.GetValue())) {
        text_rows.set_index(text_count++, i);
      } else {
        field_rows.set_index(field_count++, i);
      }
    }
  } else {
    RecursiveUnifiedVectorFormat format;
    Vector::RecursiveToUnifiedFormat(source, format);
    UnifiedVariantVectorData variant(format);
    for (idx_t i = 0; i < count; i++) {
      if (variant.RowIsValid(i) &&
          variant.GetTypeId(i, 0) == VariantLogicalType::VARCHAR) {
        text_rows.set_index(text_count++, i);
      } else {
        field_rows.set_index(field_count++, i);
      }
    }
  }
  InetResult out(result);
  if (!text_count) {
    return FieldsToInet<CIDR>(cast_data, local_state, source, count, nullptr,
                              out, parameters);
  }

  bool success;
  Vector text_source(source, text_rows, text_count);
  Vector text(LogicalType::VARCHAR, text_count);
  if (cast_data.to_variant.HasFunction()) {
    Vector variant(LogicalType::VARIANT(), text_count);
    success = RunChildCast(cast_data.to_variant, local_state.to_variant,
                           text_source, variant, text_count, parameters);
    success = RunChildCast(cast_data.to_text, local_state.to_text, variant,
                           text, text_count, parameters) &&
              success;
  } else {
    success = RunChildCast(cast_data.to_text, local_state.to_text, text_source,
                           text, text_count, parameters);
  }
  success =
    TextToInet<CIDR>(text, text_count, text_rows, out, parameters) && success;
  if (field_count) {
    Vector field_source(source, field_rows, field_count);
    success = FieldsToInet<CIDR>(cast_data, local_state, field_source,
                                 field_count, field_rows, out, parameters) &&
              success;
  }
  return success;
}

template<bool CIDR>
static bool StructToInetCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto& cast_data = downCast<StructToInetCastData>(*parameters.cast_data);
  auto& local_state = downCast<StructToInetLocalState>(*parameters.local_state);
  if (cast_data.to_text.HasFunction()) {
    return JSONOrVariantToInet<CIDR>(cast_data, local_state, source, result,
                                     count, parameters);
  }
  InetResult out(result);
  return FieldsToInet<CIDR>(cast_data, local_state, source, count, nullptr, out,
                            parameters);
}

template<bool CIDR>
static BoundCastInfo BindStructToInetCast(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  BoundCastInfo to_variant(nullptr);
  BoundCastInfo to_text(nullptr);
  if (source.IsJSONType()) {
    to_variant = input.GetCastFunction(source, LogicalType::VARIANT());
  }
  if (source.IsJSONType() || source.id() == LogicalTypeId::VARIANT) {
    to_text =
      input.GetCastFunction(LogicalType::VARIANT(), LogicalType::VARCHAR);
  }
  auto cast_data = std::make_unique<StructToInetCastData>(
    input.GetCastFunction(source, irs::pg::InetStructure()),
    std::move(to_variant), std::move(to_text));
  return BoundCastInfo(StructToInetCast<CIDR>, std::move(cast_data),
                       InitStructToInetLocalState);
}

static void HostFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  INET_T::STRUCT_STATE st;
  st.PrepareVector(args.data[0]);
  auto result_data = FlatVector::GetDataMutable<string_t>(result);
  char buffer[256];
  for (idx_t i = 0; i < args.size(); i++) {
    auto idx = st.main_data.sel->get_index(i);
    if (!st.main_data.validity.RowIsValid(idx)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }
    INET_T input;
    if (!INET_T::ConstructType(st, i, input)) {
      FlatVector::SetNull(result, i, true);
      continue;
    }
    INET_IPAddress inet;
    inet.type = (INET_IPAddressType)input.a_val;
    inet.address = from_compatible_address(input.b_val, inet.type);
    inet.mask = inet.type == INET_IP_ADDRESS_V4 ? 32 : 128;

    size_t len = ipaddress_to_string(&inet, buffer, sizeof(buffer));
    if (len == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Could not write inet string"));
    }
    if (len >= sizeof(buffer)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Could not write string"));
    }
    result_data[i] = StringVector::AddString(result, buffer, len);
  }
}

static void FamilyFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, PrimitiveType<uint8_t>>(
    args.data[0], result, args.size(),
    [](INET_T input) -> PrimitiveType<uint8_t> {
      switch ((INET_IPAddressType)input.a_val) {
        case INET_IP_ADDRESS_V4:
          return 4;
        case INET_IP_ADDRESS_V6:
          return 6;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Invalid IP address type"));
      }
    });
}

static void NetmaskFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(
    args.data[0], result, args.size(), [](INET_T input) -> INET_T {
      INET_IPAddress old_inet = {};
      old_inet.type = (INET_IPAddressType)input.a_val;
      old_inet.address = from_compatible_address(input.b_val, old_inet.type);
      old_inet.mask = input.c_val;

      // Apply the function
      INET_IPAddress new_inet = ipaddress_netmask(&old_inet);

      INET_T result;
      result.a_val = (uint8_t)new_inet.type;
      result.b_val = to_compatible_address(new_inet.address, new_inet.type);
      result.c_val = new_inet.type == INET_IP_ADDRESS_V4 ? IPV4_DEFAULT_MASK
                                                         : IPV6_DEFAULT_MASK;
      return result;
    });
}

static INET_T NetworkOf(INET_T input) {
  INET_IPAddress old_inet = {};
  old_inet.type = (INET_IPAddressType)input.a_val;
  old_inet.address = from_compatible_address(input.b_val, old_inet.type);
  old_inet.mask = input.c_val;

  INET_IPAddress new_inet = ipaddress_network(&old_inet);

  INET_T result;
  result.a_val = (uint8_t)new_inet.type;
  result.b_val = to_compatible_address(new_inet.address, new_inet.type);
  result.c_val = new_inet.mask;
  return result;
}

static void NetworkFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(args.data[0], result,
                                                args.size(), NetworkOf);
}

static bool InetToCidrCast(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(source, result, count,
                                                NetworkOf);
  return true;
}

static void BroadcastFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(
    args.data[0], result, args.size(), [](INET_T input) -> INET_T {
      INET_IPAddress old_inet = {};
      old_inet.type = (INET_IPAddressType)input.a_val;
      old_inet.address = from_compatible_address(input.b_val, old_inet.type);
      old_inet.mask = input.c_val;

      // Apply the function
      INET_IPAddress new_inet = ipaddress_broadcast(&old_inet);

      INET_T result;
      result.a_val = (uint8_t)new_inet.type;
      result.b_val = to_compatible_address(new_inet.address, new_inet.type);
      result.c_val = new_inet.mask;
      return result;
    });
}

static INET_T AddImplementation(const INET_T& lhs, const hugeint_t& rhs) {
  if (rhs == 0) {
    return lhs;
  }

  INET_T result;
  auto addr_type = (INET_IPAddressType)lhs.a_val;
  uhugeint_t address_in = from_compatible_address(lhs.b_val, addr_type);
  uhugeint_t address_out;

  if (rhs > 0) {
    address_out = Uhugeint::Add(
      address_in, uhugeint_t((uint64_t)rhs.upper, (uint64_t)rhs.lower));
  } else {
    hugeint_t mag = Hugeint::Abs(rhs);
    address_out = Uhugeint::Subtract(
      address_in, uhugeint_t((uint64_t)mag.upper, (uint64_t)mag.lower));
  }
  if (lhs.a_val == INET_IP_ADDRESS_V4) {
    // Check if overflow ipv4
    if (address_out > uhugeint_t(0xffffffff)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("Cannot add to IPv4 Address: result out of range"));
    }
  }

  result.a_val = lhs.a_val;
  result.b_val = to_compatible_address(address_out, addr_type);
  result.c_val = lhs.c_val;
  return result;
}

static void AddFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, PrimitiveType<hugeint_t>, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, PrimitiveType<hugeint_t> rhs) -> INET_T {
      return AddImplementation(lhs, rhs.val);
    });
}

static void SubtractFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, PrimitiveType<hugeint_t>, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, PrimitiveType<hugeint_t> rhs) -> INET_T {
      return AddImplementation(lhs, Hugeint::Negate(rhs.val));
    });
}

static bool ContainsImplementation(const INET_T& lhs, const INET_T& rhs) {
  if (lhs.a_val != rhs.a_val) {
    return false;
  }
  INET_IPAddress lhs_inet;
  lhs_inet.type = (INET_IPAddressType)lhs.a_val;
  lhs_inet.address = from_compatible_address(lhs.b_val, lhs_inet.type);
  lhs_inet.mask = lhs.c_val;

  INET_IPAddress rhs_inet;
  rhs_inet.type = (INET_IPAddressType)rhs.a_val;
  rhs_inet.address = from_compatible_address(rhs.b_val, rhs_inet.type);
  rhs_inet.mask = rhs.c_val;

  INET_IPAddress lhs_network = ipaddress_network(&lhs_inet);
  INET_IPAddress lhs_broadcast = ipaddress_broadcast(&lhs_inet);

  INET_IPAddress rhs_network = ipaddress_network(&rhs_inet);
  INET_IPAddress rhs_broadcast = ipaddress_broadcast(&rhs_inet);

  // Set the output
  const bool network_in_lower =
    lhs_network.address.lower >= rhs_network.address.lower;
  const bool network_in_upper =
    lhs_network.address.upper >= rhs_network.address.upper;
  const bool broadcast_in_lower =
    lhs_broadcast.address.lower <= rhs_broadcast.address.lower;
  const bool broadcast_in_upper =
    lhs_broadcast.address.upper <= rhs_broadcast.address.upper;

  return network_in_lower && network_in_upper && broadcast_in_lower &&
         broadcast_in_upper;
}

static void ContainsLeftFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return ContainsImplementation(lhs, rhs);
    });
}

static void ContainsRightFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return ContainsImplementation(rhs, lhs);
    });
}

static void StrictlyContainedByFunction(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return lhs.c_val > rhs.c_val && ContainsImplementation(lhs, rhs);
    });
}

static void StrictlyContainsFunction(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return rhs.c_val > lhs.c_val && ContainsImplementation(rhs, lhs);
    });
}

static void OverlapsFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return ContainsImplementation(lhs, rhs) ||
             ContainsImplementation(rhs, lhs);
    });
}

static INET_T WithAddress(const INET_T& input, uhugeint_t address,
                          uint16_t mask) {
  INET_T result;
  result.a_val = input.a_val;
  result.b_val = to_compatible_address(
    address, static_cast<INET_IPAddressType>(input.a_val));
  result.c_val = mask;
  return result;
}

static void BitwiseNotFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(
    args.data[0], result, args.size(), [](INET_T input) -> INET_T {
      const auto type = static_cast<INET_IPAddressType>(input.a_val);
      auto address = from_compatible_address(input.b_val, type);
      if (type == INET_IP_ADDRESS_V4) {
        address.upper = 0;
        address.lower = ~address.lower & std::numeric_limits<uint32_t>::max();
      } else {
        address.upper = ~address.upper;
        address.lower = ~address.lower;
      }
      return WithAddress(input, address, input.c_val);
    });
}

template<bool IS_AND>
static void BitwiseBinaryFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> INET_T {
      if (lhs.a_val != rhs.a_val) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("cannot ", IS_AND ? "AND" : "OR",
                                " inet values of different sizes"));
      }
      const auto type = static_cast<INET_IPAddressType>(lhs.a_val);
      const auto left = from_compatible_address(lhs.b_val, type);
      const auto right = from_compatible_address(rhs.b_val, type);
      uhugeint_t address;
      address.upper =
        IS_AND ? left.upper & right.upper : left.upper | right.upper;
      address.lower =
        IS_AND ? left.lower & right.lower : left.lower | right.lower;
      return WithAddress(lhs, address, std::max(lhs.c_val, rhs.c_val));
    });
}

static uint16_t FullMask(uint8_t ip_type) {
  return ip_type == INET_IP_ADDRESS_V4 ? IPV4_DEFAULT_MASK : IPV6_DEFAULT_MASK;
}

static void MasklenFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, PrimitiveType<int32_t>>(
    args.data[0], result, args.size(),
    [](INET_T input) -> PrimitiveType<int32_t> { return input.c_val; });
}

static void HostmaskFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, INET_T>(
    args.data[0], result, args.size(), [](INET_T input) -> INET_T {
      INET_IPAddress inet;
      inet.type = static_cast<INET_IPAddressType>(input.a_val);
      inet.mask = input.c_val;
      return WithAddress(input, ipaddress_host_mask(&inet),
                         FullMask(input.a_val));
    });
}

template<bool CIDR>
static void SetMasklenFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, PrimitiveType<int32_t>, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T input, PrimitiveType<int32_t> length) -> INET_T {
      const int32_t full = FullMask(input.a_val);
      const int32_t bits = length.val == -1 ? full : length.val;
      if (bits < 0 || bits > full) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("invalid mask length: ", bits));
      }
      input.c_val = static_cast<uint16_t>(bits);
      return CIDR ? NetworkOf(input) : input;
    });
}

static void SameFamilyFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<bool>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<bool> {
      return lhs.a_val == rhs.a_val;
    });
}

static void MergeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> INET_T {
      if (lhs.a_val != rhs.a_val) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("cannot merge addresses from different families"));
      }
      const auto type = static_cast<INET_IPAddressType>(lhs.a_val);
      const auto left = from_compatible_address(lhs.b_val, type);
      const auto right = from_compatible_address(rhs.b_val, type);
      idx_t common;
      if (type == INET_IP_ADDRESS_V4) {
        common =
          std::countl_zero(static_cast<uint32_t>(left.lower ^ right.lower));
      } else if (left.upper != right.upper) {
        common = std::countl_zero(left.upper ^ right.upper);
      } else {
        common = 64 + std::countl_zero(left.lower ^ right.lower);
      }
      lhs.c_val = static_cast<uint16_t>(
        std::min<idx_t>(common, std::min(lhs.c_val, rhs.c_val)));
      return NetworkOf(lhs);
    });
}

static void DifferenceFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  GenericExecutor::ExecuteBinary<INET_T, INET_T, PrimitiveType<int64_t>>(
    args.data[0], args.data[1], result, args.size(),
    [](INET_T lhs, INET_T rhs) -> PrimitiveType<int64_t> {
      if (lhs.a_val != rhs.a_val) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("cannot subtract inet values of different sizes"));
      }
      const auto type = static_cast<INET_IPAddressType>(lhs.a_val);
      const auto left = from_compatible_address(lhs.b_val, type);
      const auto right = from_compatible_address(rhs.b_val, type);
      const uint64_t borrow = left.lower < right.lower ? 1 : 0;
      const auto lower = static_cast<int64_t>(left.lower - right.lower);
      const uint64_t upper = left.upper - right.upper - borrow;
      if (upper != (lower < 0 ? std::numeric_limits<uint64_t>::max() : 0)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("result is out of range"));
      }
      return lower;
    });
}

static void AddReversedFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  GenericExecutor::ExecuteBinary<PrimitiveType<hugeint_t>, INET_T, INET_T>(
    args.data[0], args.data[1], result, args.size(),
    [](PrimitiveType<hugeint_t> lhs, INET_T rhs) -> INET_T {
      return AddImplementation(rhs, lhs.val);
    });
}

static void AppendCidrAbbrevV4(const uint8_t bytes[16], int bits,
                               std::string& out) {
  if (bits == 0) {
    out += '0';
  }
  idx_t at = 0;
  for (int b = bits / 8; b > 0; --b) {
    absl::StrAppend(&out, bytes[at++], b > 1 ? "." : "");
  }
  if (const int b = bits % 8; b > 0) {
    absl::StrAppend(&out, out.empty() ? "" : ".",
                    bytes[at] & (((1U << b) - 1) << (8 - b)));
  }
  absl::StrAppend(&out, "/", bits);
}

static void AppendCidrAbbrevV6(const uint8_t bytes[16], int bits,
                               std::string& out) {
  if (bits == 0) {
    out += "::/0";
    return;
  }
  uint8_t s[16] = {};
  const int length = (bits + 7) / 8;
  memcpy(s, bytes, length);
  if (const int b = bits % 8; b != 0) {
    s[length - 1] &= (uint8_t)(0xFF << (8 - b));
  }
  const int words = std::max((bits + 15) / 16, 2);
  int zero_start = 0;
  int zero_length = 0;
  int run_start = 0;
  int run_length = 0;
  for (int i = 0; i < words * 2; i += 2) {
    if ((s[i] | s[i + 1]) == 0) {
      if (run_length == 0) {
        run_start = i / 2;
      }
      ++run_length;
    } else if (run_length != 0 && zero_length < run_length) {
      zero_start = run_start;
      zero_length = run_length;
      run_length = 0;
    }
  }
  if (run_length != 0 && zero_length < run_length) {
    zero_start = run_start;
    zero_length = run_length;
  }
  const bool ipv4 =
    zero_length != words && zero_start == 0 &&
    (zero_length == 6 || (zero_length == 5 && s[10] == 0xFF && s[11] == 0xFF) ||
     (zero_length == 7 && s[14] != 0 && s[15] != 1));
  idx_t at = 0;
  for (int word = 0; word < words; ++word) {
    if (zero_length != 0 && word >= zero_start &&
        word < zero_start + zero_length) {
      absl::StrAppend(&out, word == zero_start ? ":" : "",
                      word == words - 1 ? ":" : "");
      at += 2;
      continue;
    }
    if (ipv4 && word > 5) {
      absl::StrAppend(&out, word == 6 ? ":" : ".", s[at++]);
      if (word != 7 || bits > 120) {
        absl::StrAppend(&out, ".", s[at++]);
      }
    } else {
      absl::StrAppend(&out, out.empty() ? "" : ":",
                      absl::Hex(s[at] * 256 + s[at + 1]));
      at += 2;
    }
  }
  absl::StrAppend(&out, "/", bits);
}

template<bool CIDR>
static void AbbrevFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  GenericExecutor::ExecuteUnary<INET_T, PrimitiveType<string_t>>(
    args.data[0], result, args.size(),
    [&](INET_T input) -> PrimitiveType<string_t> {
      INET_IPAddress inet;
      inet.type = static_cast<INET_IPAddressType>(input.a_val);
      inet.address = from_compatible_address(input.b_val, inet.type);
      inet.mask = input.c_val;
      if (!CIDR) {
        char buffer[64];
        return StringVector::AddString(
          result, buffer, ipaddress_to_string(&inet, buffer, sizeof(buffer)));
      }
      uint8_t bytes[16] = {};
      for (idx_t i = 0; i < 8; i++) {
        if (inet.type == INET_IP_ADDRESS_V6) {
          bytes[i] = static_cast<uint8_t>(inet.address.upper >> (56 - 8 * i));
          bytes[8 + i] =
            static_cast<uint8_t>(inet.address.lower >> (56 - 8 * i));
        } else if (i < 4) {
          bytes[i] = static_cast<uint8_t>(inet.address.lower >> (24 - 8 * i));
        }
      }
      std::string text;
      if (inet.type == INET_IP_ADDRESS_V6) {
        AppendCidrAbbrevV6(bytes, inet.mask, text);
      } else {
        AppendCidrAbbrevV4(bytes, inet.mask, text);
      }
      return StringVector::AddString(result, text);
    });
}

static constexpr idx_t INET_SORT_KEY_MALFORMED_SIZE =
  5 * sizeof(uint8_t) + sizeof(uhugeint_t) + sizeof(uint16_t);
static constexpr data_t INET_SORT_KEY_MALFORMED = 0xFF;

static bool IsInetSortKeyV4(uint8_t ip_type, hugeint_t compat_address) {
  return ip_type == INET_IP_ADDRESS_V4 && compat_address.upper == 0 &&
         compat_address.lower <= std::numeric_limits<uint32_t>::max();
}

static idx_t InetSortKeySize(uint8_t ip_type, hugeint_t compat_address) {
  if (ip_type == INET_IP_ADDRESS_V6) {
    return INET_SORT_KEY_V6_SIZE;
  }
  return IsInetSortKeyV4(ip_type, compat_address)
           ? INET_SORT_KEY_V4_SIZE
           : INET_SORT_KEY_MALFORMED_SIZE;
}

template<typename T>
static data_ptr_t AppendBigEndian(data_ptr_t out, T value) {
  absl::big_endian::Store(out, value);
  return out + sizeof(T);
}

static idx_t WriteMalformedInetSortKey(data_ptr_t out,
                                       optional_ptr<const uint8_t> ip_type,
                                       optional_ptr<const hugeint_t> address,
                                       optional_ptr<const uint16_t> mask) {
  auto pos = out;
  *pos++ = INET_SORT_KEY_MALFORMED;
  *pos++ = ip_type ? 1 : 0;
  *pos++ = ip_type ? *ip_type : 0;
  *pos++ = address ? 1 : 0;
  pos = AppendBigEndian(
    pos, address ? static_cast<uint64_t>(address->upper) : uint64_t(0));
  pos = AppendBigEndian(pos, address ? address->lower : uint64_t(0));
  *pos++ = mask ? 1 : 0;
  pos = AppendBigEndian(pos, mask ? *mask : uint16_t(0));
  return NumericCast<idx_t>(pos - out);
}

static idx_t WriteInetSortKey(data_ptr_t out, uint8_t ip_type,
                              hugeint_t compat_address, uint16_t mask) {
  INET_IPAddress inet;
  inet.type = static_cast<INET_IPAddressType>(ip_type);
  inet.address = from_compatible_address(compat_address, inet.type);
  inet.mask = mask;
  const bool is_v4 = IsInetSortKeyV4(ip_type, compat_address);
  if (!is_v4 && inet.type != INET_IP_ADDRESS_V6) {
    return WriteMalformedInetSortKey(out, &ip_type, &compat_address, &mask);
  }
  const auto host = ipaddress_host_mask(&inet);
  auto pos = out;
  *pos++ = ip_type;
  if (is_v4) {
    const auto address = static_cast<uint32_t>(inet.address.lower);
    pos = AppendBigEndian(pos, static_cast<uint32_t>(address & ~host.lower));
    pos = AppendBigEndian(pos, mask);
    pos = AppendBigEndian(pos, address);
  } else {
    pos = AppendBigEndian(pos, inet.address.upper & ~host.upper);
    pos = AppendBigEndian(pos, inet.address.lower & ~host.lower);
    pos = AppendBigEndian(pos, mask);
    pos = AppendBigEndian(pos, inet.address.upper);
    pos = AppendBigEndian(pos, inet.address.lower);
  }
  return NumericCast<idx_t>(pos - out);
}

static bool IsFlatWithoutNulls(const Vector& vector, idx_t count) {
  return vector.GetVectorType() == VectorType::FLAT_VECTOR &&
         FlatVector::Validity(vector).CheckAllValid(count);
}

static void WriteInetSortKey(VectorWriter<string_t>& writer, uint8_t ip_type,
                             hugeint_t compat_address, uint16_t mask) {
  auto& key = writer.WriteEmptyString(InetSortKeySize(ip_type, compat_address));
  const auto size = WriteInetSortKey(data_ptr_cast(key.GetDataWriteable()),
                                     ip_type, compat_address, mask);
  D_ASSERT(size == key.GetSize());
  (void)size;
  key.Finalize();
}

static void InetSortKeyFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  const auto count = args.size();
  auto& input = args.data[0];
  auto writer = FlatVector::Writer<string_t>(result, count);
  if (IsFlatWithoutNulls(input, count)) {
    const auto& children = StructVector::GetEntries(input);
    if (IsFlatWithoutNulls(children[INET_IP_TYPE_IDX], count) &&
        IsFlatWithoutNulls(children[INET_ADDRESS_IDX], count) &&
        IsFlatWithoutNulls(children[INET_MASK_IDX], count)) {
      const auto ip_type_in =
        FlatVector::GetData<uint8_t>(children[INET_IP_TYPE_IDX]);
      const auto address_in =
        FlatVector::GetData<hugeint_t>(children[INET_ADDRESS_IDX]);
      const auto mask_in =
        FlatVector::GetData<uint16_t>(children[INET_MASK_IDX]);
      for (idx_t i = 0; i < count; i++) {
        WriteInetSortKey(writer, ip_type_in[i], address_in[i], mask_in[i]);
      }
      return;
    }
  }
  auto entries = input.Values<VectorStructType<uint8_t, hugeint_t, uint16_t>>();
  for (const auto entry : entries) {
    if (!entry.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto ip_type = entry.GetChildValue<INET_IP_TYPE_IDX>();
    const auto address = entry.GetChildValue<INET_ADDRESS_IDX>();
    const auto mask = entry.GetChildValue<INET_MASK_IDX>();
    if (ip_type.IsValid() && address.IsValid() && mask.IsValid()) {
      WriteInetSortKey(writer, ip_type.GetValueUnsafe(),
                       address.GetValueUnsafe(), mask.GetValueUnsafe());
      continue;
    }
    const auto ip_type_value =
      ip_type.IsValid() ? ip_type.GetValueUnsafe() : uint8_t(0);
    const auto address_value =
      address.IsValid() ? address.GetValueUnsafe() : hugeint_t(0);
    const auto mask_value =
      mask.IsValid() ? mask.GetValueUnsafe() : uint16_t(0);
    auto& key = writer.WriteEmptyString(INET_SORT_KEY_MALFORMED_SIZE);
    WriteMalformedInetSortKey(data_ptr_cast(key.GetDataWriteable()),
                              ip_type.IsValid() ? &ip_type_value : nullptr,
                              address.IsValid() ? &address_value : nullptr,
                              mask.IsValid() ? &mask_value : nullptr);
    key.Finalize();
  }
}

static bool MatchesInetAndCidr(const LogicalType& left,
                               const LogicalType& right) {
  return (irs::pg::IsInet(left) && irs::pg::IsCidr(right)) ||
         (irs::pg::IsCidr(left) && irs::pg::IsInet(right));
}

static bool CombineInetAndCidr(LogicalTypeResolver&, const LogicalType&,
                               const LogicalType&, LogicalType& result) {
  result = irs::pg::INET();
  return true;
}

std::vector<std::string> GetInetCollationFunctions(ClientContext&,
                                                   const LogicalType& sql_type,
                                                   CollationType type) {
  if (type == CollationType::EQUALITY_COLLATIONS ||
      !irs::pg::IsInetOrCidr(sql_type)) {
    return {};
  }
  return {"inet_sort_key"};
}

static void HtmlEscapeFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(), [&](const string_t& input) {
      return EscapeHTML(result, input, HTML_QUOTE_ESCAPER);
    });
}

static void HtmlEscapeQuoteFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  BinaryExecutor::Execute<string_t, bool, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& input, bool input_quote) {
      return EscapeHTML(result, input,
                        input_quote ? HTML_QUOTE_ESCAPER : HTML_ESCAPER);
    });
}

static void HtmlUnescapeFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  std::string unescaped;
  bool reads_input = false;
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(), [&](const string_t& input) {
      if (const auto text = UnescapeHTML(result, input, unescaped)) {
        return *text;
      }
      reads_input |= !input.IsInlined();
      return input;
    });
  if (reads_input) {
    StringVector::AddHeapReference(result, args.data[0]);
  }
}

//----------------------------------------------------------------------------------------------------------------------
// EXTENSION ENTRY
//----------------------------------------------------------------------------------------------------------------------
void RegisterInet(BuiltinFunctions& loader) {
  const auto inet_type = irs::pg::INET();
  loader.AddType("inet", inet_type, irs::pg::kInet);
  const auto cidr_type = irs::pg::CIDR();
  loader.AddType("cidr", cidr_type, irs::pg::kCidr);

  // Register cast functions
  loader.AddCastFunction(inet_type, LogicalType::VARCHAR,
                         BoundCastInfo(InetToVarcharCast<true>));
  loader.AddCastFunction(LogicalType::VARCHAR, inet_type,
                         BoundCastInfo(VarcharToInetCast<false>));
  loader.AddCastFunction(cidr_type, LogicalType::VARCHAR,
                         BoundCastInfo(InetToVarcharCast<true>));
  loader.AddCastFunction(LogicalType::VARCHAR, cidr_type,
                         BoundCastInfo(VarcharToInetCast<true>));
  loader.AddCastFunction(cidr_type, inet_type, DefaultCasts::ReinterpretCast,
                         1);
  loader.AddCastFunction(inet_type, cidr_type, BoundCastInfo(InetToCidrCast));
  loader.AddCastFunction(inet_type, LogicalType::JSON(),
                         BoundCastInfo(InetToVarcharCast<false, true>));
  loader.AddCastFunction(cidr_type, LogicalType::JSON(),
                         BoundCastInfo(InetToVarcharCast<true, true>));
  loader.AddCombineTypesRule(
    CombineTypesRule{MatchesInetAndCidr, CombineInetAndCidr});
  for (const auto& source : {LogicalType::STRUCT({{"any", LogicalType::ANY}}),
                             LogicalType::TUPLE({LogicalType::ANY}),
                             LogicalType::JSON(), LogicalType::VARIANT()}) {
    loader.AddCastFunction(source, inet_type, BindStructToInetCast<false>);
    loader.AddCastFunction(source, cidr_type, BindStructToInetCast<true>);
  }

  // scalar functions
  loader.AddFunction(
    ScalarFunction("host", {inet_type}, LogicalType::VARCHAR, HostFunction));
  loader.AddFunction(ScalarFunction("family", {inet_type},
                                    LogicalType::UTINYINT, FamilyFunction));
  loader.AddFunction(
    ScalarFunction("netmask", {inet_type}, inet_type, NetmaskFunction));
  loader.AddFunction(
    ScalarFunction("network", {inet_type}, cidr_type, NetworkFunction));
  loader.AddFunction(
    ScalarFunction("broadcast", {inet_type}, inet_type, BroadcastFunction));
  ScalarFunction add_fun("+", {inet_type, LogicalType::HUGEINT}, inet_type,
                         AddFunction);
  add_fun.SetFallible();
  loader.AddFunction(add_fun);
  ScalarFunction subtract_fun("-", {inet_type, LogicalType::HUGEINT}, inet_type,
                              SubtractFunction);
  subtract_fun.SetFallible();
  loader.AddFunction(subtract_fun);
  loader.AddFunction(ScalarFunction(
    "<<=", {inet_type, inet_type}, LogicalType::BOOLEAN, ContainsLeftFunction));
  loader.AddFunction(
    ScalarFunction("subnet_contained_by_or_equals", {inet_type, inet_type},
                   LogicalType::BOOLEAN, ContainsLeftFunction));
  loader.AddFunction(ScalarFunction(">>=", {inet_type, inet_type},
                                    LogicalType::BOOLEAN,
                                    ContainsRightFunction));
  loader.AddFunction(
    ScalarFunction("subnet_contains_or_equals", {inet_type, inet_type},
                   LogicalType::BOOLEAN, ContainsRightFunction));
  loader.AddFunction(ScalarFunction("<<", {inet_type, inet_type},
                                    LogicalType::BOOLEAN,
                                    StrictlyContainedByFunction));
  loader.AddFunction(ScalarFunction(">>", {inet_type, inet_type},
                                    LogicalType::BOOLEAN,
                                    StrictlyContainsFunction));
  loader.AddFunction(ScalarFunction("&&", {inet_type, inet_type},
                                    LogicalType::BOOLEAN, OverlapsFunction));
  loader.AddFunction(
    ScalarFunction("~", {inet_type}, inet_type, BitwiseNotFunction));
  ScalarFunction and_fun("&", {inet_type, inet_type}, inet_type,
                         BitwiseBinaryFunction<true>);
  and_fun.SetFallible();
  loader.AddFunction(and_fun);
  ScalarFunction or_fun("|", {inet_type, inet_type}, inet_type,
                        BitwiseBinaryFunction<false>);
  or_fun.SetFallible();
  loader.AddFunction(or_fun);
  ScalarFunction add_reversed_fun("+", {LogicalType::HUGEINT, inet_type},
                                  inet_type, AddReversedFunction);
  add_reversed_fun.SetFallible();
  loader.AddFunction(add_reversed_fun);
  ScalarFunction difference_fun("-", {inet_type, inet_type},
                                LogicalType::BIGINT, DifferenceFunction);
  difference_fun.SetFallible();
  loader.AddFunction(difference_fun);
  loader.AddFunction(ScalarFunction("masklen", {inet_type},
                                    LogicalType::INTEGER, MasklenFunction));
  loader.AddFunction(
    ScalarFunction("hostmask", {inet_type}, inet_type, HostmaskFunction));
  ScalarFunctionSet set_masklen("set_masklen");
  ScalarFunction set_inet_masklen({inet_type, LogicalType::INTEGER}, inet_type,
                                  SetMasklenFunction<false>);
  set_inet_masklen.SetFallible();
  set_masklen.AddFunction(set_inet_masklen);
  ScalarFunction set_cidr_masklen({cidr_type, LogicalType::INTEGER}, cidr_type,
                                  SetMasklenFunction<true>);
  set_cidr_masklen.SetFallible();
  set_masklen.AddFunction(set_cidr_masklen);
  loader.AddFunction(set_masklen);
  ScalarFunctionSet abbrev("abbrev");
  abbrev.AddFunction(
    ScalarFunction({inet_type}, LogicalType::VARCHAR, AbbrevFunction<false>));
  abbrev.AddFunction(
    ScalarFunction({cidr_type}, LogicalType::VARCHAR, AbbrevFunction<true>));
  loader.AddFunction(abbrev);
  loader.AddFunction(ScalarFunction("inet_same_family", {inet_type, inet_type},
                                    LogicalType::BOOLEAN, SameFamilyFunction));
  ScalarFunction merge_fun("inet_merge", {inet_type, inet_type}, cidr_type,
                           MergeFunction);
  merge_fun.SetFallible();
  loader.AddFunction(merge_fun);
  loader.AddFunction(ScalarFunction("inet_sort_key", {inet_type},
                                    LogicalType::BLOB, InetSortKeyFunction));

  ScalarFunctionSet html_escape("html_escape");
  html_escape.AddFunction(ScalarFunction(
    {LogicalType::VARCHAR}, LogicalType::VARCHAR, HtmlEscapeFunction));
  html_escape.AddFunction(
    ScalarFunction({LogicalType::VARCHAR, LogicalType::BOOLEAN},
                   LogicalType::VARCHAR, HtmlEscapeQuoteFunction));
  loader.AddFunction(html_escape);
  loader.AddFunction(ScalarFunction("html_unescape", {LogicalType::VARCHAR},
                                    LogicalType::VARCHAR,
                                    HtmlUnescapeFunction));
}

}  // namespace duckdb
