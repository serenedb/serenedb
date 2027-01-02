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

#pragma once

#include <absl/base/attributes.h>
#include <absl/hash/hash.h>

#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/oid.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class Value;
class Vector;
class ClientContext;
class CoordinateReferenceSystem;

struct string_t;  // NOLINT: mimic std casing

template<typename T>
using child_list_t = std::vector<std::pair<Identifier, T>>;

template<typename... Args>
struct VectorStructType;

template<typename T>
struct VectorListType;

//! Marker type selecting the VARIANT specialization of VectorIterator (see
//! variant_iterator.hpp)
struct VectorVariantType;

struct list_entry_t {  // NOLINT: mimic std casing
  list_entry_t() = default;
  list_entry_t(uint64_t offset, uint64_t length)
    : offset(offset), length(length) {}
  bool operator==(const list_entry_t& other) const = default;

  uint64_t offset;
  uint64_t length;
};

using union_tag_t = uint8_t;

//===--------------------------------------------------------------------===//
// Internal Types
//===--------------------------------------------------------------------===//

// taken from arrow's type.h
enum class PhysicalType : uint8_t {
  ///// A NULL type having no physical storage
  // NA = 0,

  /// Boolean as 8 bit "bool" value
  BOOL = 1,

  /// Unsigned 8-bit little-endian integer
  UINT8 = 2,

  /// Signed 8-bit little-endian integer
  INT8 = 3,

  /// Unsigned 16-bit little-endian integer
  UINT16 = 4,

  /// Signed 16-bit little-endian integer
  INT16 = 5,

  /// Unsigned 32-bit little-endian integer
  UINT32 = 6,

  /// Signed 32-bit little-endian integer
  INT32 = 7,

  /// Unsigned 64-bit little-endian integer
  UINT64 = 8,

  /// Signed 64-bit little-endian integer
  INT64 = 9,

  ///// 2-byte floating point value
  // HALF_FLOAT = 10,

  /// 4-byte floating point value
  FLOAT = 11,

  /// 8-byte floating point value
  DOUBLE = 12,

  ///// UTF8 variable-length string as List<Char>
  // STRING = 13,

  ///// Variable-length bytes (no guarantee of UTF8-ness)
  // BINARY = 14,

  ///// Fixed-size binary. Each value occupies the same number of bytes
  // FIXED_SIZE_BINARY = 15,

  ///// int32_t days since the UNIX epoch
  // DATE32 = 16,

  ///// int64_t milliseconds since the UNIX epoch
  // DATE64 = 17,

  ///// Exact timestamp encoded with int64 since UNIX epoch
  ///// Default unit millisecond
  // TIMESTAMP = 18,

  ///// Time as signed 32-bit integer, representing either seconds or
  ///// milliseconds since midnight
  // TIME32 = 19,

  ///// Time as signed 64-bit integer, representing either microseconds or
  ///// nanoseconds since midnight
  // TIME64 = 20,

  /// YEAR_MONTH or DAY_TIME interval in SQL style
  INTERVAL = 21,

  /// Precision- and scale-based decimal type. Storage type depends on the
  /// parameters.
  // DECIMAL = 22,

  /// A list of some logical data type
  LIST = 23,

  /// Struct of logical types
  STRUCT = 24,

  ///// Unions of logical types
  // UNION = 25,

  ///// Dictionary-encoded type, also called "categorical" or "factor"
  ///// in other programming languages. Holds the dictionary value
  ///// type but not the dictionary itself, which is part of the
  ///// ArrayData struct
  // DICTIONARY = 26,

  ///// Custom data type, implemented by user
  // EXTENSION = 28,

  ///// Array with fixed length of some logical type (a fixed-size list)
  ARRAY = 29,

  ///// Measure of elapsed time in either seconds, milliseconds, microseconds
  ///// or nanoseconds.
  // DURATION = 30,

  ///// Like STRING, but with 64-bit offsets
  // LARGE_STRING = 31,

  ///// Like BINARY, but with 64-bit offsets
  // LARGE_BINARY = 32,

  ///// Like LIST, but with 64-bit offsets
  // LARGE_LIST = 33,

  /// DuckDB Extensions
  VARCHAR = 200,  // our own string representation, different from STRING and
                  // LARGE_STRING above
  UINT128 = 203,  // 128-bit unsigned integers
  INT128 = 204,   // 128-bit integers
  UNKNOWN = 205,  // Unknown physical type of user defined types
  /// Boolean as 1 bit, LSB bit-packed ordering
  BIT = 206,

  INVALID = 255,
};

//===--------------------------------------------------------------------===//
// SQL Types
//===--------------------------------------------------------------------===//
enum class LogicalTypeId : uint8_t {
  INVALID = 0,
  SQLNULL = 1, /* NULL type, used for constant NULL */
  UNKNOWN = 2, /* unknown type, used for parameter expressions */
  ANY = 3, /* ANY type, used for functions that accept any type as parameter */
  UNBOUND = 4, /* A parsed but unbound type, used during query planning */

  // A "template" type functions as a "placeholder" type for function arguments
  // and return types. Templates only exist during the binding phase, in the
  // scope of a function, and are replaced with concrete types before execution.
  // When defining a template, you provide a name to distinguish between
  // different template types, specifying to the binder that they dont need to
  // resolve to the same concrete type. Two templates with the same name are
  // always resolved to the same concrete type.
  TEMPLATE = 5,

  TYPE = 6, /* Type type, used for type parameters */

  BOOLEAN = 10,
  TINYINT = 11,
  SMALLINT = 12,
  INTEGER = 13,
  BIGINT = 14,
  DATE = 15,
  TIME = 16,
  TIMESTAMP_SEC = 17,
  TIMESTAMP_MS = 18,
  TIMESTAMP = 19,  //! us
  TIMESTAMP_NS = 20,
  DECIMAL = 21,
  FLOAT = 22,
  DOUBLE = 23,
  CHAR = 24,
  VARCHAR = 25,
  BLOB = 26,
  INTERVAL = 27,
  UTINYINT = 28,
  USMALLINT = 29,
  UINTEGER = 30,
  UBIGINT = 31,
  TIMESTAMP_TZ = 32,
  TIMESTAMP_TZ_NS = 33,
  TIME_TZ = 34,
  TIME_NS = 35,
  BIT = 36,
  STRING_LITERAL = 37,  /* string literals, used for constant strings - only
                           exists while binding */
  INTEGER_LITERAL = 38, /* integer literals, used for constant integers - only
                           exists while binding */
  BIGNUM = 39,
  UHUGEINT = 49,
  HUGEINT = 50,
  POINTER = 51,
  VALIDITY = 53,
  UUID = 54,

  GEOMETRY = 60,
  GEOGRAPHY = 61,

  STRUCT = 100,
  LIST = 101,
  MAP = 102,
  TABLE = 103,
  ENUM = 104,
  LAMBDA = 106,
  UNION = 107,
  ARRAY = 108,
  VARIANT = 109,
  TUPLE =
    110, /* unnamed struct - shares the physical representation of STRUCT */
};

struct ExtensionTypeInfo;
struct LogicalType;

//! The kind of a LogicalTypeInfo
enum class LogicalTypeInfoType : uint8_t {
  INVALID_TYPE_INFO = 0,
  GENERIC_TYPE_INFO = 1,
  DECIMAL_TYPE_INFO = 2,
  STRING_TYPE_INFO = 3,
  LIST_TYPE_INFO = 4,
  STRUCT_TYPE_INFO = 5,
  ENUM_TYPE_INFO = 6,
  UNBOUND_TYPE_INFO = 7,
  ARRAY_TYPE_INFO = 9,
  ANY_TYPE_INFO = 10,
  INTEGER_LITERAL_TYPE_INFO = 11,
  TEMPLATE_TYPE_INFO = 12,
  GEO_TYPE_INFO = 13,
};

//! The intrusively ref-counted data behind a LogicalType. Types without
//! parameters use an INVALID_TYPE_INFO. Once adopted by a LogicalType the info
//! is shared and only ever accessed as const.
struct LogicalTypeInfo {
  explicit LogicalTypeInfo(LogicalTypeInfoType type) noexcept;
  virtual ~LogicalTypeInfo();

  // the 1-byte fields and the flags fill a word with the ref count, and the
  // hash one with the three oids, so nothing is padded
  const LogicalTypeInfoType type;

 private:
  friend struct LogicalType;
  //! The id, physical type and hash of the LogicalType that owns this info -
  //! set when a LogicalType adopts it
  LogicalTypeId id = LogicalTypeId::INVALID;
  PhysicalType physical_type = PhysicalType::INVALID;
  //! Immortal infos (e.g. the one behind LogicalType::INTEGER) are shared
  //! without ref-counting and never freed.
  bool immortal : 1 = false;

 public:
  bool is_domain : 1 = false;

 private:
  //! Atomic intrusive ref-count
  mutable std::atomic<uint32_t> ref_count{0};
  uint32_t hash = 0;

 public:
  sdb::catalog::Oid oid = 0;
  sdb::catalog::Oid array_oid = 0;
  sdb::catalog::Oid server = 0;
  std::string name;
  std::unique_ptr<const LogicalType> base;
  std::unique_ptr<ExtensionTypeInfo> extension_info;

 protected:
  // copy  constructor (protected)
  LogicalTypeInfo(const LogicalTypeInfo& other);

 private:
  void Destroy() const noexcept;

 public:
  LogicalTypeInfo& operator=(const LogicalTypeInfo& other) = delete;

  inline void AddRef() const {
    if (immortal) {
      return;
    }
    [[maybe_unused]] auto previous =
      ref_count.fetch_add(1, std::memory_order_relaxed);
    D_ASSERT(previous < std::numeric_limits<uint32_t>::max());
  }
  inline void Release() const {
    if (immortal) {
      return;
    }
    auto previous = ref_count.fetch_sub(1, std::memory_order_acq_rel);
    D_ASSERT(previous > 0);
    if (previous == 1) {
      Destroy();
    }
  }

  bool Equals(const LogicalTypeInfo& other) const;

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  //! Creates an unshared copy of the info - nested types are shared with the
  //! original
  virtual std::unique_ptr<LogicalTypeInfo> Copy() const {
    return std::unique_ptr<LogicalTypeInfo>(new LogicalTypeInfo(*this));
  }
  virtual std::string ToString() const { return {}; }
  void CopyBaseInfo(LogicalTypeInfo& target) const;

 protected:
  virtual bool EqualsInternal(const LogicalTypeInfo* other_p) const;
};

struct LogicalType {
  LogicalType() : LogicalType(LogicalTypeId::INVALID) {}
  LogicalType(LogicalTypeId
                id);  // NOLINT: Allow implicit conversion from `LogicalTypeId`
  LogicalType(LogicalTypeId id, std::unique_ptr<LogicalTypeInfo> type_info);
  LogicalType(const LogicalType& other) : type_info_(other.type_info_) {
    type_info_.get().AddRef();
  }
  LogicalType(LogicalType&& other) noexcept;

  ~LogicalType() { type_info_.get().Release(); }

  inline LogicalTypeId id() const {  // NOLINT: mimic std casing
    return type_info_.get().id;
  }
  PhysicalType InternalType() const { return type_info_.get().physical_type; }
  //! The type info - always present, of type INVALID_TYPE_INFO for types
  //! without parameters
  const LogicalTypeInfo& GetTypeInfo() const { return type_info_.get(); }
  inline bool IsNested() const {
    auto internal = InternalType();
    if (internal == PhysicalType::STRUCT) {
      return true;
    }
    if (internal == PhysicalType::LIST) {
      return true;
    }
    if (internal == PhysicalType::ARRAY) {
      return true;
    }
    return false;
  }
  bool IsUnknown() const { return id() == LogicalTypeId::UNKNOWN; }
  bool IsUnbound() const { return id() == LogicalTypeId::UNBOUND; }
  //! Whether this type carries the type info its id is parameterized by (e.g.
  //! the child type of a LIST). Does not look at child types - false for a bare
  //! LogicalTypeId::LIST, true for LIST(ANY).
  bool HasParameters() const;

  //! Copies the logical type, making a new (unshared) LogicalTypeInfo
  LogicalType Copy() const;

  bool EqualTypeInfo(const LogicalType& rhs) const;

  // copy assignment
  inline LogicalType& operator=(const LogicalType& other) {
    const auto info = other.type_info_;
    info.get().AddRef();
    type_info_.get().Release();
    type_info_ = info;
    return *this;
  }
  // move assignment
  LogicalType& operator=(LogicalType&& other) noexcept {
    std::swap(type_info_, other.type_info_);
    return *this;
  }

  bool operator==(const LogicalType& rhs) const;
  bool IsSame(const LogicalType& other) const noexcept {
    return &GetTypeInfo() == &other.GetTypeInfo();
  }
  //! Logical type equality including collations in this type and its children.
  bool EqualsIncludingCollation(const LogicalType& rhs) const;

  void Serialize(Serializer& serializer) const;
  static LogicalType Deserialize(Deserializer& deserializer);

  std::string ToString() const;
  static LogicalType FromText(std::string_view text);

  static constexpr bool IsSigned(LogicalTypeId id) {
    return id == LogicalTypeId::TINYINT || id == LogicalTypeId::SMALLINT ||
           id == LogicalTypeId::INTEGER || id == LogicalTypeId::BIGINT ||
           id == LogicalTypeId::HUGEINT;
  }
  static constexpr bool IsUnsigned(LogicalTypeId id) {
    return id == LogicalTypeId::UTINYINT || id == LogicalTypeId::USMALLINT ||
           id == LogicalTypeId::UINTEGER || id == LogicalTypeId::UBIGINT ||
           id == LogicalTypeId::UHUGEINT;
  }
  static constexpr bool Is128Bit(LogicalTypeId id) {
    return id == LogicalTypeId::HUGEINT || id == LogicalTypeId::UHUGEINT;
  }
  static constexpr bool IsIntegral(LogicalTypeId id) {
    return IsSigned(id) || IsUnsigned(id);
  }
  static constexpr bool IsFloating(LogicalTypeId id) {
    return id == LogicalTypeId::FLOAT || id == LogicalTypeId::DOUBLE;
  }
  static constexpr bool IsNumeric(LogicalTypeId id) {
    return IsIntegral(id) || IsFloating(id) || id == LogicalTypeId::DECIMAL;
  }
  static constexpr bool IsTimestamp(LogicalTypeId id) {
    return id == LogicalTypeId::TIMESTAMP ||
           id == LogicalTypeId::TIMESTAMP_SEC ||
           id == LogicalTypeId::TIMESTAMP_MS ||
           id == LogicalTypeId::TIMESTAMP_NS ||
           id == LogicalTypeId::TIMESTAMP_TZ ||
           id == LogicalTypeId::TIMESTAMP_TZ_NS;
  }
  static constexpr bool IsTemporal(LogicalTypeId id) {
    return IsTimestamp(id) || id == LogicalTypeId::DATE ||
           id == LogicalTypeId::TIME || id == LogicalTypeId::TIME_NS ||
           id == LogicalTypeId::TIME_TZ;
  }
  bool IsSigned() const { return IsSigned(id()); }
  bool IsUnsigned() const { return IsUnsigned(id()); }
  bool IsIntegral() const { return IsIntegral(id()); }
  bool IsFloating() const { return IsFloating(id()); }
  bool IsNumeric() const { return IsNumeric(id()); }
  bool IsTimestamp() const { return IsTimestamp(id()); }
  bool IsTemporal() const { return IsTemporal(id()); }

  template<typename H>
  friend H AbslHashValue(H state, const LogicalType& type) {
    return H::combine(std::move(state), type.type_info_.get().hash);
  }

  bool IsNamed() const {
    auto& info = type_info_.get();
    return info.oid != 0 || info.server != 0;
  }
  sdb::catalog::Oid Oid() const { return type_info_.get().oid; }
  sdb::catalog::Oid ArrayOid() const { return type_info_.get().array_oid; }
  const std::string& Name() const { return type_info_.get().name; }
  bool HasBase() const { return static_cast<bool>(type_info_.get().base); }
  bool IsDomain() const { return type_info_.get().is_domain; }
  sdb::catalog::Oid BaseOid() const {
    auto& info = type_info_.get();
    return info.base ? info.base->Oid() : info.oid;
  }
  bool HasSameName(const LogicalType& other) const {
    auto& info = type_info_.get();
    auto& other_info = other.type_info_.get();
    return info.oid == other_info.oid && info.server == other_info.server &&
           (info.server == 0 || info.name == other_info.name);
  }
  bool ContainsNamed() const;
  bool ContainsDomain() const;
  LogicalType WithOid(sdb::catalog::Oid oid, std::string name,
                      sdb::catalog::Oid array_oid = 0) const;
  LogicalType WithServer(sdb::catalog::Oid server, std::string name) const;
  LogicalType Derive(sdb::catalog::Oid oid, std::string name,
                     sdb::catalog::Oid array_oid, bool is_domain) const;
  LogicalType Base() const;
  LogicalType WithBases() const;
  LogicalType WithoutName() const;
  static LogicalType Builtin(const LogicalType& structure,
                             sdb::catalog::Oid oid, std::string name);

  bool HasExtensionInfo() const {
    return type_info_.get().extension_info != nullptr;
  }
  optional_ptr<const ExtensionTypeInfo> GetExtensionInfo() const {
    return type_info_.get().extension_info.get();
  }
  //! Returns a copy of this type with "info" as its extension info - never
  //! modifies types that share our type info
  LogicalType WithExtensionInfo(std::unique_ptr<ExtensionTypeInfo> info) const;

  //! Returns the maximum logical type when combining the two types - or throws
  //! an exception if combining is not possible
  static LogicalType MaxLogicalType(ClientContext& context,
                                    const LogicalType& left,
                                    const LogicalType& right);
  static bool TryGetMaxLogicalType(ClientContext& context,
                                   const LogicalType& left,
                                   const LogicalType& right,
                                   LogicalType& result);
  static bool DefaultTryGetMaxLogicalType(const LogicalType& left,
                                          const LogicalType& right,
                                          LogicalType& result);
  //! Forcibly returns a maximum logical type - similar to MaxLogicalType but
  //! never throws. As a fallback either left or right are returned.
  static LogicalType ForceMaxLogicalType(ClientContext& context,
                                         const LogicalType& left,
                                         const LogicalType& right);
  //! Variant of ForceMaxLogicalType for call-sites that have no ClientContext
  //! available; uses only the built-in CastRules (no extension-registered
  //! casts).
  static LogicalType DefaultForceMaxLogicalType(const LogicalType& left,
                                                const LogicalType& right);
  //! Normalize a type - removing literals
  static LogicalType NormalizeType(const LogicalType& type);
  //! Nested type children with Parquet style names
  static child_list_t<LogicalType> GetNamedChildTypes(const LogicalType& type);
  //! Rebuild a nested type with new children
  static LogicalType ConstructNestedType(const LogicalType& type,
                                         child_list_t<LogicalType> children);

  //! Gets the decimal properties of a numeric type. Fails if the type is not
  //! numeric.
  bool GetDecimalProperties(uint8_t& width, uint8_t& scale) const;

  void Verify() const;

  bool IsValid() const {
    return id() != LogicalTypeId::INVALID && id() != LogicalTypeId::UNKNOWN;
  }
  bool IsComplete() const;
  bool IsTemplated() const;

 private:
  //! Takes over a reference to "type_info"
  explicit LogicalType(const LogicalTypeInfo& type_info)
    : type_info_(type_info) {}

  std::reference_wrapper<const LogicalTypeInfo>
    type_info_;  // NOLINT: allow this naming for legacy reasons

 private:
  //! The immortal type info of a type without parameters - created once per id
  static const LogicalTypeInfo& GetBuiltinTypeInfo(LogicalTypeId id);
  //! The builtin info for an id, or nullptr for an invalid id - creating the
  //! builtins never allocates, so cannot fail
  static const LogicalTypeInfo* TryGetBuiltinTypeInfo(
    LogicalTypeId id) noexcept;
  //! Takes ownership of a new info for a type with the given id - or returns
  //! the builtin info if there is none
  static const LogicalTypeInfo& AdoptNewTypeInfo(
    LogicalTypeId id, std::unique_ptr<LogicalTypeInfo> type_info);
  //! Creates a type whose info is never ref-counted or freed - for types that
  //! are built once and shared
  static LogicalType CreateImmortal(LogicalTypeId id,
                                    std::unique_ptr<LogicalTypeInfo> type_info);

 public:
  static constexpr const LogicalTypeId SQLNULL = LogicalTypeId::SQLNULL;
  static constexpr const LogicalTypeId UNKNOWN = LogicalTypeId::UNKNOWN;
  static constexpr const LogicalTypeId BOOLEAN = LogicalTypeId::BOOLEAN;
  static constexpr const LogicalTypeId TINYINT = LogicalTypeId::TINYINT;
  static constexpr const LogicalTypeId UTINYINT = LogicalTypeId::UTINYINT;
  static constexpr const LogicalTypeId SMALLINT = LogicalTypeId::SMALLINT;
  static constexpr const LogicalTypeId USMALLINT = LogicalTypeId::USMALLINT;
  static constexpr const LogicalTypeId INTEGER = LogicalTypeId::INTEGER;
  static constexpr const LogicalTypeId UINTEGER = LogicalTypeId::UINTEGER;
  static constexpr const LogicalTypeId BIGINT = LogicalTypeId::BIGINT;
  static constexpr const LogicalTypeId UBIGINT = LogicalTypeId::UBIGINT;
  static constexpr const LogicalTypeId FLOAT = LogicalTypeId::FLOAT;
  static constexpr const LogicalTypeId DOUBLE = LogicalTypeId::DOUBLE;
  static constexpr const LogicalTypeId DATE = LogicalTypeId::DATE;
  static constexpr const LogicalTypeId TIMESTAMP = LogicalTypeId::TIMESTAMP;
  static constexpr const LogicalTypeId TIMESTAMP_S =
    LogicalTypeId::TIMESTAMP_SEC;
  static constexpr const LogicalTypeId TIMESTAMP_MS =
    LogicalTypeId::TIMESTAMP_MS;
  static constexpr const LogicalTypeId TIMESTAMP_NS =
    LogicalTypeId::TIMESTAMP_NS;
  static constexpr const LogicalTypeId TIME = LogicalTypeId::TIME;
  static constexpr const LogicalTypeId TIME_NS = LogicalTypeId::TIME_NS;
  static constexpr const LogicalTypeId TIMESTAMP_TZ =
    LogicalTypeId::TIMESTAMP_TZ;
  static constexpr const LogicalTypeId TIMESTAMP_TZ_NS =
    LogicalTypeId::TIMESTAMP_TZ_NS;
  static constexpr const LogicalTypeId TIME_TZ = LogicalTypeId::TIME_TZ;
  static constexpr const LogicalTypeId VARCHAR = LogicalTypeId::VARCHAR;
  static constexpr const LogicalTypeId ANY = LogicalTypeId::ANY;
  static constexpr const LogicalTypeId BLOB = LogicalTypeId::BLOB;
  static constexpr const LogicalTypeId BIT = LogicalTypeId::BIT;
  static constexpr const LogicalTypeId BIGNUM = LogicalTypeId::BIGNUM;

  static constexpr const LogicalTypeId INTERVAL = LogicalTypeId::INTERVAL;
  static constexpr const LogicalTypeId HUGEINT = LogicalTypeId::HUGEINT;
  static constexpr const LogicalTypeId UHUGEINT = LogicalTypeId::UHUGEINT;
  static constexpr const LogicalTypeId UUID = LogicalTypeId::UUID;
  static constexpr const LogicalTypeId HASH = LogicalTypeId::UBIGINT;
  static constexpr const LogicalTypeId POINTER = LogicalTypeId::POINTER;
  static constexpr const LogicalTypeId TABLE = LogicalTypeId::TABLE;
  static constexpr const LogicalTypeId LAMBDA = LogicalTypeId::LAMBDA;
  static constexpr const LogicalTypeId INVALID = LogicalTypeId::INVALID;
  static constexpr const LogicalTypeId ROW_TYPE = LogicalTypeId::BIGINT;

  // explicitly allowing these functions to be capitalized to be in-line with
  // the remaining functions
  static LogicalType DECIMAL(uint8_t width, uint8_t scale);     // NOLINT
  static LogicalType VARCHAR_COLLATION(std::string collation);  // NOLINT
  static LogicalType VARCHAR_COLLATION(const LogicalType& base,
                                       std::string_view collation);  // NOLINT
  static LogicalType LIST(LogicalType child);                        // NOLINT
  static LogicalType STRUCT(child_list_t<LogicalType> children);     // NOLINT
  //! Unnamed struct - shares the physical representation of STRUCT but is a
  //! distinct logical type
  static LogicalType TUPLE(child_list_t<LogicalType> children);     // NOLINT
  static LogicalType TUPLE(std::vector<LogicalType> children);      // NOLINT
  static LogicalType MAP(const LogicalType& child);                 // NOLINT
  static LogicalType MAP(LogicalType key, LogicalType value);       // NOLINT
  static LogicalType UNION(child_list_t<LogicalType> members);      // NOLINT
  static LogicalType ARRAY(LogicalType child, optional_idx index);  // NOLINT
  static LogicalType ENUM(const Vector& ordered_data, idx_t size);  // NOLINT
  static LogicalType ENUM(std::span<const std::string_view> labels);
  static LogicalType GEOMETRY() { return LogicalType(LogicalTypeId::GEOMETRY); }
  static LogicalType GEOMETRY(std::string_view crs);
  static LogicalType GEOMETRY(const CoordinateReferenceSystem& crs);
  static LogicalType GEOGRAPHY();  // NOLINT
  // ANY but with special rules (default is LogicalType::ANY, 5)
  static LogicalType ANY_PARAMS(LogicalType target,
                                idx_t cast_score = 5);   // NOLINT
  static LogicalType TEMPLATE(const std::string& name);  // NOLINT
  static LogicalType VARIANT();                          // NOLINT
  //! Integer literal of the specified value
  static LogicalType INTEGER_LITERAL(const Value& constant);  // NOLINT
  static LogicalType TYPE() { return LogicalType(LogicalTypeId::TYPE); }
  //! A list of all NUMERIC types (integral and floating point types)
  static const std::vector<LogicalType> Numeric();
  //! A list of all INTEGRAL types
  static const std::vector<LogicalType> Integral();
  //! A list of all REAL types
  static const std::vector<LogicalType> Real();
  //! A list of ALL SQL types
  static const std::vector<LogicalType> AllTypes();

 public:
  //! The JSON type lives in the JSON extension, but we need to define this here
  //! for special handling
  static constexpr auto JSON_TYPE_NAME = "JSON";
  static LogicalType JSON();  // NOLINT
  bool IsJSONType() const { return BaseOid() == sdb::catalog::kJsonType; }
  bool IsAggregateState() const {
    return Oid() == sdb::catalog::kAggregateStateType;
  }
};

struct DecimalType {
  static uint8_t GetWidth(const LogicalType& type);
  static uint8_t GetScale(const LogicalType& type);
  static uint8_t MaxWidth();
};

struct StringType {
  static std::string_view GetCollation(
    const LogicalType& type ABSL_ATTRIBUTE_LIFETIME_BOUND);
};

struct ListType {
  static const LogicalType& GetChildType(const LogicalType& type);
};

struct EnumType {
  static int64_t GetPos(const LogicalType& type, const string_t& key);
  static const Vector& GetValuesInsertOrder(const LogicalType& type);
  static idx_t GetSize(const LogicalType& type);
  static bool HaveSameLabels(const LogicalType& left, const LogicalType& right);
  static uint32_t GetLayout(const LogicalType& type);
  static LogicalType WithLayout(const LogicalType& type, uint32_t layout);
  static const std::string GetValue(const Value& val);
  static PhysicalType GetPhysicalType(const LogicalType& type);
  static string_t GetString(const LogicalType& type, idx_t pos);
};

struct StructType {
  static const child_list_t<LogicalType>& GetChildTypes(
    const LogicalType& type);
  static const LogicalType& GetChildType(const LogicalType& type, idx_t index);
  static const Identifier& GetChildName(const LogicalType& type, idx_t index);
  static idx_t GetChildIndexUnsafe(const LogicalType& type,
                                   const std::string& name);
  static idx_t GetChildCount(const LogicalType& type) {
    return StructType::GetChildTypes(type).size();
  }
  //! Whether the type is an unnamed struct, i.e. a TUPLE
  static bool IsUnnamed(const LogicalType& type) {
    return type.id() == LogicalTypeId::TUPLE;
  }
  //! Whether all (and at least one) of the children are unnamed -
  //! LogicalType::STRUCT turns these into a TUPLE
  static bool AllUnnamed(
    std::span<const std::pair<Identifier, LogicalType>> children);
  //! Whether the type is backed by StructTypeInfo and laid out as a struct
  //! (STRUCT or TUPLE)
  static bool IsStruct(const LogicalType& type) {
    return StructType::IsStruct(type.id());
  }
  static bool IsStruct(LogicalTypeId id) {
    return id == LogicalTypeId::STRUCT || id == LogicalTypeId::TUPLE;
  }
};

//! Helpers for the unnamed-struct TUPLE type. A TUPLE has no member names; when
//! a name is required (e.g. when converting to a format that mandates field
//! names), positional names "element1", "element2", ... are synthesized -
//! matching the names produced by UNNEST of a struct.
struct TupleType {
  //! The synthesized positional name for the i-th (0-based) member: "element1",
  //! "element2", ...
  static std::string GetChildName(idx_t index) {
    return absl::StrCat("element", index + 1);
  }
  //! Returns the child types of a struct-like type, with synthesized names for
  //! any unnamed (empty-named) members. Members that already have a name keep
  //! it.
  static child_list_t<LogicalType> NamedChildren(const LogicalType& type);
};

struct MapType {
  static const LogicalType& KeyType(const LogicalType& type);
  static const LogicalType& ValueType(const LogicalType& type);
};

struct UnionType {
  static constexpr idx_t MAX_UNION_MEMBERS = 255;
  static idx_t GetMemberCount(const LogicalType& type);
  static const LogicalType& GetMemberType(const LogicalType& type, idx_t index);
  static const Identifier& GetMemberName(const LogicalType& type, idx_t index);
  static const child_list_t<LogicalType> CopyMemberTypes(
    const LogicalType& type);
};

struct ArrayType {
  static const LogicalType& GetChildType(const LogicalType& type);
  static idx_t GetSize(const LogicalType& type);
  static bool IsAnySize(const LogicalType& type);
  static constexpr idx_t MAX_ARRAY_SIZE = 100000;  // 100k for now
  //! Recursively replace all ARRAY types to LIST types within the given type
  static LogicalType ConvertToList(const LogicalType& type);
  static LogicalType ConvertDimensionsToList(const LogicalType& type);
};

//! The child type of a LIST or ARRAY
const LogicalType& ListOrArrayChildType(const LogicalType& type);

struct AnyType {
  static LogicalType GetTargetType(const LogicalType& type);
  static idx_t GetCastScore(const LogicalType& type);
};

struct IntegerLiteral {
  static const Value& GetValue(const LogicalType& type);
  //! Returns the type that this integer literal "prefers"
  static const LogicalType& GetType(const LogicalType& type);
};

struct TemplateType {
  // Get the name of the template type
  static const std::string& GetName(const LogicalType& type);
};

struct GeoType {
  static constexpr bool IsGeo(LogicalTypeId id) {
    return id == LogicalTypeId::GEOMETRY || id == LogicalTypeId::GEOGRAPHY;
  }
  static bool IsGeo(const LogicalType& type) { return IsGeo(type.id()); }
  static LogicalType WithCRS(const LogicalType& type,
                             const CoordinateReferenceSystem& crs);
  static std::string FlawOfSrid(int64_t srid);
  static LogicalType WithSrid(const LogicalType& type, int64_t srid);
  static bool NamesCRS(const LogicalType& type);
  static bool FixesSrid(const LogicalType& type);
  static const CoordinateReferenceSystem* GetCRS(const LogicalType& type);
  static uint32_t GetSrid(const LogicalType& type);

  static LogicalType WithShape(const LogicalType& type,
                               std::optional<GeometryShape> shape);
  static std::optional<GeometryShape> GetShape(const LogicalType& type);
  static std::optional<GeometryShape> ParseShape(std::string_view name);
  static std::string ShapeName(const GeometryShape& shape);

  static constexpr uint32_t kMostSrid = 999999;
  static int32_t GetTypmod(const LogicalType& type);
  static GeometryShape ShapeOfTypmod(int32_t typmod);
  static uint32_t SridOfTypmod(int32_t typmod);
  static std::string TypmodName(int32_t typmod);
};

//! The PhysicalType used by the row identifiers column
extern const PhysicalType ROW_TYPE;
idx_t GetTypeIdSize(PhysicalType type);
bool TypeIsConstantSize(PhysicalType type);
idx_t VectorRowBytes(const LogicalType& type);
bool TypeIsIntegral(PhysicalType type);
bool TypeIsNumeric(PhysicalType type);

bool ApproxEqual(float l, float r);
bool ApproxEqual(double l, double r);

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::LogicalTypeId>(
  duckdb::LogicalTypeId value) noexcept {
  switch (value) {
    case duckdb::LogicalTypeId::SQLNULL:
      return "NULL";
    case duckdb::LogicalTypeId::TIMESTAMP_SEC:
      return "TIMESTAMP_S";
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
      return "TIMESTAMP WITH TIME ZONE";
    case duckdb::LogicalTypeId::TIMESTAMP_TZ_NS:
      return "TIMESTAMPTZ_NS";
    case duckdb::LogicalTypeId::TIME_TZ:
      return "TIME WITH TIME ZONE";
    default:
      return default_tag;
  }
}

}  // namespace magic_enum
