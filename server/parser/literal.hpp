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

#include <limits>
#include <memory>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/oid.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class Value;

//! The syntactic kind of a literal atom in the query text
enum class LiteralKind : uint8_t {
  //! Default-constructed; never produced by the parser
  INVALID = 0,
  //! NULL
  NULL_LITERAL = 1,
  //! TRUE / FALSE - text is "true" or "false"
  BOOLEAN = 2,
  //! An integer: negative and magnitude when its magnitude fits in 64 bits;
  //! otherwise the text of its decimal
  //! digits, or of 0x, 0o or 0b and digits of that base, with an optional
  //! leading '-' and '_' separators
  INTEGER = 3,
  //! Number text with a '.' and/or an exponent
  NUMERIC = 4,
  //! Decoded string text: quotes stripped, '' collapsed, E'' escapes decoded
  STRING = 5,
  //! X'..' - even-length hex digits without the prefix and quotes
  HEX = 6,
  //! B'..' - validated bit digits without the prefix and quotes
  BIT = 7,
  //! An address supplied by the host program as 0x-prefixed hex; never produced
  //! by the parser
  POINTER = 8,
};

//! A literal atom as written in the query text. Holds no type information: the
//! binder turns it into a Value.
struct Literal {
 public:
  Literal() : text() {}
  Literal(LiteralKind kind_p, std::string text_p)
    : kind(kind_p), text(std::move(text_p)) {}
  Literal(const Literal& other);
  Literal(Literal&& other) noexcept;
  ~Literal();
  Literal& operator=(const Literal& other);
  Literal& operator=(Literal&& other) noexcept;

  static Literal Null();
  static Literal Boolean(bool value) {
    return Literal(LiteralKind::BOOLEAN, value ? "true" : "false");
  }
  static Literal Integer(int64_t value);
  static Literal Integer(bool negative, uint64_t magnitude);
  //! Classifies the number text as INTEGER or NUMERIC
  static Literal Number(std::string_view text);
  static Literal String(std::string text) {
    return Literal(LiteralKind::STRING, std::move(text));
  }
  //! Validates the hex digits (throws irs::InvalidTextRepresentation)
  static Literal Hex(std::string text);
  //! Validates the bit digits (throws irs::InvalidTextRepresentation)
  static Literal Bit(std::string text);
  //! Wraps a host-program address; only reachable programmatically
  static Literal Pointer(uintptr_t address);

 public:
  bool IsNumeric() const {
    return kind == LiteralKind::INTEGER || kind == LiteralKind::NUMERIC;
  }
  bool IsNull() const { return kind == LiteralKind::NULL_LITERAL; }
  //! Whether this is an INTEGER literal that fits in an int64_t
  bool TryGetInt64(int64_t& result) const;
  //! Negates a numeric literal
  Literal Negate() const;

  //! Converts the literal into a Value
  Value ToValue() const;
  //! Renders the literal as SQL text that parses back to the same literal
  std::string ToString() const;

  template<typename H>
  friend H AbslHashValue(H state, const Literal& literal) {
    state = H::combine(std::move(state), literal.kind, literal.holds_magnitude);
    return literal.holds_magnitude
             ? H::combine(std::move(state), literal.negative, literal.magnitude)
             : H::combine(std::move(state), literal.text);
  }
  bool operator==(const Literal& other) const;

  void Serialize(Serializer& serializer) const;
  static Literal Deserialize(Deserializer& deserializer);

 public:
  LiteralKind kind = LiteralKind::INVALID;
  //! Whether an INTEGER holds negative and magnitude; any other literal holds
  //! text
  bool holds_magnitude : 1 = false;
  bool negative : 1 = false;
  bool names_label : 1 = false;
  sdb::catalog::Kind named_builtin = sdb::catalog::Kind::None;
  sdb::catalog::Oid named_oid = 0;
  union {
    uint64_t magnitude;
    std::string text;
  };

 private:
  Literal(bool negative, uint64_t magnitude);
  static Literal SpelledNumber(std::string_view text, idx_t pos,
                               uint64_t value);
};

inline Literal::Literal(bool negative_p, uint64_t magnitude_p)
  : kind(LiteralKind::INTEGER),
    holds_magnitude(true),
    negative(negative_p && magnitude_p != 0),
    magnitude(magnitude_p) {}

inline Literal::Literal(const Literal& other)
  : kind(other.kind),
    holds_magnitude(other.holds_magnitude),
    negative(other.negative),
    names_label(other.names_label),
    named_builtin(other.named_builtin),
    named_oid(other.named_oid) {
  if (holds_magnitude) {
    magnitude = other.magnitude;
  } else {
    std::construct_at(&text, other.text);
  }
}

inline Literal::Literal(Literal&& other) noexcept
  : kind(other.kind),
    holds_magnitude(other.holds_magnitude),
    negative(other.negative),
    names_label(other.names_label),
    named_builtin(other.named_builtin),
    named_oid(other.named_oid) {
  if (holds_magnitude) {
    magnitude = other.magnitude;
  } else {
    std::construct_at(&text, std::move(other.text));
  }
}

inline Literal::~Literal() {
  if (!holds_magnitude) {
    std::destroy_at(&text);
  }
}

inline Literal& Literal::operator=(const Literal& other) {
  return *this = Literal(other);
}

inline Literal& Literal::operator=(Literal&& other) noexcept {
  if (this != &other) {
    std::destroy_at(this);
    std::construct_at(this, std::move(other));
  }
  return *this;
}

inline Literal Literal::Integer(bool negative, uint64_t magnitude) {
  return Literal(negative, magnitude);
}

inline Literal Literal::Number(std::string_view text) {
  const auto unchecked_end =
    std::min<idx_t>(text.size(), std::numeric_limits<uint64_t>::digits10);
  uint64_t value = 0;
  idx_t pos = 0;
  for (; pos != unchecked_end; pos++) {
    const auto digit = static_cast<uint8_t>(text[pos] - '0');
    if (digit > 9) {
      break;
    }
    value = value * 10 + digit;
  }
  if (pos != text.size()) {
    return SpelledNumber(text, pos, value);
  }
  SDB_IF_FAILURE("integer_literal_keeps_spelling") {
    if (text.size() > 1 && text[0] == '0') {
      return Literal(LiteralKind::INTEGER, std::string(text));
    }
  }
  return Integer(false, value);
}

}  // namespace duckdb
