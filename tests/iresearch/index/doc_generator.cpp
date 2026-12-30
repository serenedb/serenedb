////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "tests/iresearch/index/doc_generator.hpp"

#include <absl/container/flat_hash_map.h>
#include <simdjson.h>
#include <simdutf.h>

#include <cassert>
#include <iomanip>
#include <numeric>
#include <sstream>

#include "iresearch/analysis/numeric_term_encoding.hpp"
#include "iresearch/analysis/numeric_terms.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizers/delimited.hpp"
#include "iresearch/index/norm.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "tests/iresearch/typed_terms.hpp"
#include "tests/iresearch/utils/write_helpers.hpp"

namespace tests {

irs::field_id FieldIdForRuntime(std::string_view name) {
  static const absl::flat_hash_map<std::string_view, irs::field_id> kTable = {
    {"seq", 1},
    {"name", 2},
    {"same", 3},
    {"duplicated", 4},
    {"value", 5},
    {"field", 6},
    {"phrase", 7},
    {"name_anl", 8},
    {"name_anl_pay", 9},
    {"prefix", 10},
    {"title", 11},
    {"title_anl", 12},
    {"title_anl_pay", 13},
    {"body", 14},
    {"body_anl", 15},
    {"body_anl_pay", 16},
    {"date", 17},
    {"datestr", 18},
    {"id", 19},
    {"idstr", 20},
    {"test-field", 21},
    {"test", 22},
    {"name1", 23},
    {"phrase_anl", 24},
    {"foo", 25},
    {"doc_bytes", 26},
    {"doc_double", 27},
    {"doc_float", 28},
    {"doc_int", 29},
    {"doc_long", 30},
    {"doc_string", 31},
    {"doc_text", 32},
    {"another_column", 33},
    {"label", 34},
    {"updated", 35},
  };
  if (auto it = kTable.find(name); it != kTable.end()) {
    SDB_ASSERT(it->second == FieldIdFor(name));
    return it->second;
  }
  return FieldIdFor(name);
}

template<typename OctetIterator>
class BreakIterator {
 public:
  using IteratorCategory = std::forward_iterator_tag;
  using ValueType = std::string;
  using Pointer = ValueType*;
  using Reference = ValueType&;
  using DifferenceType = void;

  BreakIterator(uint32_t delim, const OctetIterator& begin,
                const OctetIterator& end)
    : _delim(delim), _wbegin(begin), _wend(begin), _end(end) {
    if (!Done()) {
      Next();
    }
  }

  explicit BreakIterator(const OctetIterator& end)
    : _wbegin(end), _wend(end), _end(end) {}

  const std::string& operator*() const { return _res; }

  const std::string* operator->() const { return &_res; }

  bool operator==(const BreakIterator& rhs) const {
    SDB_ASSERT(_end == rhs._end);
    return (_wbegin == rhs._wbegin && _wend == rhs._wend);
  }

  bool Done() const { return _wbegin == _end; }

  BreakIterator& operator++() {
    Next();
    return *this;
  }

  BreakIterator operator++(int) {
    BreakIterator tmp(_delim, _wbegin, _end);
    Next();
    return tmp;
  }

 private:
  void Next() {
    _wbegin = _wend;
    OctetIterator it = _wbegin;
    while (it != _end) {
      const OctetIterator prev = it;
      int sz = 0;
      const auto cp = irs::utf8_utils::Utf8ToCodepoint(
        &*it, sz, static_cast<size_t>(std::distance(it, _end)));
      it += sz > 0 ? sz : 1;
      if (static_cast<uint32_t>(cp) == _delim) {
        _res.assign(_wbegin, prev);
        _wend = it;
        return;
      }
    }
    _wend = _end;
    _res.assign(_wbegin, _end);
  }

  uint32_t _delim;
  std::string _res;
  OctetIterator _wbegin;
  OctetIterator _wend;
  OctetIterator _end;
};

Document::Document(Document&& rhs) noexcept
  : indexed(std::move(rhs.indexed)),
    stored(std::move(rhs.stored)),
    sorted(std::move(rhs.sorted)) {}

template<typename T>
std::vector<irs::bstring> NumericBlockTerms(T value) {
  irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
  return {irs::bstring{irs::numeric_utils::EncodeNumericTerm(buf, value)}};
}

std::optional<std::vector<irs::bstring>> LongField::BlockTerms() const {
  return NumericBlockTerms(_value);
}

bool LongField::InsertBlockInto(const irs::SegmentWriter::Batch& batch,
                                irs::doc_id_t doc) const {
  return batch.WithField(id, irs::NumericLayout::kNumbers, index_features,
                         [&](irs::FieldInverter& fld) {
                           return fld.InvertNumerics<int64_t>(
                             [&](auto&& emit) { emit(_value, doc); });
                         });
}

bool LongField::Write(duckdb::WriteStream& out) const {
  irs::WriteZV64(out, _value);
  return true;
}

std::optional<std::vector<irs::bstring>> IntField::BlockTerms() const {
  return NumericBlockTerms(_value);
}

bool IntField::InsertBlockInto(const irs::SegmentWriter::Batch& batch,
                               irs::doc_id_t doc) const {
  return batch.WithField(id, irs::NumericLayout::kNumbers, index_features,
                         [&](irs::FieldInverter& fld) {
                           return fld.InvertNumerics<int32_t>(
                             [&](auto&& emit) { emit(_value, doc); });
                         });
}

bool IntField::Write(duckdb::WriteStream& out) const {
  irs::WriteZV32(out, _value);
  return true;
}

std::optional<std::vector<irs::bstring>> DoubleField::BlockTerms() const {
  return NumericBlockTerms(_value);
}

bool DoubleField::InsertBlockInto(const irs::SegmentWriter::Batch& batch,
                                  irs::doc_id_t doc) const {
  return batch.WithField(id, irs::NumericLayout::kNumbers, index_features,
                         [&](irs::FieldInverter& fld) {
                           return fld.InvertNumerics<double>(
                             [&](auto&& emit) { emit(_value, doc); });
                         });
}

bool DoubleField::Write(duckdb::WriteStream& out) const {
  tests::WriteZvdouble(out, _value);
  return true;
}

std::optional<std::vector<irs::bstring>> FloatField::BlockTerms() const {
  return NumericBlockTerms(_value);
}

bool FloatField::InsertBlockInto(const irs::SegmentWriter::Batch& batch,
                                 irs::doc_id_t doc) const {
  return batch.WithField(
    id, irs::NumericLayout::kNumbers, index_features,
    [&](irs::FieldInverter& fld) {
      return fld.InvertNumerics<float>([&](auto&& emit) { emit(_value, doc); });
    });
}

bool FloatField::Write(duckdb::WriteStream& out) const {
  tests::WriteZvfloat(out, _value);
  return true;
}

irs::analysis::Tokenizer& BinaryField::GetTokens() const { return _stream; }

bool BinaryField::Write(duckdb::WriteStream& out) const {
  tests::WriteStr(out, _value);
  return true;
}

Particle::Particle(Particle&& rhs) noexcept : _fields(std::move(rhs._fields)) {}

Particle& Particle::operator=(Particle&& rhs) noexcept {
  if (this != &rhs) {
    _fields = std::move(rhs._fields);
  }

  return *this;
}

bool Particle::contains(const std::string_view& name) const {
  return absl::c_any_of(
    _fields, [&name](const Ifield::ptr& fld) { return name == fld->Name(); });
}

std::vector<Ifield::ptr> Particle::find(const std::string_view& name) const {
  std::vector<Ifield::ptr> fields;
  absl::c_for_each(_fields, [&fields, &name](Ifield::ptr fld) {
    if (name == fld->Name()) {
      fields.emplace_back(fld);
    }
  });

  return fields;
}

Ifield* Particle::get(const std::string_view& name) const {
  auto it = std::find_if(
    _fields.begin(), _fields.end(),
    [&name](const Ifield::ptr& fld) { return name == fld->Name(); });

  return _fields.end() == it ? nullptr : it->get();
}

void Particle::remove(const std::string_view& name) {
  std::erase_if(
    _fields, [&name](const Ifield::ptr& fld) { return name == fld->Name(); });
}

bool Particle::contains_by_id(irs::field_id id) const noexcept {
  return absl::c_any_of(
    _fields, [id](const Ifield::ptr& fld) { return id == fld->Id(); });
}

Ifield* Particle::get_by_id(irs::field_id id) const noexcept {
  auto it =
    std::find_if(_fields.begin(), _fields.end(),
                 [id](const Ifield::ptr& fld) { return id == fld->Id(); });

  return _fields.end() == it ? nullptr : it->get();
}

bool Particle::remove_by_id(irs::field_id id) noexcept {
  return std::erase_if(_fields, [id](const Ifield::ptr& fld) {
           return id == fld->Id();
         }) > 0;
}

DelimDocGenerator::DelimDocGenerator(const std::filesystem::path& file,
                                     DocTemplate& doc, uint32_t delim)
  : _ifs(file.native(), std::ifstream::in | std::ifstream::binary),
    _doc(&doc),
    _delim(delim) {
  _doc->init();
  _doc->reset();
}

const Document* DelimDocGenerator::next() {
  if (!getline(_ifs, _str)) {
    return nullptr;
  }

  if (!simdutf::validate_utf8(_str.data(), _str.size())) {
    return nullptr;
  }

  using WordIterator = BreakIterator<std::string::const_iterator>;

  const WordIterator end(_str.end());
  WordIterator begin(_delim, _str.begin(), _str.end());
  for (size_t i = 0; begin != end; ++begin, ++i) {
    _doc->value(i, *begin);
  }
  _doc->end();
  return _doc;
}

void DelimDocGenerator::reset() {
  _ifs.clear();
  _ifs.seekg(_ifs.beg);
  _doc->reset();
}

CsvDocGenerator::CsvDocGenerator(const std::filesystem::path& file,
                                 DocTemplate& doc)
  : _doc(doc),
    _ifs(file.native(), std::ifstream::in | std::ifstream::binary),
    _stream(std::make_unique<irs::analysis::DelimitedTokenizer>(",")) {
  _doc.init();
  _doc.reset();
}

const Document* CsvDocGenerator::next() {
  if (!getline(_ifs, _line) || !_stream) {
    return nullptr;
  }

  irs::ValueAnalyzer analyzer;
  irs::ValueTokens tokens;
  if (!analyzer.Analyze(*_stream, _line, tokens)) {
    return nullptr;
  }
  size_t i = 0;
  for (const auto& tok : tokens.terms()) {
    _doc.value(i++, std::string_view{tok.GetData(), tok.GetSize()});
  }

  return &_doc;
}

void CsvDocGenerator::reset() {
  _ifs.clear();
  _ifs.seekg(_ifs.beg);
  _doc.reset();
}

bool CsvDocGenerator::skip() { return false == !getline(_ifs, _line); }

namespace {

namespace ondemand = simdjson::ondemand;

void EmitScalar(const JsonDocGenerator::factory_f& factory, Document& doc,
                const std::string& key, ondemand::value value) {
  JsonDocGenerator::JsonValue val;
  switch (value.type()) {
    case ondemand::json_type::null:
      val.vt = JsonDocGenerator::ValueType::NIL;
      (void)value.is_null();
      break;
    case ondemand::json_type::boolean:
      val.vt = JsonDocGenerator::ValueType::BOOL;
      val.b = value.get_bool();
      break;
    case ondemand::json_type::number: {
      const ondemand::number number = value.get_number();
      switch (number.get_number_type()) {
        case ondemand::number_type::signed_integer:
          val.vt = JsonDocGenerator::ValueType::INT64;
          val.i64 = number.get_int64();
          break;
        case ondemand::number_type::unsigned_integer:
          val.vt = JsonDocGenerator::ValueType::UINT64;
          val.ui64 = number.get_uint64();
          break;
        case ondemand::number_type::floating_point_number:
          val.vt = JsonDocGenerator::ValueType::DBL;
          val.dbl = number.get_double();
          break;
        case ondemand::number_type::big_integer:
          return;
      }
      break;
    }
    case ondemand::json_type::string:
      val.vt = JsonDocGenerator::ValueType::STRING;
      val.str = std::string_view{value.get_string()};
      break;
    default:
      return;
  }
  factory(doc, key, val);
}

void WalkValue(const JsonDocGenerator::factory_f& factory, Document& doc,
               const std::string& key, ondemand::value value);

void WalkObject(const JsonDocGenerator::factory_f& factory, Document& doc,
                ondemand::object object) {
  for (auto field : object) {
    const std::string key{std::string_view{field.unescaped_key()}};
    WalkValue(factory, doc, key, field.value());
  }
}

void WalkValue(const JsonDocGenerator::factory_f& factory, Document& doc,
               const std::string& key, ondemand::value value) {
  switch (value.type()) {
    case ondemand::json_type::object:
      WalkObject(factory, doc, value.get_object());
      break;
    case ondemand::json_type::array:
      for (auto element : value.get_array()) {
        WalkValue(factory, doc, key, element.value());
      }
      break;
    default:
      EmitScalar(factory, doc, key, std::move(value));
      break;
  }
}

void ParseJsonDocuments(const JsonDocGenerator::factory_f& factory,
                        ondemand::document& root, std::vector<Document>& docs) {
  for (auto element : root.get_array()) {
    docs.emplace_back();
    WalkObject(factory, docs.back(), element.get_object());
  }
}

}  // namespace

JsonDocGenerator::JsonDocGenerator(const std::filesystem::path& file,
                                   const JsonDocGenerator::factory_f& factory) {
  simdjson::ondemand::parser parser;
  auto json = simdjson::padded_string::load(file.string());
  SDB_ASSERT(!json.error());
  simdjson::ondemand::document root = parser.iterate(json.value());
  ParseJsonDocuments(factory, root, _docs);

  _next = _docs.begin();
}

JsonDocGenerator::JsonDocGenerator(const char* data,
                                   const JsonDocGenerator::factory_f& factory) {
  SDB_ASSERT(data);

  simdjson::ondemand::parser parser;
  simdjson::padded_string json(data, std::char_traits<char>::length(data));
  simdjson::ondemand::document root = parser.iterate(json);
  ParseJsonDocuments(factory, root, _docs);

  _next = _docs.begin();
}

JsonDocGenerator::JsonDocGenerator(JsonDocGenerator&& rhs) noexcept
  : _docs(std::move(rhs._docs)),
    _prev(std::move(rhs._prev)),
    _next(std::move(rhs._next)) {}

const Document* JsonDocGenerator::next() {
  if (_docs.end() == _next) {
    return nullptr;
  }

  _prev = _next;
  ++_next;
  return &*_prev;
}

void JsonDocGenerator::reset() { _next = _docs.begin(); }

StringField::StringField(std::string_view name,
                         irs::IndexFeatures index_features) {
  this->index_features =
    (irs::IndexFeatures::Freq | irs::IndexFeatures::Pos) | index_features;
  this->name = name;
}

StringField::StringField(std::string_view name, std::string_view value,
                         irs::IndexFeatures index_features)
  : _value(value) {
  this->index_features =
    (irs::IndexFeatures::Freq | irs::IndexFeatures::Pos) | index_features;
  this->name = name;
}

constexpr size_t kLegacyTermCap = 32768;

void StringField::value(std::string_view str) {
  const auto size_len = duckdb::EncodingUtil::LEB128Size(kLegacyTermCap);
  const auto max_len = std::min<size_t>(str.size(), kLegacyTermCap - size_len);
  auto begin = str.begin();
  auto end = str.begin() + max_len;
  _value.assign(begin, end);
}

bool StringField::Write(duckdb::WriteStream& out) const {
  tests::WriteStr(out, _value);
  return true;
}

irs::analysis::Tokenizer& StringField::GetTokens() const { return _stream; }

StringViewField::StringViewField(const std::string& name,
                                 irs::IndexFeatures index_features) {
  this->index_features = index_features;
  this->name = name;
}

StringViewField::StringViewField(const std::string& name,
                                 const std::string_view& value,
                                 irs::IndexFeatures index_features)
  : _value(value) {
  this->index_features = index_features;
  this->name = name;
}

void StringViewField::value(std::string_view str) {
  const auto size_len = duckdb::EncodingUtil::LEB128Size(kLegacyTermCap);
  const auto max_len = std::min<size_t>(str.size(), kLegacyTermCap - size_len);

  _value = std::string_view(str.data(), max_len);
}

bool StringViewField::Write(duckdb::WriteStream& out) const {
  tests::WriteStr(out, _value);
  return true;
}

irs::analysis::Tokenizer& StringViewField::GetTokens() const { return _stream; }

void EuroparlDocTemplate::init() {
  clear();
  {
    auto f = std::make_shared<StringField>("title");
    f->id = tests::FieldIdFor("title");
    indexed.push_back(std::move(f));
  }
  {
    auto f = std::make_shared<text_ref_field>("title_anl", false);
    f->id = tests::FieldIdFor("title_anl");
    indexed.push_back(std::move(f));
  }
  {
    auto f = std::make_shared<text_ref_field>("title_anl_pay", true);
    f->id = tests::FieldIdFor("title_anl_pay");
    indexed.push_back(std::move(f));
  }
  {
    auto f = std::make_shared<text_ref_field>("body_anl", false);
    f->id = tests::FieldIdFor("body_anl");
    indexed.push_back(std::move(f));
  }
  {
    auto f = std::make_shared<text_ref_field>("body_anl_pay", true);
    f->id = tests::FieldIdFor("body_anl_pay");
    indexed.push_back(std::move(f));
  }
  {
    insert(std::make_shared<LongField>());
    auto& field = static_cast<LongField&>(indexed.back());
    field.Name("date");
    field.id = tests::FieldIdFor("date");
  }
  {
    auto f = std::make_shared<StringField>("datestr");
    f->id = tests::FieldIdFor("datestr");
    insert(std::move(f));
  }
  {
    auto f = std::make_shared<StringField>("body");
    f->id = tests::FieldIdFor("body");
    insert(std::move(f));
  }
  {
    insert(std::make_shared<IntField>());
    auto& field = static_cast<IntField&>(indexed.back());
    field.Name("id");
    field.id = tests::FieldIdFor("id");
  }
  {
    auto f = std::make_shared<StringField>("idstr");
    f->id = tests::FieldIdFor("idstr");
    insert(std::move(f));
  }
}

void EuroparlDocTemplate::value(size_t idx, const std::string& value) {
  static auto gEtTime = [](const std::string& src) {
    std::istringstream ss(src);
    std::tm tmb{};
    char c;
    ss >> tmb.tm_year >> c >> tmb.tm_mon >> c >> tmb.tm_mday;
    return std::mktime(&tmb);
  };

  switch (idx) {
    case 0:
      _title = value;
      indexed.get_by_id<StringField>(tests::FieldIdFor("title"))->value(_title);
      indexed.get_by_id<text_ref_field>(tests::FieldIdFor("title_anl"))
        ->value(_title);
      indexed.get_by_id<text_ref_field>(tests::FieldIdFor("title_anl_pay"))
        ->value(_title);
      break;
    case 1:
      indexed.get_by_id<LongField>(tests::FieldIdFor("date"))
        ->value(gEtTime(value));
      indexed.get_by_id<StringField>(tests::FieldIdFor("datestr"))
        ->value(value);
      break;
    case 2:
      _body = value;
      indexed.get_by_id<StringField>(tests::FieldIdFor("body"))->value(_body);
      indexed.get_by_id<text_ref_field>(tests::FieldIdFor("body_anl"))
        ->value(_body);
      indexed.get_by_id<text_ref_field>(tests::FieldIdFor("body_anl_pay"))
        ->value(_body);
      break;
  }
}

void EuroparlDocTemplate::end() {
  ++_idval;
  indexed.get_by_id<IntField>(tests::FieldIdFor("id"))->value(_idval);
  indexed.get_by_id<StringField>(tests::FieldIdFor("idstr"))
    ->value(std::to_string(_idval));
}

void EuroparlDocTemplate::reset() { _idval = 0; }

void GenericJsonFieldFactory(Document& doc, const std::string& name,
                             const JsonDocGenerator::JsonValue& data) {
  const auto id = tests::FieldIdForRuntime(name);
  if (JsonDocGenerator::ValueType::STRING == data.vt) {
    auto f = std::make_shared<StringField>(name, data.str);
    f->id = id;
    doc.insert(std::move(f));
  } else if (JsonDocGenerator::ValueType::NIL == data.vt) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = id;
    field.value(irs::ViewCast<irs::byte_type>(tests::kNullTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = id;
    field.value(irs::ViewCast<irs::byte_type>(tests::kTrueTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && !data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = id;
    field.value(irs::ViewCast<irs::byte_type>(tests::kFalseTerm));
  } else if (data.is_number()) {
    doc.insert(std::make_shared<DoubleField>());
    auto& field = (doc.indexed.end() - 1).as<DoubleField>();
    field.Name(name);
    field.id = id;
    field.value(data.as_number<double>());
  }
}

void PayloadedJsonFieldFactory(Document& doc, const std::string& name,
                               const JsonDocGenerator::JsonValue& data) {
  using TextField = TextField<std::string>;

  if (JsonDocGenerator::ValueType::STRING == data.vt) {
    const auto anl_pay_name = std::string(name.c_str()) + "_anl_pay";
    auto anl_pay = std::make_shared<TextField>(anl_pay_name, data.str, true);
    anl_pay->id = tests::FieldIdForRuntime(anl_pay_name);
    doc.indexed.push_back(std::move(anl_pay));

    const auto anl_name = std::string(name.c_str()) + "_anl";
    auto anl = std::make_shared<TextField>(anl_name, data.str);
    anl->id = tests::FieldIdForRuntime(anl_name);
    doc.indexed.push_back(std::move(anl));

    auto plain = std::make_shared<StringField>(name, data.str);
    plain->id = tests::FieldIdForRuntime(name);
    doc.insert(std::move(plain));
  } else if (JsonDocGenerator::ValueType::NIL == data.vt) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = tests::FieldIdForRuntime(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kNullTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = tests::FieldIdForRuntime(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kTrueTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && !data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = tests::FieldIdForRuntime(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kFalseTerm));
  } else if (data.is_number()) {
    doc.insert(std::make_shared<DoubleField>());
    auto& field = (doc.indexed.end() - 1).as<DoubleField>();
    field.Name(name);
    field.id = tests::FieldIdForRuntime(name);
    field.value(data.as_number<double>());
  }
}

void NormalizedStringJsonFieldFactory(Document& doc, const std::string& name,
                                      const JsonDocGenerator::JsonValue& data) {
  if (JsonDocGenerator::ValueType::STRING == data.vt) {
    auto f =
      std::make_shared<StringField>(name, data.str, irs::IndexFeatures::Norm);
    f->id = tests::FieldIdForRuntime(name);
    doc.insert(std::move(f));
  } else {
    GenericJsonFieldFactory(doc, name, data);
  }
}

void NormStringJsonFieldFactory(Document& doc, const std::string& name,
                                const JsonDocGenerator::JsonValue& data) {
  return NormalizedStringJsonFieldFactory(doc, name, data);
}

std::shared_ptr<const irs::DocRemoval> RemovalOf(
  std::span<const irs::SegmentView> reader, const Terms& terms) {
  irs::DocRemovalBuilder removal;
  for (uint32_t index = 0; index != reader.size(); ++index) {
    const auto& segment = reader[index];
    const auto* field = segment.Field(terms.field);
    if (!field) {
      continue;
    }
    const auto* masked = segment.Deleted();
    for (const auto& value : terms.values) {
      field->ReadDocs(irs::ViewCast<irs::byte_type>(std::string_view{value}),
                      [&](irs::doc_id_t doc) {
                        if (!(masked && masked->Contains(doc))) {
                          removal.Add(index, doc);
                        }
                        return true;
                      });
    }
  }
  return std::move(removal).Finish(reader);
}

}  // namespace tests
