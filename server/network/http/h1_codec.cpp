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

#include "network/http/h1_codec.h"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <utility>

namespace sdb::network {
namespace {

HttpMethod MapMethod(uint8_t method) {
  switch (method) {
    case HTTP_GET:
      return HttpMethod::Get;
    case HTTP_POST:
      return HttpMethod::Post;
    case HTTP_PUT:
      return HttpMethod::Put;
    case HTTP_DELETE:
      return HttpMethod::Delete;
    case HTTP_HEAD:
      return HttpMethod::Head;
    case HTTP_OPTIONS:
      return HttpMethod::Options;
    default:
      return HttpMethod::Other;
  }
}

}  // namespace

H1Codec::H1Codec(H1Limits limits) : _limits{limits} {
  static const llhttp_settings_t settings = [] {
    llhttp_settings_t s;
    llhttp_settings_init(&s);
    s.on_url = &H1Codec::OnUrl;
    s.on_header_field = &H1Codec::OnHeaderField;
    s.on_header_value = &H1Codec::OnHeaderValue;
    s.on_headers_complete = &H1Codec::OnHeadersComplete;
    s.on_body = &H1Codec::OnBody;
    s.on_message_complete = &H1Codec::OnMessageComplete;
    return s;
  }();
  llhttp_init(&_parser, HTTP_REQUEST, &settings);
  _parser.data = this;
}

int H1Codec::Fail(http::HttpStatus status) noexcept {
  _error_status = status;
  return HPE_USER;
}

int H1Codec::Append(Range& to, const char* at, size_t length) noexcept {
  const size_t end =
    _head_size + static_cast<size_t>(at - _input.data()) + length;
  if (end > _limits.max_head_bytes) {
    return Fail(http::HttpStatus::RequestHeaderFieldsTooLarge);
  }
  if (to.size == 0) {
    to.offset = static_cast<uint32_t>(end - length);
  }
  to.size += static_cast<uint32_t>(length);
  return HPE_OK;
}

void H1Codec::ViewHead(const char* head) noexcept {
  const auto view = [head](Range range) {
    return std::string_view{head + range.offset, range.size};
  };
  _target_view = view(_target);
  for (size_t i = 0; i != _ranges.size(); ++i) {
    _fields[i].raw = view(_ranges[i].raw);
    _fields[i].value = view(_ranges[i].value);
  }
}

int H1Codec::OnUrl(llhttp_t* parser, const char* at, size_t length) {
  auto* self = static_cast<H1Codec*>(parser->data);
  return self->Append(self->_target, at, length);
}

int H1Codec::OnHeaderField(llhttp_t* parser, const char* at, size_t length) {
  auto* self = static_cast<H1Codec*>(parser->data);
  if (self->_last_was_value || self->_ranges.empty()) {
    self->_ranges.emplace_back();
    self->_last_was_value = false;
  }
  return self->Append(self->_ranges.back().raw, at, length);
}

int H1Codec::OnHeaderValue(llhttp_t* parser, const char* at, size_t length) {
  auto* self = static_cast<H1Codec*>(parser->data);
  self->_last_was_value = true;
  return self->Append(self->_ranges.back().value, at, length);
}

int H1Codec::OnHeadersComplete(llhttp_t* parser) {
  auto* self = static_cast<H1Codec*>(parser->data);
  self->_keep_alive = llhttp_should_keep_alive(parser) != 0;
  self->_chunked = (parser->flags & F_CHUNKED) != 0;
  self->_content_length = self->_chunked ? 0 : parser->content_length;
  if (self->_content_length > self->_limits.max_body_bytes) {
    return self->Fail(http::HttpStatus::ContentTooLarge);
  }
  const char* head = self->_pieces.front().data();
  if (self->_pieces.size() != 1) {
    for (const auto piece : self->_pieces) {
      self->_owned.append(piece);
    }
    head = self->_owned.data();
  }
  self->_fields.resize(self->_ranges.size());
  self->ViewHead(head);
  std::string_view expect;
  for (auto& field : self->_fields) {
    field.name = InternHeader(field.raw);
    if (field.name == HttpHeader::Expect) {
      expect = field.value;
    }
  }
  if (!expect.empty()) {
    if (!absl::EqualsIgnoreCase(expect, "100-continue")) {
      return self->Fail(http::HttpStatus::ExpectationFailed);
    }
    if (self->_content_length > 0 || self->_chunked) {
      self->_event = H1Event::Continue;
      return HPE_PAUSED;
    }
  }
  self->_event = H1Event::Head;
  return HPE_PAUSED;
}

int H1Codec::OnBody(llhttp_t* parser, const char* at, size_t length) {
  auto* self = static_cast<H1Codec*>(parser->data);
  // Enforce the body cap per byte: a chunked body has content_length 0 at
  // headers-complete, so the OnHeadersComplete check can't bound it.
  self->_body_bytes += length;
  if (self->_body_bytes > self->_limits.max_body_bytes) {
    return self->Fail(http::HttpStatus::ContentTooLarge);
  }
  if (self->_body_out == nullptr) {
    return HPE_OK;
  }
  self->_body_out->Write({at, length});
  return HPE_OK;
}

int H1Codec::OnMessageComplete(llhttp_t* parser) {
  auto* self = static_cast<H1Codec*>(parser->data);
  self->_body_done = true;
  return HPE_PAUSED;
}

H1FeedResult H1Codec::ParseHead(std::string_view input) noexcept {
  if (_error_status != http::HttpStatus::None) {
    return {0, H1Event::Error};
  }
  _event = H1Event::NeedMore;
  _input = input;
  if (!_pieces.empty() &&
      _pieces.back().data() + _pieces.back().size() == input.data()) {
    _pieces.back() = {_pieces.back().data(),
                      _pieces.back().size() + input.size()};
  } else {
    _pieces.push_back(input);
  }
  const llhttp_errno_t err =
    llhttp_execute(&_parser, input.data(), input.size());
  if (err == HPE_PAUSED) {
    _paused = true;
    const auto consumed =
      static_cast<size_t>(llhttp_get_error_pos(&_parser) - input.data());
    _head_size += consumed;
    return {consumed, _event};
  }
  if (err == HPE_OK) {
    _head_size += input.size();
    if (_head_size <= _limits.max_head_bytes) {
      return {input.size(), H1Event::NeedMore};
    }
    _error_status = http::HttpStatus::RequestHeaderFieldsTooLarge;
    return {input.size(), H1Event::Error};
  }
  if (_error_status == http::HttpStatus::None) {
    _error_status = http::HttpStatus::BadRequest;
  }
  const auto consumed =
    static_cast<size_t>(llhttp_get_error_pos(&_parser) - input.data());
  return {consumed, H1Event::Error};
}

H1BodyResult H1Codec::DecodeBody(std::string_view input,
                                 message::Writer& out) noexcept {
  if (_error_status != http::HttpStatus::None) {
    return {0, false, true};
  }
  _body_out = &out;
  _body_done = false;
  if (_paused) {
    llhttp_resume(&_parser);
    _paused = false;
  }
  const llhttp_errno_t err =
    llhttp_execute(&_parser, input.data(), input.size());
  _body_out = nullptr;
  if (err == HPE_PAUSED) {
    _paused = true;
    const auto consumed =
      static_cast<size_t>(llhttp_get_error_pos(&_parser) - input.data());
    return {consumed, _body_done, false};
  }
  if (err != HPE_OK) {
    if (_error_status == http::HttpStatus::None) {
      _error_status = http::HttpStatus::BadRequest;
    }
    const auto consumed =
      static_cast<size_t>(llhttp_get_error_pos(&_parser) - input.data());
    return {consumed, false, true};
  }
  return {input.size(), false, false};
}

HttpRequest H1Codec::TakeHead() noexcept {
  HttpRequest request;
  request.method = MapMethod(llhttp_get_method(&_parser));
  request.target = _target_view;
  request.headers = _fields;
  request.keep_alive = _keep_alive;
  return request;
}

void H1Codec::OwnHead(HttpRequest& request) {
  if (_owned.empty()) {
    _owned.assign(_pieces.front().data(), _head_size);
    ViewHead(_owned.data());
    request.target = _target_view;
  }
}

void H1Codec::Reset() noexcept {
  llhttp_reset(&_parser);
  _pieces.clear();
  _owned.clear();
  _target = {};
  _target_view = {};
  _ranges.clear();
  _fields.clear();
  _content_length = 0;
  _body_bytes = 0;
  _head_size = 0;
  _body_out = nullptr;
  _chunked = false;
  _last_was_value = false;
  _keep_alive = true;
  _paused = false;
  _body_done = false;
  _error_status = http::HttpStatus::None;
  _event = H1Event::NeedMore;
}

}  // namespace sdb::network
