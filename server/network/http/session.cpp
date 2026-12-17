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

#include "network/http/session.h"

namespace sdb::network {

yaclib::Task<bool> HttpSession::Negotiate() {
  if (!co_await ReadProxyPreface(_proxy, _proxy_from)) {
    co_return false;
  }
  if (!_tls) {
    co_return true;
  }
  SetDeadline(Clock::now() + gHttpHeaderTimeout);
  const bool handshaken = co_await Handshake(_tls->Current().get());
  ClearDeadline();
  co_return handshaken;
}

yaclib::Future<> HttpSession::Run() {
  auto self = shared_from_this();
  co_await Park();
  absl::Cleanup finish_guard = [this] { _task->Finish(); };
  if (_active) {
    _active->fetch_add(1, std::memory_order_relaxed);
  }
  metrics::Add(metrics::Gauge::HttpConnections);
  absl::Cleanup conn_guard = [this] {
    if (_active) {
      _active->fetch_sub(1, std::memory_order_relaxed);
    }
    metrics::Sub(metrics::Gauge::HttpConnections);
  };
  absl::Cleanup release_guard = [this] { ReleaseConnection(); };
  // Detach-then-Unregister on every exit path, while _conn is still alive, so
  // a racing Cancel/Terminate can never touch a torn-down context or session.
  absl::Cleanup cancel_guard = [this] {
    _cancel_token->Detach();
    if (_cancel && _cancel_key) {
      _cancel->Unregister(_cancel_key);
    }
  };
  if (co_await Negotiate()) {
    _peer = Peer();
    CaptureNetwork();
    co_await Serve();
  }
  co_await Quiesce();
  co_return {};
}

void HttpSession::OnDeadline() {
  if (_stream.WriteArmed() || HasUnsentBytes()) {
    SetDeadline(Clock::now() + gHttpKeepAliveTimeout);
    return;
  }
  Stop();
}

yaclib::Task<std::optional<H1Event>> HttpSession::ReadHead() {
  for (;;) {
    auto unparsed = _recv.ReadableView();
    const auto seen = unparsed.end().Position();
    const bool started = !unparsed.Empty();
    unparsed.RemovePrefix(_codec.HeadSize());
    if (!unparsed.Empty()) {
      const auto fed = _codec.ParseHead(message::AsChars(*unparsed.begin()));
      if (fed.event != H1Event::NeedMore) {
        co_return fed.event;
      }
      if (fed.consumed != 0) {
        continue;
      }
    }
    SetDeadline(Clock::now() +
                (started ? gHttpBodyTimeout : gHttpKeepAliveTimeout));
    if (!co_await AwaitMoreBytes(seen)) {
      co_return std::nullopt;
    }
  }
}

yaclib::Task<bool> HttpSession::ReadBody(HttpRequest& request, size_t& pinned) {
  if (_codec.IsChunked()) {
    _recv.Consume(_codec.HeadSize());
    _dechunk.Clear();
    message::Writer writer{_dechunk};
    for (;;) {
      const auto seen = _recv.ReadableEnd();
      if (_recv.Readable()) {
        const auto body = _codec.DecodeBody(_recv.Front(), writer);
        _recv.Consume(body.consumed);
        if (body.error) {
          co_return false;
        }
        if (body.done) {
          break;
        }
        if (body.consumed != 0) {
          continue;
        }
      }
      SetDeadline(Clock::now() + gHttpBodyTimeout);
      if (!co_await AwaitMoreBytes(seen)) {
        co_return false;
      }
    }
    writer.Commit(false);
    request.body = _dechunk.Written();
    co_return true;
  }
  const size_t head = _codec.HeadSize();
  const auto length = static_cast<size_t>(_codec.ContentLength());
  pinned = head + length;
  message::ReadCursor cursor;
  for (;;) {
    const auto seen = _recv.ReadableEnd();
    request.body = _recv.ReadableView(pinned, cursor);
    if (!request.body.Empty()) {
      break;
    }
    SetDeadline(Clock::now() + gHttpBodyTimeout);
    if (!co_await AwaitMoreBytes(seen)) {
      co_return false;
    }
  }
  request.body.RemovePrefix(head);
  co_return true;
}

auto HttpSession::DecodeRequestBody(HttpRequest& request) -> BodyDecoding {
  const auto field = request.Header(HttpHeader::ContentEncoding);
  if (field.empty()) {
    return {};
  }
  const auto codings = http::ParseContentEncoding(field);
  if (!codings) {
    return {http::HttpStatus::UnsupportedMediaType,
            "unsupported_content_encoding"};
  }
  if (codings->empty() || request.body.Empty()) {
    return {};
  }
  try {
    _decoded.Clear();
    message::Writer out{_decoded};
    http::DecodeContent(
      request.body, *codings, [&](std::string_view part) { out.Write(part); },
      _codec.MaxBodyBytes());
    out.Commit(false);
    request.body = _decoded.Written();
    return {};
  } catch (const irs::SqlException& error) {
    switch (error.error().errcode) {
      case ERRCODE_PROGRAM_LIMIT_EXCEEDED:
        return {http::HttpStatus::ContentTooLarge, "decoded_body_too_large"};
      case ERRCODE_DATA_EXCEPTION:
        return {http::HttpStatus::BadRequest, "bad_content_encoding"};
      default:
        return {http::HttpStatus::InternalError, "internal"};
    }
  }
}

yaclib::Task<> HttpSession::Serve() {
  ReadAhead();
  try {
    for (;;) {
      const auto event = co_await ReadHead();
      if (!event) {
        break;
      }
      HttpRequest request;
      if (*event == H1Event::Head) {
        request = _codec.TakeHead(_recv.ReadableView(_codec.HeadSize()));
      }
      if (_codec.Failed()) {
        http::HttpResponseWriter error_writer{_send, *this,
                                              /*keep_alive=*/false,
                                              /*head_only=*/false};
        error_writer.Error(_codec.ErrorStatus(), "bad_request");
        co_await DrainSendOnTask();
        break;
      }
      if (_codec.ExpectsContinue()) {
        message::Writer writer{_send};
        writer.Write("HTTP/1.1 100 Continue\r\n\r\n");
        writer.Commit(true);
      }

      size_t pinned = 0;
      if (!co_await ReadBody(request, pinned)) {
        if (!SendBroken()) {
          http::HttpResponseWriter error_writer{_send, *this, false, false};
          error_writer.Error(_codec.ErrorStatus(), "bad_request");
          co_await DrainSendOnTask();
        }
        break;
      }
      ClearDeadline();
      WatchInput();

      const bool keep_alive = request.keep_alive;
      const bool head_only = request.method == HttpMethod::Head;
      http::HttpResponseWriter writer{_send, *this, keep_alive, head_only};
      bool close = false;
      do {
        const auto& negotiated =
          NegotiateCoding(request.Header(HttpHeader::AcceptEncoding));
        if (negotiated.acceptance == http::Acceptance::Malformed) {
          writer.Error(http::HttpStatus::BadRequest, "bad_accept_encoding");
          co_await DrainSendOnTask();
          break;
        }
        if (negotiated.acceptance == http::Acceptance::UnsupportedLevel) {
          writer.Error(http::HttpStatus::BadRequest,
                       "unsupported_compression_level");
          co_await DrainSendOnTask();
          break;
        }
        if (negotiated.acceptance == http::Acceptance::NotAcceptable) {
          writer.Error(http::HttpStatus::NotAcceptable,
                       "no_acceptable_content_coding");
          co_await DrainSendOnTask();
          break;
        }
        writer.SetContentCoding(negotiated.coding, negotiated.level);
        if (_max_conn != 0 && _active &&
            _active->load(std::memory_order_relaxed) > _max_conn) {
          writer.Fixed(http::HttpStatus::ServiceUnavailable,
                       http::kJsonContentType,
                       R"({"error":"too_many_connections"})", "");
          co_await DrainSendOnTask();
          close = true;
          break;
        }
        if (_cancel && _cancel_key == 0) {
          writer.Error(http::HttpStatus::InternalError,
                       "random_cancel_key_failed");
          co_await DrainSendOnTask();
          close = true;
          break;
        }

        if (const std::string_view origin = request.Header(HttpHeader::Origin);
            !origin.empty() && !_cors_origins.empty()) {
          if (const auto cors_headers = CorsHeaders(origin);
              !cors_headers.empty()) {
            if (request.method == HttpMethod::Options) {
              writer.Fixed(
                http::HttpStatus::NoContent, "text/plain", "",
                absl::StrCat(
                  cors_headers,
                  "Access-Control-Allow-Methods: GET, POST, PUT, DELETE, HEAD, "
                  "OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, "
                  "Authorization\r\nAccess-Control-Max-Age: 86400\r\n"));
              co_await DrainSendOnTask();
              break;
            }
            writer.SetExtraHeaders(cors_headers);
          }
        }

        auto refused = http::HttpStatus::None;
        if (_login) {
          const auto authorization = request.Header(HttpHeader::Authorization);
          const auto digest = Sha256(authorization);
          if (!KnownLogin(digest)) {
            const auto auth_epoch = catalog::Transactions::Get().AuthEpoch();
            auto login = co_await http::Authenticate(
              _credentials, authorization, _anonymous_role, _peer,
              DatabaseName(), _host, *this);
            refused = login.status;
            if (refused == http::HttpStatus::None) {
              if (_conn && login.context == _identity) {
                _conn_checked = false;
              } else if (_conn) {
                ReleaseConnection();
              }
              _authorization_digest = digest;
              _identity = std::move(login.context);
              _login_auth_epoch = auth_epoch;
              _login_valid_until = login.valid_until;
            }
          }
        }
        if (refused != http::HttpStatus::None) {
          std::shared_ptr<const pg::hba::Ruleset> ruleset;
          const pg::hba::Rule* token_rule = nullptr;
          if (pg::hba::HasTokenRules()) {
            ruleset = pg::hba::GetHbaRuleset();
            const auto find = [&] {
              return pg::TokenRule(*ruleset, _peer, DatabaseName(), _host);
            };
            token_rule = ruleset->resolves_host && !_peer.is_local
                           ? co_await this->Offload(find)
                           : find();
          }
          if (token_rule) {
            const auto refusal =
              http::Refuse(*token_rule, request, _tls != nullptr);
            writer.Fixed(refusal.status, http::kJsonContentType, refusal.body,
                         refusal.headers);
          } else {
            writer.Fixed(refused, http::kJsonContentType,
                         http::kUnauthorizedBody, http::kBasicChallenge);
          }
        } else if (const auto decoding = DecodeRequestBody(request);
                   decoding.status != http::HttpStatus::None) {
          writer.Error(decoding.status, decoding.error);
        } else if (const auto route = _router.Match(request, _route);
                   route.handler) {
          BindUser(route.session, request);
          try {
            co_await route.handler->Handle(*this, request, writer);
          } catch (const std::exception& e) {
            SDB_ERROR(HTTP, "request handler failed: ",
                      duckdb::ErrorData{e}.RawMessage());
            if (!writer.HeadWritten()) {
              writer.Error(http::HttpStatus::InternalError, "internal");
            }
          }
          if (_connection_ctx) {
            _connection_ctx->ConsumeNotices(
              [](const irs::pg::SqlErrorData&) {});
            _connection_ctx->ReportIdle();
          }
          if (writer.HeadWritten() && !writer.Finished()) {
            // The head promised a body that never fully materialized; a clean
            // HTTP error is no longer possible -- drop the connection so the
            // client sees truncation, not a corrupt next response.
            this->Stop();
            break;
          }
          if (!writer.HeadWritten()) {
            writer.Error(http::HttpStatus::InternalError, "internal");
          }
          if (_connection_ctx && route.session == SessionScope::Request) {
            ReleaseConnection();
          }
        } else {
          writer.Error(http::HttpStatus::NotFound, "not_found");
        }
      } while (false);
      if (close) {
        break;
      }

      if (pinned != 0) {
        _recv.Consume(pinned);
      }
      if (!keep_alive || SendBroken()) {
        break;
      }
      _codec.Reset();
    }
  } catch (const std::exception& e) {
    SDB_ERROR(HTTP, "http session terminated by exception: ",
              duckdb::ErrorData{e}.RawMessage());
  }
  co_await DrainSendOnTask();
  co_return {};
}

}  // namespace sdb::network
