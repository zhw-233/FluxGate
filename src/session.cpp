#include "fluxgate/session.hpp"

#include <algorithm>
#include <boost/asio/connect.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core/string.hpp>
#include <boost/beast/http.hpp>
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "fluxgate/header_budget.hpp"
#include "fluxgate/sse_framer.hpp"

namespace fluxgate {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
using asio::use_awaitable;
using asio::ip::tcp;
using boost::system::error_code;
using boost::system::system_error;

namespace {

constexpr auto chat_path = "/v1/chat/completions";
constexpr unsigned max_interim_responses = 4;

asio::awaitable<bool> read_more(tcp::socket& stream, beast::flat_buffer& buffer) {
  const auto size = std::min(http_read_size, buffer.max_size() - buffer.size());
  if (size == 0) {
    throw system_error(http::error::buffer_overflow);
  }
  error_code ec;
  const auto received = co_await stream.async_read_some(buffer.prepare(size),
                                                        asio::redirect_error(use_awaitable, ec));
  // stop() can close the socket after a successful completion was queued.
  if (!stream.is_open()) {
    throw system_error(asio::error::operation_aborted);
  }
  if (ec == asio::error::eof) {
    co_return false;
  }
  if (ec) {
    throw system_error(ec);
  }
  buffer.commit(received);
  co_return true;
}

template <class Parser>
asio::awaitable<void> read_header(tcp::socket& stream, beast::flat_buffer& buffer, Parser& parser,
                                  std::size_t limit) {
  RawHeaderBudget budget(limit);
  std::size_t scanned = 0;
  for (;;) {
    if (scanned == buffer.size() && !(co_await read_more(stream, buffer))) {
      throw system_error(http::error::partial_message);
    }
    const auto* data = static_cast<const char*>(buffer.data().data());
    const auto result = budget.consume({data + scanned, buffer.size() - scanned});
    scanned = result.header_bytes;
    if (result.status == RawHeaderBudget::Status::Overflow) {
      throw system_error(http::error::header_limit);
    }
    if (result.status == RawHeaderBudget::Status::Complete) {
      break;
    }
  }

  // Beast's header_limit is uint32_t, not optional. Leave room for the entire
  // measured block plus bounded trailers on versions that charge both together.
  constexpr std::size_t max_limit = std::numeric_limits<std::uint32_t>::max() - 2;
  const auto trailer_budget = std::min(max_limit - scanned, limit);
  parser.header_limit(static_cast<std::uint32_t>(scanned + trailer_budget));
  parser.body_limit(boost::none);
  error_code ec;
  const auto used = parser.put(asio::buffer(buffer.data(), scanned), ec);
  if (ec) {
    throw system_error(ec);
  }
  if (used != scanned || !parser.is_header_done()) {
    throw system_error(http::error::bad_field);
  }
  // Beast removes chunk framing but does not decode other transfer codings.
  const auto& message = parser.get();
  const auto encodings = message.count(http::field::transfer_encoding);
  if (encodings > 1 ||
      (encodings == 1 && (!parser.chunked() ||
                          !beast::iequals(message[http::field::transfer_encoding], "chunked")))) {
    throw system_error(http::error::bad_transfer_encoding);
  }
  buffer.consume(used);
}

// Keep put() inside the coroutine. Boost 1.83 can throw length_error when inserting
// trailers, which would otherwise escape a composed read's completion handler.
template <class Parser>
asio::awaitable<void> read_body_some(tcp::socket& stream, beast::flat_buffer& buffer,
                                     Parser& parser, std::size_t input_limit) {
  error_code ec;
  std::size_t minimum = 1;
  for (;;) {
    while (buffer.size() < minimum) {
      if (!(co_await read_more(stream, buffer))) {
        parser.put_eof(ec);
        if (ec) {
          throw system_error(ec);
        }
        co_return;
      }
    }
    const auto used = parser.put(asio::buffer(buffer.data(), input_limit), ec);
    buffer.consume(used);
    if (!ec || ec == http::error::need_buffer) {
      co_return;
    }
    if (ec != http::error::need_more) {
      throw system_error(ec);
    }
    minimum = buffer.size() + 1;
    // On re-entry after a lone "0\r\n", Boost 1.83 asserts that at least
    // five bytes are available. Do not delay ordinary chunk data starting with '0'.
    if (parser.chunked() && used == 0 && buffer.size() < 5 &&
        std::string_view(static_cast<const char*>(buffer.data().data()), buffer.size())
            .starts_with("0\r\n")) {
      minimum = 5;
    }
  }
}

bool valid_authority(beast::string_view value) {
  if (value.empty()) {
    return false;
  }
  if (value.front() == '[') {
    const auto close = value.find(']');
    if (close == beast::string_view::npos || value.find('%') != beast::string_view::npos) {
      return false;
    }
    error_code ec;
    asio::ip::make_address_v6(std::string(value.substr(1, close - 1)), ec);
    if (ec) {
      return false;
    }
    value.remove_prefix(close + 1);
  } else {
    // RFC 3986 reg-name permits unreserved characters, sub-delims and pct-encoded octets.
    constexpr std::string_view allowed =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~!$&'()*+,;=";
    constexpr std::string_view hex = "0123456789abcdefABCDEF";
    const auto name = value.substr(0, value.find(':'));
    if (name.empty()) {
      return false;
    }
    for (std::size_t i = 0; i < name.size(); ++i) {
      if (name[i] == '%' && i + 2 < name.size() &&
          hex.find(name[i + 1]) != std::string_view::npos &&
          hex.find(name[i + 2]) != std::string_view::npos) {
        i += 2;
      } else if (allowed.find(name[i]) == std::string_view::npos) {
        return false;
      }
    }
    value.remove_prefix(name.size());
  }
  if (value.empty()) {
    return true;
  }
  if (value.front() != ':') {
    return false;
  }
  std::uint16_t port;
  const auto* end = value.data() + value.size();
  const auto [ptr, error] = std::from_chars(value.data() + 1, end, port);
  return error == std::errc{} && ptr == end;
}

beast::string_view trim_ows(beast::string_view text) {
  const auto first = text.find_first_not_of(" \t");
  if (first == beast::string_view::npos) {
    return {};
  }
  return text.substr(first, text.find_last_not_of(" \t") - first + 1);
}

bool is_event_stream(beast::string_view content_type) {
  const auto media = content_type.substr(0, content_type.find(';'));
  return beast::iequals(trim_ows(media), "text/event-stream");
}

bool connection_field(const http::fields& from, http::field field) {
  const auto [first, last] = from.equal_range(http::field::connection);
  return std::any_of(first, last, [field](const auto& entry) {
    return http::token_list(entry.value()).exists(http::to_string(field));
  });
}

void copy_fields(const http::fields& from, http::fields& to,
                 std::initializer_list<http::field> allowed) {
  for (auto field : allowed) {
    if (connection_field(from, field)) {
      continue;
    }
    const auto [first, last] = from.equal_range(field);
    for (auto it = first; it != last; ++it) {
      to.insert(field, it->value());
    }
  }
}

asio::awaitable<std::string_view> read_slice(tcp::socket& stream, beast::flat_buffer& buffer,
                                             http::response_parser<http::buffer_body>& parser,
                                             std::string& chunk) {
  auto& body = parser.get().body();
  body.data = chunk.data();
  body.size = chunk.size();
  // For close-delimited bodies Beast charges the entire input span, even if
  // buffer_body only consumes a prefix. Present each byte exactly once.
  co_await read_body_some(stream, buffer, parser,
                          parser.need_eof() ? chunk.size() : buffer.max_size());
  co_return std::string_view(chunk.data(), chunk.size() - body.size);
}

}  // namespace

Session::Session(tcp::socket downstream, const Config& config)
    : config_(config),
      downstream_(std::move(downstream)),
      upstream_(downstream_.get_executor()),
      resolver_(downstream_.get_executor()),
      upstream_buf_(config_.max_upstream_header_bytes + http_read_size) {
  error_code ignored;
  downstream_.set_option(tcp::no_delay(true), ignored);
}

void Session::stop() noexcept {
  close_once(CloseReason::ServerStopped);
}

bool Session::advance_state(State next) noexcept {
  if (closed_) {
    return false;
  }
  state_ = next;
  return true;
}

void Session::close_once(CloseReason reason) noexcept {
  if (closed_) {
    return;
  }
  closed_ = true;
  state_ = State::Closing;
  close_reason_ = reason;
  try {
    resolver_.cancel();
  } catch (...) {
    // Asio may allocate a fresh cancellation token. Still close both sockets.
  }
  error_code ignored;
  for (auto* socket : {&upstream_, &downstream_}) {
    socket->shutdown(tcp::socket::shutdown_both, ignored);
    socket->close(ignored);
  }
  state_ = State::Closed;
}

asio::awaitable<void> Session::run() {
  if (closed_) {
    co_return;
  }
  const auto self = shared_from_this();
  error_code failure;
  try {
    co_await self->handle_request();
    co_return;
  } catch (const system_error& e) {
    failure = e.code();
  } catch (const std::length_error&) {
    // Older Beast releases throw for an unrepresentable header field.
    failure = http::error::bad_field;
  } catch (...) {
    close_once(CloseReason::InternalError);
    throw;
  }

  // Only pre-commit reads and upstream setup can produce a local HTTP error.
  if (closed_) {
    co_return;
  }
  switch (state_) {
    case State::ReadingClientRequest:
      if (failure == http::error::header_limit) {
        co_return co_await send_json(http::status::request_header_fields_too_large);
      }
      co_return co_await send_json(failure == http::error::body_limit
                                       ? http::status::payload_too_large
                                       : http::status::bad_request);
    case State::ConnectingUpstream:
    case State::SendingUpstreamRequest:
    case State::WaitingUpstreamHeaders:
      co_return co_await send_json(http::status::bad_gateway);
    default:
      close_once(CloseReason::DownstreamError);
  }
}

asio::awaitable<void> Session::send_json(http::status status, http::verb allow) {
  Response response(status, 11);
  response.set(http::field::content_type, "application/json");
  if (allow != http::verb::unknown) {
    response.set(http::field::allow, http::to_string(allow));
  }
  auto reason = CloseReason::NormalCompletion;
  if (status == http::status::ok) {
    response.body() = R"({"status":"ok"})";
  } else {
    const bool gateway = status == http::status::bad_gateway;
    reason = gateway ? CloseReason::UpstreamError : CloseReason::RequestRejected;
    response.body() =
        nlohmann::json{{"error",
                        {{"message", std::string(response.reason())},
                         {"type", gateway ? "gateway_error" : "invalid_request_error"}}}}
            .dump();
  }
  co_await send_buffered(response, reason);
}

asio::awaitable<void> Session::send_buffered(Response& response, CloseReason reason) {
  if (!advance_state(State::RejectingPreCommit)) {
    co_return;
  }
  response.set(http::field::connection, "close");
  if (head_request_ || response.result() == http::status::no_content ||
      response.result() == http::status::not_modified) {
    response.body().clear();
  } else {
    response.content_length(response.body().size());
  }
  error_code ec;
  co_await http::async_write(downstream_, response, asio::redirect_error(use_awaitable, ec));
  close_once(ec ? CloseReason::DownstreamError : reason);
}

asio::awaitable<void> Session::handle_request() {
  if (!advance_state(State::ReadingClientRequest)) {
    co_return;
  }
  {
    beast::flat_buffer buffer(config_.max_request_header_bytes + http_read_size);
    http::request_parser<http::string_body> parser;
    try {
      co_await read_header(downstream_, buffer, parser, config_.max_request_header_bytes);
    } catch (...) {
      // RFC 9112 §6.3: recognizable HEAD requests must not receive a body even on 400/431.
      const std::string_view prefix(static_cast<const char*>(buffer.data().data()),
                                    std::min<std::size_t>(buffer.size(), 5));
      if (prefix == "HEAD ") {
        head_request_ = true;
      }
      throw;
    }
    auto& request = parser.get();
    head_request_ = request.method() == http::verb::head;
    if (request.version() == 11 &&
        (request.count(http::field::host) != 1 || !valid_authority(request[http::field::host]))) {
      co_return co_await send_json(http::status::bad_request);
    }
    const bool health = request.target() == "/healthz";
    if (!health && request.target() != chat_path) {
      co_return co_await send_json(http::status::not_found);
    }
    const auto allowed = health ? http::verb::get : http::verb::post;
    if (request.method() != allowed) {
      co_return co_await send_json(http::status::method_not_allowed, allowed);
    }
    if (health) {
      co_return co_await send_json(http::status::ok);
    }
    if (request.find(http::field::expect) != request.end()) {
      co_return co_await send_json(http::status::expectation_failed);
    }
    parser.body_limit(config_.max_request_body_bytes);
    if (parser.content_length().value_or(0) > config_.max_request_body_bytes) {
      co_return co_await send_json(http::status::payload_too_large);
    }

    http::request<http::string_body> outbound(http::verb::post, chat_path, 11);
    copy_fields(request, outbound,
                {http::field::content_type, http::field::authorization, http::field::accept});
    while (!parser.is_done()) {
      co_await read_body_some(downstream_, buffer, parser, buffer.max_size());
    }
    outbound.body() = std::move(request.body());
    const auto& host = config_.upstream_host;
    const auto port = std::to_string(config_.upstream_port);
    const auto authority = host.find(':') == std::string::npos ? host : "[" + host + "]";
    outbound.set(http::field::host, authority + ":" + port);
    outbound.set(http::field::accept_encoding, "identity");
    outbound.set(http::field::connection, "close");
    outbound.content_length(outbound.body().size());

    if (!advance_state(State::ConnectingUpstream)) {
      co_return;
    }
    const auto endpoints = co_await resolver_.async_resolve(host, port, use_awaitable);
    if (closed_) {
      co_return;
    }
    co_await asio::async_connect(upstream_, endpoints, use_awaitable);
    if (!advance_state(State::SendingUpstreamRequest)) {
      co_return;
    }
    error_code ignored;
    upstream_.set_option(tcp::no_delay(true), ignored);
    co_await http::async_write(upstream_, outbound, use_awaitable);
  }
  if (!advance_state(State::WaitingUpstreamHeaders)) {
    co_return;
  }
  co_await read_response();
}

asio::awaitable<void> Session::read_response() {
  for (unsigned interim = 0; interim <= max_interim_responses; ++interim) {
    ResponseParser parser;
    co_await read_header(upstream_, upstream_buf_, parser, config_.max_upstream_header_bytes);
    const auto& response = parser.get();
    const unsigned status_int = response.result_int();
    if (status_int < 100 || status_int > 599 || status_int == 101) {
      co_return co_await send_json(http::status::bad_gateway);
    }
    if (status_int < 200) {
      continue;
    }
    if (response.count(http::field::content_type) > 1) {
      co_return co_await send_json(http::status::bad_gateway);
    }
    const auto [first, last] = response.equal_range(http::field::content_encoding);
    for (auto it = first; it != last; ++it) {
      if (!beast::iequals(trim_ows(it->value()), "identity")) {
        co_return co_await send_json(http::status::bad_gateway);
      }
    }
    if (response.result() == http::status::ok &&
        !connection_field(response, http::field::content_type) &&
        is_event_stream(response[http::field::content_type])) {
      co_return co_await stream(parser);
    }
    co_return co_await relay(parser);
  }
  co_await send_json(http::status::bad_gateway);
}

asio::awaitable<void> Session::relay(ResponseParser& parser) {
  const auto limit = config_.max_error_body_bytes;
  parser.body_limit(limit);
  if (!parser.is_done() && parser.content_length().value_or(0) > limit) {
    co_return co_await send_json(http::status::bad_gateway);
  }

  Response response;
  response.version(11);
  response.result(parser.get().result_int());
  copy_fields(parser.get(), response,
              {http::field::content_type, http::field::retry_after, http::field::www_authenticate});
  if (response.result() == http::status::not_modified &&
      !connection_field(parser.get(), http::field::content_length)) {
    response.content_length(parser.content_length());
  }
  std::string chunk(std::min(limit, config_.max_read_chunk_bytes), '\0');
  while (!parser.is_done()) {
    const auto decoded = co_await read_slice(upstream_, upstream_buf_, parser, chunk);
    if (decoded.size() > limit - response.body().size()) {
      co_return co_await send_json(http::status::bad_gateway);
    }
    response.body().append(decoded);
  }
  co_await send_buffered(response, CloseReason::NormalCompletion);
}

asio::awaitable<void> Session::stream(ResponseParser& parser) {
  parser.body_limit(boost::none);
  http::response<http::empty_body> response(http::status::ok, 11);
  response.set(http::field::content_type, "text/event-stream; charset=utf-8");
  response.set(http::field::cache_control, "no-cache");
  response.set(http::field::connection, "close");
  response.chunked(true);
  http::response_serializer<http::empty_body> serializer(response);
  if (!advance_state(State::WritingDownstreamHeaders)) {
    co_return;
  }
  co_await http::async_write_header(downstream_, serializer, use_awaitable);
  if (!advance_state(State::Streaming)) {
    co_return;
  }

  SseFramer framer(config_.max_sse_event_bytes);
  std::string chunk(config_.max_read_chunk_bytes, '\0');
  std::string_view remaining;
  while (!closed_) {
    if (remaining.empty() && !parser.is_done()) {
      try {
        remaining = co_await read_slice(upstream_, upstream_buf_, parser, chunk);
      } catch (const system_error&) {
        close_once(CloseReason::UpstreamError);
        co_return;
      } catch (const std::length_error&) {
        close_once(CloseReason::UpstreamError);
        co_return;
      }
      continue;
    }
    const auto result = remaining.empty() ? framer.finish() : framer.feed(remaining);
    remaining.remove_prefix(result.consumed_bytes);
    switch (result.status) {
      case SseFramer::Status::NeedMore:
        break;
      case SseFramer::Status::Event:
        co_await asio::async_write(downstream_, http::make_chunk(asio::buffer(result.event)),
                                   use_awaitable);
        break;
      case SseFramer::Status::Overflow:
        close_once(CloseReason::EventOverflow);
        co_return;
      case SseFramer::Status::Complete:
      case SseFramer::Status::Incomplete:
        co_await asio::async_write(downstream_, http::make_chunk_last(), use_awaitable);
        close_once(CloseReason::NormalCompletion);
        co_return;
    }
  }
}

}  // namespace fluxgate
