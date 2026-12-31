#include "fluxgate/session.hpp"

#include <algorithm>
#include <boost/asio/connect.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core/string.hpp>
#include <boost/beast/http.hpp>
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
constexpr std::size_t header_read_size = 8192;
constexpr unsigned max_interim_responses = 4;

template <class Parser>
asio::awaitable<void> read_header(tcp::socket& stream, beast::flat_buffer& buffer, Parser& parser,
                                  std::size_t limit) {
  RawHeaderBudget budget(limit);
  std::size_t scanned = 0;
  for (;;) {
    if (scanned == buffer.size()) {
      // One read of headroom accommodates an excess byte and coalesced body or 1xx data.
      const auto received =
          co_await stream.async_read_some(buffer.prepare(header_read_size), use_awaitable);
      buffer.commit(received);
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
  constexpr std::size_t max_limit = std::numeric_limits<std::uint32_t>::max();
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

void copy_fields(const http::fields& from, http::fields& to,
                 std::initializer_list<http::field> allowed) {
  for (auto field : allowed) {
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
  error_code ec;
  co_await http::async_read_some(stream, buffer, parser, asio::redirect_error(use_awaitable, ec));
  if (ec && ec != http::error::need_buffer) {
    throw system_error(ec);
  }
  co_return std::string_view(chunk.data(), chunk.size() - body.size);
}

}  // namespace

Session::Session(tcp::socket downstream, const Config& config)
    : config_(config),
      downstream_(std::move(downstream)),
      upstream_(downstream_.get_executor()),
      resolver_(downstream_.get_executor()),
      upstream_buf_(config_.max_upstream_header_bytes + header_read_size) {}

void Session::stop() noexcept {
  close_once(CloseReason::ServerStopped);
}

void Session::close_once(CloseReason reason) noexcept {
  if (closed_) {
    return;
  }
  closed_ = true;
  state_ = State::Closing;
  close_reason_ = reason;
  resolver_.cancel();
  error_code ignored;
  for (auto* socket : {&upstream_, &downstream_}) {
    socket->shutdown(tcp::socket::shutdown_both, ignored);
    socket->close(ignored);
  }
  state_ = State::Closed;
}

asio::awaitable<void> Session::run() {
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

asio::awaitable<void> Session::send_json(http::status status) {
  Response response(status, 11);
  response.set(http::field::content_type, "application/json");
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
  response.set(http::field::connection, "close");
  response.content_length(response.body().size());
  state_ = State::RejectingPreCommit;
  error_code ec;
  co_await http::async_write(downstream_, response, asio::redirect_error(use_awaitable, ec));
  close_once(ec ? CloseReason::DownstreamError : reason);
}

asio::awaitable<void> Session::handle_request() {
  state_ = State::ReadingClientRequest;
  {
    beast::flat_buffer buffer(config_.max_request_header_bytes + header_read_size);
    http::request_parser<http::string_body> parser;
    co_await read_header(downstream_, buffer, parser, config_.max_request_header_bytes);
    auto& request = parser.get();
    const bool health = request.target() == "/healthz";
    if (!health && request.target() != chat_path) {
      co_return co_await send_json(http::status::not_found);
    }
    if (request.method() != (health ? http::verb::get : http::verb::post)) {
      co_return co_await send_json(http::status::method_not_allowed);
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
    co_await http::async_read(downstream_, buffer, parser, use_awaitable);
    outbound.body() = std::move(request.body());
    const auto& host = config_.upstream_host;
    const auto port = std::to_string(config_.upstream_port);
    const auto authority = host.find(':') == std::string::npos ? host : "[" + host + "]";
    outbound.set(http::field::host, authority + ":" + port);
    outbound.set(http::field::accept_encoding, "identity");
    outbound.set(http::field::connection, "close");
    outbound.content_length(outbound.body().size());

    state_ = State::ConnectingUpstream;
    const auto endpoints = co_await resolver_.async_resolve(host, port, use_awaitable);
    if (closed_) {
      co_return;
    }
    co_await asio::async_connect(upstream_, endpoints, use_awaitable);
    state_ = State::SendingUpstreamRequest;
    co_await http::async_write(upstream_, outbound, use_awaitable);
  }
  state_ = State::WaitingUpstreamHeaders;
  co_await read_response();
}

asio::awaitable<void> Session::read_response() {
  for (unsigned interim = 0; interim <= max_interim_responses; ++interim) {
    ResponseParser parser;
    co_await read_header(upstream_, upstream_buf_, parser, config_.max_upstream_header_bytes);
    const auto& response = parser.get();
    if (response.result_int() / 100 == 1) {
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
  std::string chunk(std::min(limit, config_.max_read_chunk_bytes), '\0');
  if (parser.need_eof()) {
    // Beast charges the entire input span against a close-delimited body limit,
    // even when buffer_body can only consume a prefix. Present each byte once.
    while (upstream_buf_.size() > chunk.size()) {
      auto& body = parser.get().body();
      body.data = chunk.data();
      body.size = chunk.size();
      error_code ec;
      const auto used = parser.put(asio::buffer(upstream_buf_.data(), chunk.size()), ec);
      if (ec && ec != http::error::need_buffer) {
        throw system_error(ec);
      }
      upstream_buf_.consume(used);
      response.body().append(chunk.data(), chunk.size() - body.size);
    }
    upstream_buf_.max_size(chunk.size());
  }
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
  state_ = State::WritingDownstreamHeaders;
  co_await http::async_write_header(downstream_, serializer, use_awaitable);
  state_ = State::Streaming;

  SseFramer framer(config_.max_sse_event_bytes);
  std::string chunk(config_.max_read_chunk_bytes, '\0');
  std::string_view remaining;
  for (;;) {
    if (remaining.empty() && !parser.is_done()) {
      try {
        remaining = co_await read_slice(upstream_, upstream_buf_, parser, chunk);
      } catch (const system_error&) {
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
