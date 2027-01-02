#include "fluxgate/session.hpp"

#include <algorithm>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core/string.hpp>
#include <boost/beast/http.hpp>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <initializer_list>
#include <limits>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "fluxgate/header_budget.hpp"
#include "fluxgate/sse_framer.hpp"
#include "fluxgate/sse_redactor.hpp"
#include "redaction_utf8.hpp"

namespace fluxgate {
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
using asio::use_awaitable;
using asio::ip::tcp;
using boost::system::error_code;
using boost::system::system_error;
using std::chrono::milliseconds;

// After the streaming commit the reader itself owns the claim. All other reads
// must yield to a timeout writer, even when their completion was queued with success.
bool Session::read_retired() const noexcept {
  return closed_ || (response_claim_.claimed() && state_ != State::Streaming);
}

asio::awaitable<bool> Session::read_more(tcp::socket& stream, beast::flat_buffer& buffer) {
  const auto size = std::min(http_read_size, buffer.max_size() - buffer.size());
  if (size == 0) {
    throw system_error(http::error::buffer_overflow);
  }
  const bool idle = state_ == State::Relaying || state_ == State::Streaming;
  if (idle) {
    timer_.arm(TimerPhase::StreamIdle, milliseconds(config_.stream_idle_timeout_ms),
               [self = shared_from_this(), expected = state_] {
                 if (self->closed_ || self->state_ != expected) {
                   return;
                 }
                 if (expected == State::Streaming) {
                   self->close_once(CloseReason::StreamIdleTimeout);
                 } else {
                   self->pre_commit_timeout();
                 }
               });
  }
  error_code ec;
  const auto received = co_await stream.async_read_some(buffer.prepare(size),
                                                        asio::redirect_error(use_awaitable, ec));
  if (read_retired()) {
    co_return false;  // Do not disarm the timeout response's write timer.
  }
  if (idle) {
    timer_.disarm();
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
asio::awaitable<void> Session::read_header(tcp::socket& stream, beast::flat_buffer& buffer,
                                           Parser& parser, std::size_t limit) {
  RawHeaderBudget budget(limit);
  std::size_t scanned = 0;
  for (;;) {
    if (scanned == buffer.size()) {
      const bool received = co_await read_more(stream, buffer);
      if (closed_ || response_claim_.claimed()) {
        co_return;
      }
      if (!received) {
        throw system_error(http::error::partial_message);
      }
    }
    const auto* data = static_cast<const char*>(buffer.data().data());
    // Preserve the method before any possible suspension or header parse error.
    // This also covers a fragmented HEAD followed by a request-read timeout.
    if (state_ == State::ReadingClientRequest && scanned < 5 && buffer.size() >= 5) {
      head_request_ = std::string_view(data, 5) == "HEAD ";
    }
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
  // RFC 9112 §6.1 prohibits Transfer-Encoding in HTTP/1.0 messages.
  const auto& message = parser.get();
  const auto encodings = message.count(http::field::transfer_encoding);
  if (encodings > 1 ||
      (encodings == 1 && (message.version() < 11 || !parser.chunked() ||
                          !beast::iequals(message[http::field::transfer_encoding], "chunked")))) {
    throw system_error(http::error::bad_transfer_encoding);
  }
  buffer.consume(used);
}

// Keep put() inside the coroutine. Boost 1.83 can throw length_error when inserting
// trailers, which would otherwise escape a composed read's completion handler.
template <class Parser>
asio::awaitable<void> Session::read_body_some(tcp::socket& stream, beast::flat_buffer& buffer,
                                              Parser& parser, std::size_t input_limit) {
  error_code ec;
  std::size_t minimum = 1;
  for (;;) {
    while (buffer.size() < minimum) {
      const bool received = co_await read_more(stream, buffer);
      if (read_retired()) {
        co_return;
      }
      if (!received) {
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

namespace {

constexpr auto chat_path = "/v1/chat/completions";
constexpr unsigned max_interim_responses = 4;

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

http::response<http::string_body> error_response(http::status status) {
  http::response<http::string_body> response(status, 11);
  response.set(http::field::content_type, "application/json");
  const bool gateway =
      status == http::status::bad_gateway || status == http::status::gateway_timeout;
  response.body() =
      nlohmann::json{{"error",
                      {{"message", std::string(response.reason())},
                       {"type", gateway ? "gateway_error" : "invalid_request_error"}}}}
          .dump();
  return response;
}

}  // namespace

asio::awaitable<std::string_view> Session::read_slice(ResponseParser& parser, std::string& chunk) {
  auto& body = parser.get().body();
  body.data = chunk.data();
  body.size = chunk.size();
  // For close-delimited bodies Beast charges the entire input span, even if
  // buffer_body only consumes a prefix. Present each byte exactly once.
  co_await read_body_some(upstream_, upstream_buf_, parser,
                          parser.need_eof() ? chunk.size() : upstream_buf_.max_size());
  if (read_retired()) {
    co_return std::string_view{};
  }
  co_return std::string_view(chunk.data(), chunk.size() - body.size);
}

Session::Session(tcp::socket downstream, const Config& config,
                 std::shared_ptr<AdmissionController> admission,
                 std::shared_ptr<GatewayStats> stats, std::shared_ptr<EndpointResolver> resolver,
                 OnClose on_close, std::shared_ptr<const AcAutomaton> automaton)
    : config_(config),
      automaton_(std::move(automaton)),
      downstream_(std::move(downstream)),
      upstream_(downstream_.get_executor()),
      admission_(std::move(admission)),
      stats_(std::move(stats)),
      resolver_(resolver ? std::move(resolver)
                         : std::make_shared<AsioEndpointResolver>(downstream_.get_executor())),
      on_close_(std::move(on_close)),
      timer_(downstream_.get_executor()),
      upstream_buf_(config_.max_upstream_header_bytes + http_read_size) {
  if (config_.redact_mode != RedactMode::Off) {
    if (!automaton_) {
      throw std::invalid_argument("redaction requires a compiled automaton");
    }
    if (!redaction::valid_literal(config_.redact_replacement, redaction::max_replacement_bytes)) {
      throw std::invalid_argument("invalid redaction replacement");
    }
  }
  error_code ignored;
  downstream_.set_option(tcp::no_delay(true), ignored);
  stats_->connection_opened();
}

Session::~Session() {
  // The context may be destroyed without running outstanding handlers. The
  // guard and sockets also release their resources via their destructors.
  if (!closed_) {
    stats_->connection_closed(CloseReason::InternalError);
  }
}

void Session::stop() noexcept {
  close_once(CloseReason::ServerStopped);
}

void Session::close_upstream() noexcept {
  resolver_->cancel();
  if (!writing_upstream_) {
    pending_outbound_.reset();
  }
  error_code ignored;
  upstream_.shutdown(tcp::socket::shutdown_both, ignored);
  upstream_.close(ignored);
}

void Session::close_once(std::optional<CloseReason> reason) noexcept {
  if (closed_) {
    return;
  }
  closed_ = true;
  state_ = State::Closing;
  disconnect_watch_active_ = false;
  timer_.disarm();
  close_upstream();
  error_code ignored;
  downstream_.shutdown(tcp::socket::shutdown_both, ignored);
  downstream_.close(ignored);
  in_flight_guard_.release();
  stats_->connection_closed(reason);
  state_ = State::Closed;
  if (on_close_) {
    try {
      on_close_(shared_from_this());
    } catch (...) {
      // The server also unregisters closed sessions on coroutine completion.
    }
  }
}

void Session::watch_disconnect() {
  downstream_.async_wait(tcp::socket::wait_read, [self = shared_from_this()](error_code ec) {
    if (self->closed_ || !self->disconnect_watch_active_ || ec == asio::error::operation_aborted) {
      return;
    }
    if (ec) {
      self->close_once(CloseReason::ClientDisconnected);
      return;
    }
    char byte = 0;
    error_code peek_ec;
    const auto bytes =
        self->downstream_.receive(asio::buffer(&byte, 1), tcp::socket::message_peek, peek_ec);
    if (peek_ec == asio::error::would_block || peek_ec == asio::error::try_again ||
        peek_ec == asio::error::interrupted) {
      self->watch_disconnect();
    } else if (peek_ec || bytes == 0) {
      self->close_once(CloseReason::ClientDisconnected);
    } else {
      // An unread pipelined byte would make every subsequent wait immediately ready.
      self->disconnect_watch_active_ = false;
    }
  });
}

bool Session::claim_buffered() noexcept {
  if (closed_ || !response_claim_.try_claim()) {
    return false;
  }
  const bool had_upstream = state_ == State::ConnectingUpstream ||
                            state_ == State::SendingUpstreamRequest ||
                            state_ == State::WaitingUpstreamHeaders || state_ == State::Relaying;
  state_ = State::RejectingPreCommit;
  disconnect_watch_active_ = false;
  timer_.disarm();
  if (had_upstream) {
    // Release upstream socket, pending request body, and admission slot immediately
    // without waiting for a potentially slow downstream error write or stuck DNS lookup.
    close_upstream();
    in_flight_guard_.release();
  }
  return true;
}

void Session::pre_commit_timeout() {
  const bool reading_request = state_ == State::ReadingClientRequest;
  if (!claim_buffered()) {
    return;
  }
  if (reading_request) {
    // No downstream write or disconnect watch has been started in this phase.
    error_code ignored;
    downstream_.cancel(ignored);
  }
  const auto status =
      reading_request ? http::status::request_timeout : http::status::gateway_timeout;
  const auto reason =
      reading_request ? CloseReason::RequestReadTimeout : CloseReason::UpstreamTimeout;
  try {
    asio::co_spawn(downstream_.get_executor(), write_buffered(error_response(status), reason),
                   [self = shared_from_this()](std::exception_ptr error) {
                     if (error) {
                       self->close_once(CloseReason::InternalError);
                     }
                   });
  } catch (...) {
    close_once(CloseReason::InternalError);
  }
}

void Session::start_write_timer() {
  timer_.arm(TimerPhase::DownstreamWrite, milliseconds(config_.downstream_write_timeout_ms),
             [self = shared_from_this(), expected = state_] {
               if (!self->closed_ && self->state_ == expected) {
                 self->close_once(CloseReason::DownstreamWriteTimeout);
               }
             });
}

bool Session::finish_write(error_code ec) noexcept {
  if (closed_) {
    return false;
  }
  timer_.disarm();
  if (ec) {
    close_once(CloseReason::DownstreamError);
    return false;
  }
  return true;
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
    if (closed_ || (response_claim_.claimed() && state_ == State::RejectingPreCommit)) {
      co_return;
    }
    close_once(CloseReason::InternalError);
    throw;
  }

  // A cancelled or late resolver/read may resume while the timeout write is pending.
  if (closed_ || (response_claim_.claimed() && state_ == State::RejectingPreCommit)) {
    co_return;
  }
  try {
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
      case State::Relaying:
        co_return co_await send_json(http::status::bad_gateway);
      default:
        close_once(CloseReason::InternalError);
    }
  } catch (...) {
    close_once(CloseReason::InternalError);
    throw;
  }
}

asio::awaitable<void> Session::send_json(http::status status, http::verb allow) {
  auto response = error_response(status);
  if (allow != http::verb::unknown) {
    response.set(http::field::allow, http::to_string(allow));
  }
  return send_buffered(std::move(response), status == http::status::bad_gateway
                                                ? CloseReason::UpstreamError
                                                : CloseReason::RequestRejected);
}

asio::awaitable<void> Session::send_rate_limit(const AdmissionResult& result) {
  const bool full = result.status == AdmissionStatus::MaxInFlightExceeded;
  Response response(http::status::too_many_requests, 11);
  response.set(http::field::content_type, "application/json");
  response.set(http::field::retry_after, std::to_string(result.retry_after_seconds));
  response.body() =
      nlohmann::json{{"error",
                      {{"message", full ? "Too many concurrent requests" : "Rate limit exceeded"},
                       {"type", "rate_limit_error"},
                       {"code", full ? "max_in_flight_exceeded" : "rpm_limit_exceeded"}}}}
          .dump();
  return send_buffered(std::move(response), CloseReason::RateLimited);
}

asio::awaitable<void> Session::send_buffered(Response response, std::optional<CloseReason> reason) {
  if (!claim_buffered()) {
    co_return;
  }
  try {
    co_await write_buffered(std::move(response), reason);
  } catch (...) {
    // This coroutine owns the response, so a setup failure must also close it.
    close_once(CloseReason::InternalError);
    throw;
  }
}

asio::awaitable<void> Session::write_buffered(Response response,
                                              std::optional<CloseReason> reason) {
  if (closed_) {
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
  start_write_timer();
  co_await http::async_write(downstream_, response, asio::redirect_error(use_awaitable, ec));
  if (finish_write(ec)) {
    close_once(reason);
  }
}

asio::awaitable<void> Session::handle_request() {
  state_ = State::ReadingClientRequest;
  timer_.arm(TimerPhase::RequestRead, milliseconds(config_.request_read_timeout_ms),
             [self = shared_from_this()] {
               if (!self->closed_ && self->state_ == State::ReadingClientRequest) {
                 self->pre_commit_timeout();
               }
             });
  {
    beast::flat_buffer buffer(config_.max_request_header_bytes + http_read_size);
    http::request_parser<http::string_body> parser;
    co_await read_header(downstream_, buffer, parser, config_.max_request_header_bytes);
    if (closed_ || response_claim_.claimed()) {
      co_return;
    }
    auto& request = parser.get();
    head_request_ = request.method() == http::verb::head;
    if (request.version() != 11) {
      co_return co_await send_json(http::status::http_version_not_supported);
    }
    if (request.count(http::field::host) != 1 || !valid_authority(request[http::field::host])) {
      co_return co_await send_json(http::status::bad_request);
    }
    const bool admin = request.target() == "/healthz" || request.target() == "/stats";
    if (!admin && request.target() != chat_path) {
      co_return co_await send_json(http::status::not_found);
    }
    const auto allowed = admin ? http::verb::get : http::verb::post;
    if (request.method() != allowed) {
      co_return co_await send_json(http::status::method_not_allowed, allowed);
    }
    if (admin) {
      timer_.disarm();
      Response response(http::status::ok, 11);
      response.set(http::field::content_type, "application/json");
      response.body() =
          request.target() == "/stats" ? stats_->to_json(*admission_).dump() : R"({"status":"ok"})";
      co_return co_await send_buffered(std::move(response), std::nullopt);
    }
    if (request.find(http::field::expect) != request.end()) {
      co_return co_await send_json(http::status::expectation_failed);
    }
    const auto [ce_first, ce_last] = request.equal_range(http::field::content_encoding);
    for (auto it = ce_first; it != ce_last; ++it) {
      if (!beast::iequals(trim_ows(it->value()), "identity")) {
        co_return co_await send_json(http::status::unsupported_media_type);
      }
    }
    // Snapshot both identity and forwarded fields before Beast can merge trailers.
    const auto key = extract_admission_key(request);
    if (!key) {
      co_return co_await send_json(http::status::bad_request);
    }
    parser.body_limit(config_.max_request_body_bytes);
    if (parser.content_length().value_or(0) > config_.max_request_body_bytes) {
      co_return co_await send_json(http::status::payload_too_large);
    }
    auto& outbound = pending_outbound_.emplace(http::verb::post, chat_path, 11);
    copy_fields(request, outbound,
                {http::field::content_type, http::field::authorization, http::field::accept});
    while (!parser.is_done()) {
      co_await read_body_some(downstream_, buffer, parser, buffer.max_size());
      if (closed_ || response_claim_.claimed()) {
        co_return;
      }
    }
    timer_.disarm();
    state_ = State::Admitting;
    auto result = admission_->try_admit(*key);
    stats_->record_admission(result.status);
    if (result.status != AdmissionStatus::Admitted) {
      pending_outbound_.reset();
      co_return co_await send_rate_limit(result);
    }
    in_flight_guard_ = std::move(result.guard);
    outbound.body() = std::move(request.body());
  }  // Discard the parser and any coalesced pipelined bytes before watching the socket.
  co_await send_upstream();
  if (closed_ || response_claim_.claimed()) {
    co_return;
  }
  state_ = State::WaitingUpstreamHeaders;
  co_await read_response();
}

asio::awaitable<void> Session::send_upstream() {
  state_ = State::ConnectingUpstream;
  first_response_deadline_ =
      PhaseTimer::Clock::now() + milliseconds(config_.first_response_timeout_ms);
  timer_.arm_until(TimerPhase::FirstResponse, first_response_deadline_,
                   [self = shared_from_this()] {
                     if (!self->closed_ && (self->state_ == State::ConnectingUpstream ||
                                            self->state_ == State::SendingUpstreamRequest ||
                                            self->state_ == State::WaitingUpstreamHeaders)) {
                       self->pre_commit_timeout();
                     }
                   });
  error_code ec;
  downstream_.non_blocking(true, ec);
  if (ec) {
    close_once(CloseReason::DownstreamError);
    co_return;
  }
  disconnect_watch_active_ = true;
  watch_disconnect();

  const auto& host = config_.upstream_host;
  const auto port = std::to_string(config_.upstream_port);
  const auto authority = host.find(':') == std::string::npos ? host : "[" + host + "]";
  auto& outbound = *pending_outbound_;
  outbound.set(http::field::host, authority + ":" + port);
  outbound.set(http::field::accept_encoding, "identity");
  outbound.set(http::field::connection, "close");
  outbound.content_length(outbound.body().size());

  const auto endpoints = co_await resolver_->async_resolve(host, port);
  if (closed_ || response_claim_.claimed() || !pending_outbound_) {
    co_return;
  }
  co_await asio::async_connect(upstream_, endpoints, use_awaitable);
  if (closed_ || response_claim_.claimed() || !pending_outbound_) {
    co_return;
  }
  state_ = State::SendingUpstreamRequest;
  upstream_.set_option(tcp::no_delay(true), ec);
  struct UpstreamWriteGuard {
    Session* self;
    ~UpstreamWriteGuard() {
      self->writing_upstream_ = false;
      self->pending_outbound_.reset();
    }
  };
  writing_upstream_ = true;
  const UpstreamWriteGuard write_guard{this};
  co_await http::async_write(upstream_, *pending_outbound_, use_awaitable);
}

asio::awaitable<void> Session::read_response() {
  for (unsigned interim = 0; interim <= max_interim_responses; ++interim) {
    ResponseParser parser;
    co_await read_header(upstream_, upstream_buf_, parser, config_.max_upstream_header_bytes);
    if (closed_ || response_claim_.claimed()) {
      co_return;
    }
    const auto& response = parser.get();
    const unsigned status_int = response.result_int();
    if (status_int < 100 || status_int > 599 || status_int == 101) {
      co_return co_await send_json(http::status::bad_gateway);
    }
    if (status_int < 200) {
      continue;
    }
    timer_.disarm();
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
  state_ = State::Relaying;
  const auto limit = config_.max_error_body_bytes;
  parser.body_limit(limit);
  if (!parser.is_done() && parser.content_length().value_or(0) > limit) {
    co_return co_await send_json(http::status::bad_gateway);
  }

  Response response;
  response.version(11);
  response.result(parser.get().result_int());
  copy_fields(parser.get(), response,
              {http::field::content_type, http::field::retry_after, http::field::www_authenticate,
               http::field::allow});
  if (response.result() == http::status::not_modified &&
      !connection_field(parser.get(), http::field::content_length)) {
    response.content_length(parser.content_length());
  }
  std::string chunk(std::min(limit, config_.max_read_chunk_bytes), '\0');
  while (!parser.is_done()) {
    const auto decoded = co_await read_slice(parser, chunk);
    if (closed_ || response_claim_.claimed()) {
      co_return;
    }
    if (decoded.size() > limit - response.body().size()) {
      co_return co_await send_json(http::status::bad_gateway);
    }
    response.body().append(decoded);
  }
  co_await send_buffered(std::move(response), CloseReason::NormalCompletion);
}

asio::awaitable<void> Session::stream(ResponseParser& parser) {
  parser.body_limit(boost::none);
  http::response<http::empty_body> response(http::status::ok, 11);
  response.set(http::field::content_type, "text/event-stream; charset=utf-8");
  response.set(http::field::cache_control, "no-cache");
  response.set(http::field::connection, "close");
  response.chunked(true);
  http::response_serializer<http::empty_body> serializer(response);
  if (closed_ || !response_claim_.try_claim()) {
    co_return;
  }
  state_ = State::WritingDownstreamHeaders;
  error_code ec;
  start_write_timer();
  co_await http::async_write_header(downstream_, serializer,
                                    asio::redirect_error(use_awaitable, ec));
  if (!finish_write(ec)) {
    co_return;
  }
  state_ = State::Streaming;

  SseFramer framer(config_.max_sse_event_bytes);
  Utf8BomFilter bom;
  std::optional<SseJsonRedactor> redactor;
  if (config_.redact_mode != RedactMode::Off) {
    redactor.emplace(automaton_, config_.redact_mode, config_.redact_replacement,
                     config_.max_sse_event_bytes);
  }
  std::string outbound_frame;
  std::string chunk(config_.max_read_chunk_bytes, '\0');
  std::string_view remaining;
  while (!closed_) {
    if (remaining.empty() && !parser.is_done()) {
      try {
        const auto decoded = co_await read_slice(parser, chunk);
        if (closed_) {
          co_return;
        }
        remaining = decoded;
        if (redactor) {
          const auto prefix = bom.consume(remaining, parser.is_done());
          // A partial BOM contains no line breaks, so it cannot dispatch an event.
          if (!prefix.empty() && framer.feed(prefix).status == SseFramer::Status::Overflow) {
            close_once(CloseReason::EventOverflow);
            co_return;
          }
        }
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
    if (result.status == SseFramer::Status::NeedMore) {
      continue;
    }
    if (result.status == SseFramer::Status::Overflow) {
      close_once(CloseReason::EventOverflow);
      co_return;
    }

    if (redactor) {
      if (result.status == SseFramer::Status::Event) {
        // finish() can resolve an exact-cap CR into one last event before EOF.
        redactor->feed_event(result.event);
      } else {
        // Incomplete becomes a sticky RedactionError without flushing held text.
        redactor->finish_stream(result.status);
      }
      using Status = SseJsonRedactor::Status;
      auto status = redactor->next_frame(outbound_frame);
      while (status == Status::Frame) {
        start_write_timer();
        co_await asio::async_write(downstream_, http::make_chunk(asio::buffer(outbound_frame)),
                                   asio::redirect_error(use_awaitable, ec));
        if (!finish_write(ec)) {
          co_return;
        }
        status = redactor->next_frame(outbound_frame);
      }
      if (status == Status::NeedMore) {
        continue;
      }
      if (status != Status::Done) {
        close_once(status == Status::EventOverflow ? CloseReason::EventOverflow
                                                   : CloseReason::RedactionError);
        co_return;
      }
    } else if (result.status == SseFramer::Status::Event) {
      start_write_timer();
      co_await asio::async_write(downstream_, http::make_chunk(asio::buffer(result.event)),
                                 asio::redirect_error(use_awaitable, ec));
      if (!finish_write(ec)) {
        co_return;
      }
      continue;
    }

    // Redaction reached Done, or pass-through reached Complete or Incomplete.
    start_write_timer();
    co_await asio::async_write(downstream_, http::make_chunk_last(),
                               asio::redirect_error(use_awaitable, ec));
    if (finish_write(ec)) {
      close_once(CloseReason::NormalCompletion);
    }
    co_return;
  }
}

}  // namespace fluxgate
