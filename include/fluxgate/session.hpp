#pragma once

#include <boost/asio/awaitable.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http/buffer_body.hpp>
#include <boost/beast/http/parser.hpp>
#include <boost/beast/http/string_body.hpp>
#include <boost/beast/http/verb.hpp>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "fluxgate/admission.hpp"
#include "fluxgate/config.hpp"
#include "fluxgate/lifecycle.hpp"
#include "fluxgate/stats.hpp"

namespace fluxgate {

class AcAutomaton;

class Session : public std::enable_shared_from_this<Session> {
 public:
  using OnClose = std::function<void(const std::shared_ptr<Session>&)>;

  Session(boost::asio::ip::tcp::socket downstream, const Config& config,
          std::shared_ptr<AdmissionController> admission, std::shared_ptr<GatewayStats> stats,
          std::shared_ptr<EndpointResolver> resolver = {}, OnClose on_close = {},
          std::shared_ptr<const AcAutomaton> automaton = {});
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  Session(Session&&) = delete;
  Session& operator=(Session&&) = delete;
  ~Session();

  boost::asio::awaitable<void> run();
  void stop() noexcept;
  [[nodiscard]] bool closed() const noexcept {
    return closed_;
  }
  [[nodiscard]] std::size_t pending_outbound_bytes() const noexcept {
    return pending_outbound_ ? pending_outbound_->body().size() : 0;
  }

 private:
  enum class State {
    Accepted,
    ReadingClientRequest,
    Admitting,
    RejectingPreCommit,
    ConnectingUpstream,
    SendingUpstreamRequest,
    WaitingUpstreamHeaders,
    Relaying,
    WritingDownstreamHeaders,
    Streaming,
    Closing,
    Closed
  };

  using Request = boost::beast::http::request<boost::beast::http::string_body>;
  using ResponseParser = boost::beast::http::response_parser<boost::beast::http::buffer_body>;
  using Response = boost::beast::http::response<boost::beast::http::string_body>;

  boost::asio::awaitable<void> handle_request();
  boost::asio::awaitable<void> send_upstream();
  boost::asio::awaitable<void> read_response();
  boost::asio::awaitable<void> relay(ResponseParser& parser);
  boost::asio::awaitable<void> stream(ResponseParser& parser);

  [[nodiscard]] bool read_retired() const noexcept;
  boost::asio::awaitable<bool> read_more(boost::asio::ip::tcp::socket& stream,
                                         boost::beast::flat_buffer& buffer);
  template <class Parser>
  boost::asio::awaitable<void> read_header(boost::asio::ip::tcp::socket& stream,
                                           boost::beast::flat_buffer& buffer, Parser& parser,
                                           std::size_t limit);
  template <class Parser>
  boost::asio::awaitable<void> read_body_some(boost::asio::ip::tcp::socket& stream,
                                              boost::beast::flat_buffer& buffer, Parser& parser,
                                              std::size_t input_limit);
  boost::asio::awaitable<std::string_view> read_slice(ResponseParser& parser, std::string& chunk);

  boost::asio::awaitable<void> send_json(
      boost::beast::http::status status,
      boost::beast::http::verb allow = boost::beast::http::verb::unknown);
  boost::asio::awaitable<void> send_rate_limit(const AdmissionResult& result);
  boost::asio::awaitable<void> send_buffered(Response response, std::optional<CloseReason> reason);
  [[nodiscard]] bool claim_buffered() noexcept;
  boost::asio::awaitable<void> write_buffered(Response response, std::optional<CloseReason> reason);
  void start_write_timer();
  [[nodiscard]] bool finish_write(boost::system::error_code ec) noexcept;
  void pre_commit_timeout();
  void watch_disconnect();
  void close_upstream() noexcept;
  void close_once(std::optional<CloseReason> reason) noexcept;

  const Config config_;
  const std::shared_ptr<const AcAutomaton> automaton_;
  boost::asio::ip::tcp::socket downstream_;
  boost::asio::ip::tcp::socket upstream_;
  const std::shared_ptr<AdmissionController> admission_;
  const std::shared_ptr<GatewayStats> stats_;
  const std::shared_ptr<EndpointResolver> resolver_;
  OnClose on_close_;
  InFlightGuard in_flight_guard_;
  PhaseTimer timer_;
  PhaseTimer::Clock::time_point first_response_deadline_;
  ResponseClaim response_claim_;
  std::optional<Request> pending_outbound_;
  boost::beast::flat_buffer upstream_buf_;
  State state_ = State::Accepted;
  bool head_request_ = false;
  bool writing_upstream_ = false;
  bool disconnect_watch_active_ = false;
  bool closed_ = false;
};

}  // namespace fluxgate
