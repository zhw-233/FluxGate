#pragma once

#include <boost/asio/awaitable.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http/buffer_body.hpp>
#include <boost/beast/http/parser.hpp>
#include <boost/beast/http/string_body.hpp>
#include <boost/beast/http/verb.hpp>
#include <memory>

#include "fluxgate/config.hpp"

namespace fluxgate {

class Session : public std::enable_shared_from_this<Session> {
 public:
  Session(boost::asio::ip::tcp::socket downstream, const Config& config);

  boost::asio::awaitable<void> run();
  void stop() noexcept;

 private:
  enum class State {
    Accepted,
    ReadingClientRequest,
    RejectingPreCommit,
    ConnectingUpstream,
    SendingUpstreamRequest,
    WaitingUpstreamHeaders,
    WritingDownstreamHeaders,
    Streaming,
    Closing,
    Closed
  };
  enum class CloseReason {
    NormalCompletion,
    RequestRejected,
    UpstreamError,
    EventOverflow,
    DownstreamError,
    ServerStopped,
    InternalError
  };

  using ResponseParser = boost::beast::http::response_parser<boost::beast::http::buffer_body>;
  using Response = boost::beast::http::response<boost::beast::http::string_body>;

  boost::asio::awaitable<void> handle_request();
  boost::asio::awaitable<void> read_response();
  boost::asio::awaitable<void> relay(ResponseParser& parser);
  boost::asio::awaitable<void> stream(ResponseParser& parser);
  boost::asio::awaitable<void> send_json(
      boost::beast::http::status status,
      boost::beast::http::verb allow = boost::beast::http::verb::unknown);
  boost::asio::awaitable<void> send_buffered(Response& response, CloseReason reason);
  [[nodiscard]] bool advance_state(State next) noexcept;
  void close_once(CloseReason reason) noexcept;

  const Config config_;
  boost::asio::ip::tcp::socket downstream_;
  boost::asio::ip::tcp::socket upstream_;
  boost::asio::ip::tcp::resolver resolver_;
  boost::beast::flat_buffer upstream_buf_;
  State state_ = State::Accepted;
  bool head_request_ = false;
  bool closed_ = false;
  CloseReason close_reason_ = CloseReason::NormalCompletion;
};

}  // namespace fluxgate
