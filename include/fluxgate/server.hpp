#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <memory>
#include <unordered_set>

#include "fluxgate/config.hpp"

namespace fluxgate {

class AcAutomaton;
class AdmissionController;
class GatewayStats;
class Session;

// The server and its accept handler live on the same io_context as all sessions.
class Server {
 public:
  Server(boost::asio::io_context& context, Config config);
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;
  Server(Server&&) = delete;
  Server& operator=(Server&&) = delete;
  void start();
  void stop() noexcept;

 private:
  void accept_next();

  const std::shared_ptr<const AcAutomaton> automaton_;
  const Config config_;
  boost::asio::ip::tcp::acceptor acceptor_;
  boost::asio::steady_timer accept_backoff_;
  const std::shared_ptr<AdmissionController> admission_;
  const std::shared_ptr<GatewayStats> stats_;
  using Sessions = std::unordered_set<std::shared_ptr<Session>>;
  std::shared_ptr<Sessions> sessions_ = std::make_shared<Sessions>();
};

}  // namespace fluxgate
