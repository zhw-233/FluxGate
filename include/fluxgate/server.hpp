#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <memory>
#include <unordered_set>

#include "fluxgate/config.hpp"

namespace fluxgate {

class Session;

// The server and its accept handler live on the same io_context as all sessions.
class Server {
 public:
  Server(boost::asio::io_context& context, Config config);
  void start();
  void stop() noexcept;

 private:
  void accept_next();

  const Config config_;
  boost::asio::ip::tcp::acceptor acceptor_;
  std::unordered_set<std::shared_ptr<Session>> sessions_;
};

}  // namespace fluxgate
