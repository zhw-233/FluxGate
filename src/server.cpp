#include "fluxgate/server.hpp"

#include <boost/asio/co_spawn.hpp>
#include <exception>
#include <iostream>
#include <utility>

#include "fluxgate/session.hpp"

namespace fluxgate {
namespace asio = boost::asio;
using asio::ip::tcp;

Server::Server(asio::io_context& context, Config config)
    : config_(std::move(config)), acceptor_(context) {
  tcp::resolver resolver(context);
  const auto endpoints = resolver.resolve(config_.listen_host, std::to_string(config_.listen_port));
  const auto endpoint = endpoints.begin()->endpoint();
  acceptor_.open(endpoint.protocol());
  acceptor_.set_option(tcp::acceptor::reuse_address(true));
  acceptor_.bind(endpoint);
  acceptor_.listen();
}

void Server::start() {
  accept_next();
}

void Server::accept_next() {
  acceptor_.async_accept([this](boost::system::error_code ec, tcp::socket socket) {
    if (!acceptor_.is_open()) {
      return;
    }
    if (ec) {
      std::cerr << "fluxgate: accept failed: " << ec.message() << '\n';
    } else {
      auto session = std::make_shared<Session>(std::move(socket), config_);
      sessions_.insert(session);
      asio::co_spawn(acceptor_.get_executor(), session->run(),
                     [this, session](std::exception_ptr error) {
                       sessions_.erase(session);
                       if (error) {
                         std::cerr << "fluxgate: unexpected session failure\n";
                       }
                     });
    }
    accept_next();
  });
}

void Server::stop() noexcept {
  boost::system::error_code ignored;
  acceptor_.close(ignored);
  for (const auto& session : sessions_) {
    session->stop();
  }
}

}  // namespace fluxgate
