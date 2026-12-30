#include "datapipe/transport_factory.hpp"
#include "datapipe/detail/overloaded.hpp"
#include "transport_internal.hpp"
#include <variant>

namespace datapipe {

std::unique_ptr<ITransportSender>
CreateTransportSender(const SenderConfig &cfg) {
  return std::visit(detail::Overloaded{
                        [&](const InMemConfig &inmem) {
                          return detail::CreateInMemBytesSender(inmem,
                                                                cfg.common);
                        },
                        [](const FileWalConfig &wal) {
                          return detail::CreateFileWalSender(wal);
                        },
                        [](const NativeSocketConfig &sock) {
                          return detail::CreateNativeSocketSender(sock);
                        },
                        [](const KafkaConfig &kafka) {
                          return detail::CreateKafkaSender(kafka);
                        },
                    },
                    cfg.transport);
}

std::unique_ptr<ITransportReceiver>
CreateTransportReceiver(const ReceiverConfig &cfg) {
  return std::visit(detail::Overloaded{
                        [&](const InMemConfig &inmem) {
                          return detail::CreateInMemBytesReceiver(inmem,
                                                                  cfg.common);
                        },
                        [](const FileWalConfig &wal) {
                          return detail::CreateFileWalReceiver(wal);
                        },
                        [](const NativeSocketConfig &sock) {
                          return detail::CreateNativeSocketReceiver(sock);
                        },
                        [](const KafkaConfig &kafka) {
                          return detail::CreateKafkaReceiver(kafka);
                        },
                    },
                    cfg.transport);
}
} // namespace datapipe
