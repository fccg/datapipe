#pragma once

#include "datapipe/config.hpp"
#include "datapipe/transport.hpp"
#include <memory>

namespace datapipe {

[[nodiscard]] std::unique_ptr<ITransportSender>
CreateTransportSender(const SenderConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportReceiver>
CreateTransportReceiver(const ReceiverConfig &cfg);

} // namespace datapipe