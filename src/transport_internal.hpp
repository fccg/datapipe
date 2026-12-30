#pragma once

#include "datapipe/config.hpp"
#include "datapipe/transport.hpp"
#include <memory>

namespace datapipe::detail {

[[nodiscard]] std::unique_ptr<ITransportSender>
CreateInMemBytesSender(const InMemConfig &cfg, const CommonPipeConfig &common);

[[nodiscard]] std::unique_ptr<ITransportReceiver>
CreateInMemBytesReceiver(const InMemConfig &cfg,
                         const CommonPipeConfig &common);

[[nodiscard]] std::unique_ptr<ITransportSender>
CreateFileWalSender(const FileWalConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportReceiver>
CreateFileWalReceiver(const FileWalConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportSender>
CreateNativeSocketSender(const NativeSocketConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportReceiver>
CreateNativeSocketReceiver(const NativeSocketConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportSender>
CreateKafkaSender(const KafkaConfig &cfg);

[[nodiscard]] std::unique_ptr<ITransportReceiver>
CreateKafkaReceiver(const KafkaConfig &cfg);

} // namespace datapipe::detail