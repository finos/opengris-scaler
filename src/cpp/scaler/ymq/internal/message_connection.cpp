#include "scaler/ymq/internal/message_connection.h"

#include <cassert>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <new>
#include <utility>
#include <vector>

#include "scaler/ymq/buffered_bytes.h"
#include "scaler/ymq/configuration.h"

namespace scaler {
namespace ymq {
namespace internal {

MessageConnection::MessageConnection(
    scaler::wrapper::uv::Loop& loop,
    Identity localIdentity,
    std::optional<Identity> remoteIdentity,
    RemoteIdentityCallback onRemoteIdentityCallback,
    RemoteDisconnectCallback onRemoteDisconnectCallback,
    RecvMessageCallback onRecvMessageCallback) noexcept
    : _loop(loop)
    , _localIdentity(std::move(localIdentity))
    , _remoteIdentity(std::move(remoteIdentity))
    , _onRemoteIdentityCallback(std::move(onRemoteIdentityCallback))
    , _onRemoteDisconnectCallback(std::move(onRemoteDisconnectCallback))
    , _onRecvMessageCallback(std::move(onRecvMessageCallback))
{
    initialize();
}

MessageConnection::~MessageConnection() noexcept
{
    if (connected()) {
        shutdownClient();
    }

    // Fail all pending send operations
    while (!_sendPending.empty()) {
        auto& callback = _sendPending.front()._onSendDone;
        callback(std::unexpected(Error {Error::ErrorCode::SocketStopRequested}));
        _sendPending.pop();
    }
}

MessageConnection::State MessageConnection::state() const noexcept
{
    return _state;
}

bool MessageConnection::connected() const noexcept
{
    return _state == State::Connected || _state == State::Established;
}

bool MessageConnection::established() const noexcept
{
    return _state == State::Established;
}

void MessageConnection::connect(Client client) noexcept
{
    assert(!connected());

    _client = std::move(client);
    _state  = State::Connected;

    UV_EXIT_ON_ERROR(_client->setNoDelay(true));

    // A socket option the platform refuses is not worth taking the process down for, so log it and carry on
    // with a connection that just cannot detect an idle peer going away.
    if (auto result = _client->setKeepAlive(true, tcpKeepAliveDelaySeconds); !result.has_value()) {
        _logger.log(
            Logger::LoggingLevel::warning,
            "Could not enable TCP keep-alive: ",
            result.error().name(),
            ": ",
            result.error().message());
    }

    UV_EXIT_ON_ERROR(_client->readStart(std::bind_front(&MessageConnection::onRead, this)));
    processSendQueue();
}

void MessageConnection::disconnect() noexcept
{
    assert(connected());

    shutdownClient();

    initialize();
}

void MessageConnection::abort() noexcept
{
    assert(connected());

    _client->readStop();

    auto result = _client->closeReset();
    if (!result.has_value() && result.error() != scaler::wrapper::uv::Error {UV_ENOTSUP}) {
        UV_EXIT_ON_ERROR(std::move(result));
    }

    initialize();
}

const Identity& MessageConnection::localIdentity() const noexcept
{
    return _localIdentity;
}

const std::optional<Identity>& MessageConnection::remoteIdentity() const noexcept
{
    return _remoteIdentity;
}

void MessageConnection::sendMessage(std::unique_ptr<Bytes> messagePayload, SendMessageCallback onMessageSent) noexcept
{
    // Heap allocate the header buffer until the send completes.
    std::unique_ptr<Header> header = std::make_unique<Header>(messagePayload->size());

    const std::vector<std::span<const uint8_t>> buffers {
        std::span<const uint8_t> {reinterpret_cast<const uint8_t*>(header.get()), sizeof(Header)},  // header
        std::span<const uint8_t> {messagePayload->data(), messagePayload->size()}                   // payload
    };

    send(
        std::move(buffers),
        [header         = std::move(header),
         messagePayload = std::move(messagePayload),
         onMessageSent  = std::move(onMessageSent)](std::expected<void, Error> result) mutable {
            onMessageSent(std::move(result), std::move(messagePayload));
        });
}

void MessageConnection::shutdownClient() noexcept
{
    assert(connected());

    _client->readStop();

    // Call shutdown() on the client socket *before* closing it. This forces a FIN segment.
    // We transfer ownership of the Client instance to the shutdown callback. As the Client destructor implicitly calls
    // close(), the instance must remain alive until shutdown() completes, or else it might trigger a RST segment.
    // By moving its ownership to the shutdown()'s callback, close() is guaranteed to be called only after the callback
    // completes.

    auto lingeringClient = std::make_shared<LingeringClient>(
        LingeringClient {std::move(_client.value()), UV_EXIT_ON_ERROR(scaler::wrapper::uv::Timer::init(_loop))});
    _client.reset();

    auto shutdownCallback = [lingeringClient](std::expected<void, scaler::wrapper::uv::Error> result) noexcept {
        if (!result.has_value() && isConnectionError(result.error())) {
            return;  // Ignore connection errors during shutdown
        }

        if (!result.has_value() && result.error().code() == UV_ECANCELED) {
            return;  // The linger timer closed the connection before the remote read our remaining writes
        }

        UV_EXIT_ON_ERROR(result);
    };

    auto result = lingeringClient->_client.shutdown(std::move(shutdownCallback));
    if (!result.has_value() && isConnectionError(result.error())) {
        return;  // Ignore connection errors during shutdown
    }

    UV_EXIT_ON_ERROR(result);

    // A remote that stopped reading never lets the writes drain, so the shutdown cannot wait for them forever.
    UV_EXIT_ON_ERROR(lingeringClient->_lingerTimer.start(
        shutdownLingerTimeout,
        std::nullopt,
        std::bind_front(&MessageConnection::onLingerTimeout, std::weak_ptr<LingeringClient>(lingeringClient))));
}

void MessageConnection::onLingerTimeout(std::weak_ptr<LingeringClient> weakLingeringClient) noexcept
{
    // Weak, as the lingering client owns this timer and closes it when destroyed.
    std::shared_ptr<LingeringClient> lingeringClient = weakLingeringClient.lock();
    assert(lingeringClient != nullptr);

    Client client = std::move(lingeringClient->_client);

    // libuv refuses to reset a TCP stream whose shutdown started, and IPC has no reset: these close when destroyed.
    auto result = client.closeReset();
    if (!result.has_value() && result.error() != scaler::wrapper::uv::Error {UV_EINVAL} &&
        result.error() != scaler::wrapper::uv::Error {UV_ENOTSUP}) {
        UV_EXIT_ON_ERROR(std::move(result));
    }
}

void MessageConnection::initialize() noexcept
{
    _client           = std::nullopt;
    _clientAborted    = std::make_shared<bool>(false);
    _writeCancelError = std::make_shared<Error::ErrorCode>(Error::ErrorCode::SocketStopRequested);
    _eofTimer         = std::nullopt;
    _state            = State::Disconnected;
    _recvCurrent      = RecvOperation {};
    _recvMessageBytes = 0;

    sendHandshake();
    recvMagicNumber();
}

void MessageConnection::send(std::vector<std::span<const uint8_t>> buffers, SendCallback callback) noexcept
{
    SendOperation operation;
    operation._buffers    = std::move(buffers);
    operation._onSendDone = std::move(callback);

    _sendPending.push(std::move(operation));

    if (connected()) {
        processSendQueue();
    }
}

void MessageConnection::recv(size_t size, RecvCallback callback) noexcept
{
    assert(
        (!_recvCurrent._buffer || _recvCurrent._cursor == _recvCurrent._buffer->size()) &&
        "previous recv() call not yet completed");

    _recvCurrent._cursor = 0;

    // nothrow: on macOS operator new can bind to the system C++ runtime, whose bad_alloc this library cannot catch.
    std::unique_ptr<uint8_t[]> data {new (std::nothrow) uint8_t[size]()};
    if (data == nullptr) {
        _logger.log(Logger::LoggingLevel::error, "Failed to allocate ", size, " bytes.");
        onRemoteDisconnect(DisconnectReason::Aborted);
        return;
    }

    _recvCurrent._buffer = std::make_unique<BufferedBytes>(std::move(data), size);

    if (size == 0) {
        // Empty read, complete immediately with an empty buffer.
        callback(std::move(_recvCurrent._buffer));
        return;
    }

    _recvCurrent._onRecvDone = std::move(callback);
}

void MessageConnection::sendHandshake() noexcept
{
    assert(_sendPending.empty() && "handshake should be sent first");

    // Magic string
    const std::vector<std::span<const uint8_t>> magicStringBuffer {std::span<const uint8_t> {magicString}};
    send(std::move(magicStringBuffer), []([[maybe_unused]] std::expected<void, Error> result) {});

    // Identity
    auto identityBytes = std::make_unique<BufferedBytes>(_localIdentity.data(), _localIdentity.size());
    sendMessage(
        std::move(identityBytes),
        []([[maybe_unused]] std::expected<void, Error> result, [[maybe_unused]] std::unique_ptr<Bytes>) {});
}

void MessageConnection::recvMagicNumber() noexcept
{
    recv(magicString.size(), [this](std::unique_ptr<Bytes> payload) {
        assert(connected());
        assert(payload->size() == magicString.size());

        const bool magicIsValid = std::memcmp(payload->data(), magicString.data(), magicString.size()) == 0;

        if (!magicIsValid) {
            _logger.log(
                Logger::LoggingLevel::error,
                "Invalid YMQ magic string received: the remote end runs another YMQ version, or another protocol");
            onRemoteDisconnect(DisconnectReason::ProtocolMismatch);
            return;
        }

        recvMessage();  // next, expect the remote identity message.
    });
}

void MessageConnection::recvMessage() noexcept
{
    _recvMessageBytes = 0;

    recv(sizeof(Header), [this](std::unique_ptr<Bytes> headerPayload) {
        assert(connected());

        Header header;
        std::memcpy(&header, headerPayload->data(), sizeof(Header));

        recv(header, [this](std::unique_ptr<Bytes> messagePayload) {
            assert(connected());

            if (!established()) {
                // First message received is the remote identity
                onRemoteIdentity(std::move(messagePayload));
            } else {
                _onRecvMessageCallback(std::move(messagePayload));
            }

            recvMessage();  // next message
        });
    });
}

void MessageConnection::noteAbort(
    bool& clientAborted, const std::expected<void, scaler::wrapper::uv::Error>& result) noexcept
{
    if (!result.has_value() && isAbortConsumedByWrite(result.error())) {
        clientAborted = true;
    }
}

void MessageConnection::onWriteDone(
    SendCallback callback,
    std::shared_ptr<bool> clientAborted,
    Error::ErrorCode writeCancelError,
    std::expected<void, scaler::wrapper::uv::Error> result) noexcept
{
    noteAbort(*clientAborted, result);

    if (!result.has_value()) {
        const scaler::wrapper::uv::Error& error = result.error();

        if (isConnectionError(error)) {
            // Connection closed/failed WHILE libuv issued the write to the OS.
            // No need to handle this disconnect event, as this will be handled by onRead().
            callback({});
            return;
        } else if (error.code() == UV_ECANCELED) {
            // Connection closed/failed BEFORE libuv issued the write to the OS.
            // FIXME: as we are certain these bytes haven't been issued on the wire, we could requeue these messages
            // in case the connection is later re-established. But we can't be sure the MessageConnection object is
            // still live, as this callback might be called after the connection object got destroyed.
            callback(std::unexpected(Error {writeCancelError}));
            return;
        } else {
            // Unexpected error
            UV_EXIT_ON_ERROR(result);
        }
    }

    callback({});
}

void MessageConnection::onRead(std::expected<std::span<const uint8_t>, scaler::wrapper::uv::Error> result) noexcept
{
    assert(connected());

    if (!result.has_value()) {
        const scaler::wrapper::uv::Error& error = result.error();

        if (error.code() == UV_EOF) {
            if (_recvMessageBytes > 0) {
                _logger.log(
                    Logger::LoggingLevel::warning,
                    "Connection to ",
                    _remoteIdentity.value_or("an unidentified remote"),
                    " ended in the middle of a message, dropping its first ",
                    _recvMessageBytes,
                    " bytes");
            }

            // A write notes a reset it consumed before the timers run. libuv reports a reset behind unread data as EOF.
            _client->readStop();
            _eofTimer = UV_EXIT_ON_ERROR(scaler::wrapper::uv::Timer::init(_loop));
            UV_EXIT_ON_ERROR(_eofTimer->start(std::chrono::milliseconds {0}, std::nullopt, [this]() {
                onRemoteDisconnect(*_clientAborted ? DisconnectReason::Aborted : DisconnectReason::Disconnected);
            }));
            return;
        } else if (error.code() == UV_EPROTO) {
            _logger.log(
                Logger::LoggingLevel::error,
                "TLS failed on the connection to ",
                _remoteIdentity.value_or("an unidentified remote"),
                ": the remote may not use TLS");
            onRemoteDisconnect(DisconnectReason::Aborted);
            return;
        } else if (isConnectionError(error)) {
            // Connection aborted unexpectedly
            onRemoteDisconnect(DisconnectReason::Aborted);
            return;
        } else {
            // Unexpected error
            UV_EXIT_ON_ERROR(result);
            return;
        }
    }

    const std::span<const uint8_t> data = result.value();
    size_t offset                       = 0;

    while (offset < data.size() && connected()) {
        // Read into the current receive buffer
        assert(
            _recvCurrent._buffer && _recvCurrent._cursor < _recvCurrent._buffer->size() &&
            "no receive operation in progress");

        const size_t readCount = std::min(_recvCurrent._buffer->size() - _recvCurrent._cursor, data.size() - offset);
        uint8_t* readDest      = _recvCurrent._buffer->data() + _recvCurrent._cursor;

        std::memcpy(readDest, data.subspan(offset).data(), readCount);

        _recvCurrent._cursor += readCount;
        _recvMessageBytes += readCount;
        offset += readCount;

        // If the receive buffer is full, invoke the callback
        if (_recvCurrent._cursor == _recvCurrent._buffer->size()) {
            _recvCurrent._onRecvDone(std::move(_recvCurrent._buffer));
        }
    }
}

void MessageConnection::onRemoteIdentity(std::unique_ptr<Bytes> payload) noexcept
{
    assert(connected());
    assert(!established());

    Identity receivedIdentity = payload->asString().value_or("");

    if (_remoteIdentity.has_value() && *_remoteIdentity != receivedIdentity) {
        _logger.log(
            Logger::LoggingLevel::error,
            "Received identity (",
            receivedIdentity,
            ") does not match previously known identity (",
            *_remoteIdentity,
            ")");
        onRemoteDisconnect(DisconnectReason::Aborted);
        return;
    }

    _remoteIdentity = std::move(receivedIdentity);
    _state          = State::Established;
    _onRemoteIdentityCallback(*_remoteIdentity);
}

void MessageConnection::onRemoteDisconnect(MessageConnection::DisconnectReason reason) noexcept
{
    assert(connected());

    *_writeCancelError = Error::ErrorCode::ConnectionLost;

    if (reason == DisconnectReason::Disconnected) {
        shutdownClient();
    }

    initialize();

    _onRemoteDisconnectCallback(reason);
}

void MessageConnection::processSendQueue() noexcept
{
    assert(connected());

    while (!_sendPending.empty()) {
        SendOperation operation = std::move(_sendPending.front());
        _sendPending.pop();

        processSendOperation(std::move(operation));
    }
}

void MessageConnection::processSendOperation(SendOperation operation) noexcept
{
    // Calculate total size of all buffers
    size_t totalSize = 0;
    for (const auto& buffer: operation._buffers) {
        totalSize += buffer.size();
    }

    // Make the callback own the operation's callback
    auto callback = [onSendDone    = std::move(operation._onSendDone),
                     clientAborted = _clientAborted,
                     writeCancelError =
                         _writeCancelError](std::expected<void, scaler::wrapper::uv::Error> result) mutable {
        onWriteDone(std::move(onSendDone), std::move(clientAborted), *writeCancelError, std::move(result));
    };

    // uv_write() normally delivers errors asynchronously via the callback, but returns UV_ENOTCONN synchronously
    // (without invoking the callback) if the socket is already torn down at call time. This can happen in a narrow
    // accept-then-write race: onConnect() drains the pending send queue immediately after a peer is accepted, but
    // the peer may have disconnected between accept() and this write(). Tolerate UV_ENOTCONN silently here -
    // onRead() will detect and propagate the disconnect through the normal disconnect path.

    if (totalSize <= maxWriteBufferSize) {
        // Small message: all buffers in one syscall
        auto result = _client->write(
            std::span<const std::span<const uint8_t>> {operation._buffers.data(), operation._buffers.size()},
            std::move(callback));
        if (!result.has_value() && result.error().code() != UV_ENOTCONN)
            UV_EXIT_ON_ERROR(result);
    } else {
        // Large message: chunk the buffers in write() calls of up to maxWriteBufferSize.
        //
        // Not doing this makes some OSes fail (macOS, Windows) with EINVAL as these don't support large writes.
        size_t offset = 0;
        for (const auto& buffer: operation._buffers) {
            for (size_t bufferOffset = 0; bufferOffset < buffer.size(); bufferOffset += maxWriteBufferSize) {
                const size_t chunkSize = std::min(buffer.size() - bufferOffset, maxWriteBufferSize);
                const std::span<const uint8_t> chunk {buffer.data() + bufferOffset, chunkSize};

                const bool isLastChunk = (offset + bufferOffset + chunkSize >= totalSize);

                if (!isLastChunk) {
                    auto result = _client->write(
                        std::span(&chunk, 1),
                        [clientAborted = _clientAborted](auto chunkResult) { noteAbort(*clientAborted, chunkResult); });
                    if (!result.has_value()) {
                        if (result.error().code() != UV_ENOTCONN)
                            UV_EXIT_ON_ERROR(result);
                        return;
                    }
                } else {
                    // Attach the callback to the last write() call.
                    auto result = _client->write(std::span(&chunk, 1), std::move(callback));
                    if (!result.has_value() && result.error().code() != UV_ENOTCONN)
                        UV_EXIT_ON_ERROR(result);
                }
            }
            offset += buffer.size();
        }
    }
}

bool MessageConnection::isConnectionError(const scaler::wrapper::uv::Error& error)
{
    switch (error.code()) {
        case UV_ECONNRESET:
        case UV_ECONNABORTED:
        case UV_ETIMEDOUT:
        case UV_EPIPE:
        case UV_ENETDOWN:
        case UV_ENOTCONN:
        case UV_EPROTO:  // TLS failed, such as with a remote that does not use TLS
        case UV_EOF: return true;
        default: return false;
    };
}

}  // namespace internal
}  // namespace ymq
}  // namespace scaler
