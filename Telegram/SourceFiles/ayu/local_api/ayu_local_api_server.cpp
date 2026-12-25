// This is the source code of AyuGram for Desktop.
//
// We do not and cannot prevent the use of our code,
// but be respectful and credit the original author.
//
// Copyright @Radolyn, 2025
#include "ayu/local_api/ayu_local_api_server.h"

#include <QtCore/QJsonDocument>
#include <QtCore/QTimer>
#include <QtCore/QUrlQuery>
#include <QtNetwork/QTcpSocket>

namespace AyuLocalApi {
namespace {

constexpr auto kMaxHeaders = 16 * 1024;
constexpr auto kMaxBody = 64 * 1024;
constexpr auto kMaxConnections = 64;
constexpr auto kTimeout = 30000;

[[nodiscard]] QByteArray Reason(int code) {
	switch (code) {
	case 200: return "OK";
	case 400: return "Bad Request";
	case 401: return "Unauthorized";
	case 403: return "Forbidden";
	case 404: return "Not Found";
	case 409: return "Conflict";
	case 413: return "Content Too Large";
	case 503: return "Service Unavailable";
	default: return "Internal Server Error";
	}
}

[[nodiscard]] bool LocalHost(QByteArray host, quint16 port) {
	host = host.toLower();
	const auto suffix = ':' + QByteArray::number(port);
	return host == "127.0.0.1" + suffix
		|| host == "localhost" + suffix
		|| (port == 80 && (host == "127.0.0.1" || host == "localhost"));
}

} // namespace

void Reply(QTcpSocket *socket, int code, const QJsonObject &body) {
	const auto json = QJsonDocument(body).toJson(QJsonDocument::Compact);
	socket->write("HTTP/1.1 " + QByteArray::number(code) + ' ' + Reason(code)
		+ "\r\nContent-Type: application/json\r\nConnection: close"
		+ "\r\nContent-Length: " + QByteArray::number(json.size())
		+ "\r\n\r\n" + json);
	socket->disconnectFromHost();
}

void Error(QTcpSocket *socket, int code, const QString &error) {
	Reply(socket, code, { { "error", error } });
}

Server::Server(Handler handler)
: _handler(std::move(handler)) {
	connect(this, &QTcpServer::newConnection, this, &Server::acceptConnections);
}

bool Server::start(int port, const QString &apiKey) {
	_apiKey = apiKey;
	return port > 0
		&& port <= 65535
		&& listen(QHostAddress::LocalHost, quint16(port));
}

void Server::acceptConnections() {
	while (const auto socket = nextPendingConnection()) {
		connect(socket, &QTcpSocket::disconnected, socket, &QObject::deleteLater);
		if (children().size() > kMaxConnections) {
			socket->abort();
			continue;
		}
		socket->setReadBufferSize(kMaxHeaders + kMaxBody);
		QTimer::singleShot(kTimeout, socket, &QTcpSocket::abort);
		connect(socket, &QTcpSocket::readyRead, this, [this, socket] {
			readRequest(socket);
		});
	}
}

void Server::readRequest(QTcpSocket *socket) {
	const auto data = socket->peek(socket->bytesAvailable());
	const auto end = data.indexOf("\r\n\r\n");
	if (end < 0 || end + 4 > kMaxHeaders) {
		if (data.size() >= kMaxHeaders) {
			Error(socket, 413, "headers_too_large");
		}
		return;
	}

	const auto lines = data.left(end).split('\n');
	const auto parts = lines.front().trimmed().split(' ');
	if (parts.size() != 3
		|| !parts[1].startsWith('/')
		|| (parts[2] != "HTTP/1.1" && parts[2] != "HTTP/1.0")) {
		Error(socket, 400, "bad_request");
		return;
	}
	const auto url = QUrl::fromEncoded(parts[1], QUrl::StrictMode);
	if (!url.isValid() || !url.authority().isEmpty() || url.hasFragment()) {
		Error(socket, 400, "bad_target");
		return;
	}

	auto headers = QHash<QByteArray, QByteArray>();
	for (auto i = 1; i < lines.size(); ++i) {
		const auto &line = lines[i];
		const auto colon = line.indexOf(':');
		const auto name = line.left(colon).toLower();
		if (colon <= 0
			|| name != name.trimmed()
			|| headers.contains(name)
			|| name == "transfer-encoding") {
			Error(socket, 400, "bad_headers");
			return;
		}
		headers.insert(name, line.mid(colon + 1).trimmed());
	}

	if (_apiKey.isEmpty()) {
		if (!LocalHost(headers.value("host"), serverPort())
			|| headers.contains("origin")
			|| headers.contains("sec-fetch-site")) {
			Error(socket, 403, "local_clients_only");
			return;
		}
	} else if (QString::fromLatin1(headers.value("x-api-key")) != _apiKey) {
		Error(socket, 401, "unauthorized");
		return;
	}

	const auto length = headers.value("content-length", "0");
	auto ok = false;
	const auto size = length.toInt(&ok);
	if (!ok || length.startsWith('+') || length.startsWith('-')) {
		Error(socket, 400, "bad_content_length");
		return;
	} else if (size > kMaxBody) {
		Error(socket, 413, "body_too_large");
		return;
	} else if (data.size() < end + 4 + size) {
		return;
	}
	disconnect(socket, &QTcpSocket::readyRead, this, nullptr);
	const auto path = url.path();
	if (parts[0] == "GET" && path == "/health") {
		Reply(socket, 200, {
			{ "ok", true },
			{ "listen", "127.0.0.1" },
			{ "api", "AyuLocalApi" },
		});
	} else if (parts[0] == "GET" && path == "/progress") {
		const auto query = QUrlQuery(url);
		_handler(socket, path, { { "id", query.queryItemValue("id") } });
	} else if (parts[0] == "POST"
		&& (path == "/load-messages" || path == "/download" || path == "/cancel")) {
		const auto json = QJsonDocument::fromJson(data.mid(end + 4, size));
		if (!json.isObject()) {
			Error(socket, 400, "bad_json");
			return;
		}
		_handler(socket, path, json.object());
	} else {
		Error(socket, 404, "not_found");
	}
}

} // namespace AyuLocalApi
