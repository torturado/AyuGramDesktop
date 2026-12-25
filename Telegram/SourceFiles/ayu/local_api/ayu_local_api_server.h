// This is the source code of AyuGram for Desktop.
//
// We do not and cannot prevent the use of our code,
// but be respectful and credit the original author.
//
// Copyright @Radolyn, 2025
#pragma once

#include <QtCore/QJsonObject>
#include <QtNetwork/QTcpServer>
#include <functional>

namespace AyuLocalApi {

void Reply(QTcpSocket *socket, int code, const QJsonObject &body);
void Error(QTcpSocket *socket, int code, const QString &error);

class Server final : public QTcpServer {
public:
	using Handler = std::function<void(
		QTcpSocket*,
		const QString&,
		const QJsonObject&)>;

	explicit Server(Handler handler);
	[[nodiscard]] bool start(int port, const QString &apiKey);

private:
	void acceptConnections();
	void readRequest(QTcpSocket *socket);

	Handler _handler;
	QString _apiKey;
};

} // namespace AyuLocalApi
