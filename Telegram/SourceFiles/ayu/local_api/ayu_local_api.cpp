// This is the source code of AyuGram for Desktop.
//
// We do not and cannot prevent the use of our code,
// but be respectful and credit the original author.
//
// Copyright @Radolyn, 2025
#include "ayu/local_api/ayu_local_api.h"

#include "ayu/local_api/ayu_local_api_server.h"
#include "ayu/ayu_settings.h"
#include "base/platform/base_platform_info.h"
#include "core/application.h"
#include "data/data_document.h"
#include "data/data_file_origin.h"
#include "data/data_media_types.h"
#include "data/data_session.h"
#include "history/history_item.h"
#include "main/main_account.h"
#include "main/main_domain.h"
#include "main/main_session.h"
#include "apiwrap.h"
#include "logs.h"

#include <QtCore/QDir>
#include <QtCore/QFileInfo>
#include <QtCore/QPointer>
#include <QtCore/QTimer>
#include <QtNetwork/QTcpSocket>
#include <algorithm>
#include <limits>
#include <map>

namespace AyuLocalApi {
namespace {

constexpr auto kChannelOffset = qint64(1000000000000);
constexpr auto kMaxPeerId = qint64(PeerId::kChatTypeMask);
constexpr auto kPeerRetryMs = 50;
constexpr auto kPeerAttempts = 200;
constexpr auto kMaxDownloads = 1024;

[[nodiscard]] qint64 Integer(const QJsonValue &value, qint64 fallback = 0) {
	if (value.isString()) {
		auto ok = false;
		const auto result = value.toString().toLongLong(&ok);
		return ok ? result : fallback;
	}
	return value.toInteger(fallback);
}

[[nodiscard]] PeerId ParsePeer(qint64 number) {
	if (number > 0 && number <= kMaxPeerId) {
		return UserId(number);
	} else if (number < 0 && number > -kChannelOffset) {
		return ChatId(-number);
	} else if (number < -kChannelOffset
		&& number >= -kChannelOffset - kMaxPeerId) {
		return ChannelId(-number - kChannelOffset);
	}
	return {};
}

[[nodiscard]] Main::Session *ResolveSession(qint64 userId) {
	auto &domain = Core::App().domain();
	if (!domain.started() || userId < 0) {
		return nullptr;
	} else if (!userId) {
		return domain.active().maybeSession();
	}
	for (const auto &[index, account] : domain.accounts()) {
		if (const auto session = account->maybeSession()) {
			if (session->userId().bare == BareId(userId)) {
				return session;
			}
		}
	}
	return nullptr;
}

struct MessageRequest {
	QPointer<QTcpSocket> socket;
	base::weak_ptr<Main::Session> session;
	FullMsgId id;
	qint64 peer = 0;
	QString path;

	[[nodiscard]] bool valid() const;
};

bool MessageRequest::valid() const {
	if (!socket || socket->state() != QAbstractSocket::ConnectedState) {
		return false;
	} else if (!session) {
		Error(socket, 400, u"session_not_found"_q);
		return false;
	} else if (Core::App().passcodeLocked()) {
		Error(socket, 403, u"locked"_q);
		return false;
	}
	return true;
}

enum class State {
	Downloading,
	Completed,
	Failed,
	Cancelled,
};

[[nodiscard]] QString ProgressState(State state) {
	switch (state) {
	case State::Downloading: return u"downloading"_q;
	case State::Completed: return u"unknown"_q;
	case State::Failed: return u"failed"_q;
	case State::Cancelled: return u"cancelled"_q;
	}
	Unexpected("Download state");
}

struct Download {
	base::weak_ptr<Main::Session> session;
	DocumentId documentId = 0;
	QString path;
	qint64 ready = 0;
	qint64 total = 0;
	State state = State::Downloading;
	rpl::lifetime lifetime;

	void update(not_null<DocumentData*> document);
};

void Download::update(not_null<DocumentData*> document) {
	total = document->size;
	if (document->loading()) {
		if (document->loadingFilePath() == path) {
			ready = document->loadOffset();
			return;
		}
		state = State::Failed;
	} else if (document->status == FileDownloadFailed) {
		state = State::Failed;
	} else if (document->cancelled()) {
		state = State::Cancelled;
	} else {
		const auto file = QFileInfo(path);
		state = (file.isFile() && !file.isSymLink() && file.size() == total)
			? State::Completed
			: State::Failed;
	}
	ready = (state == State::Completed) ? total : 0;
	lifetime.destroy();
}

class Api final {
public:
	[[nodiscard]] bool start(int port, const QString &key);

private:
	void handle(
		QTcpSocket *socket,
		const QString &path,
		const QJsonObject &body);
	void resolve(const MessageRequest &request, int attempts = kPeerAttempts);
	void messageReady(const MessageRequest &request);
	void download(const MessageRequest &request, not_null<HistoryItem*> item);
	void control(QTcpSocket *socket, qint64 id, bool cancel);

	Server _server{ [this](
			QTcpSocket *socket,
			const QString &path,
			const QJsonObject &body) {
		handle(socket, path, body);
	} };
	std::map<int, Download> _downloads;
	int _nextId = 1;
};

bool Api::start(int port, const QString &key) {
	return _server.start(port, key);
}

void Api::handle(
		QTcpSocket *socket,
		const QString &path,
		const QJsonObject &body) {
	if (Core::App().passcodeLocked()) {
		Error(socket, 403, u"locked"_q);
		return;
	}
	if (path == u"/progress"_q || path == u"/cancel"_q) {
		control(socket, Integer(body["id"]), path == u"/cancel"_q);
		return;
	}
	const auto peer = Integer(body["peer"]);
	const auto id = FullMsgId(ParsePeer(peer), MsgId(Integer(body["msg"])));
	const auto save = (path == u"/download"_q);
	const auto target = QFileInfo(body["path"].toString());
	if (!id.peer
		|| !IsServerMsgId(id.msg)
		|| id.msg.bare > std::numeric_limits<int>::max()
		|| (save && (!target.isAbsolute()
			|| !target.isNativePath()
			|| target.filePath().contains(QChar::Null)
			|| target.fileName().isEmpty()))) {
		Error(socket, 400, save ? u"missing_fields"_q : u"missing_peer_or_msg"_q);
		return;
	}
	const auto user = body["session"];
	const auto session = ResolveSession(
		user.isUndefined() ? 0 : Integer(user, -1));
	if (!session) {
		Error(socket, 400, u"session_not_found"_q);
		return;
	}
	resolve({
		.socket = socket,
		.session = session,
		.id = id,
		.peer = peer,
		.path = save ? target.filePath() : QString(),
	});
}

void Api::resolve(const MessageRequest &request, int attempts) {
	auto &data = request.session->data();
	if (!request.path.isEmpty() && data.message(request.id)) {
		messageReady(request);
		return;
	}
	auto &api = request.session->api();
	const auto peer = data.peerLoaded(request.id.peer);
	if (!peer) {
		if (!attempts) {
			Error(request.socket, 404, u"peer_not_loaded"_q);
			return;
		} else if (attempts == kPeerAttempts) {
			api.requestDialogs();
			api.requestMoreDialogsIfNeeded();
		}
		QTimer::singleShot(kPeerRetryMs, request.socket, [=, this] {
			if (request.valid()) {
				resolve(request, attempts - 1);
			}
		});
		return;
	}
	api.requestMessageData(peer, request.id.msg, [=, this] {
		if (request.valid()) {
			messageReady(request);
		}
	});
}

void Api::messageReady(const MessageRequest &request) {
	const auto socket = request.socket.data();
	const auto item = request.session->data().message(request.id);
	if (request.path.isEmpty()) {
		Reply(socket, item ? 200 : 404, {
			{ "success", item != nullptr },
			{ "peer", QString::number(request.peer) },
			{ "msg", QString::number(request.id.msg.bare) },
		});
	} else if (!item) {
		Error(socket, 404, u"message_not_loaded"_q);
	} else {
		download(request, item);
	}
}

void Api::download(const MessageRequest &request, not_null<HistoryItem*> item) {
	const auto socket = request.socket.data();
	const auto media = item->media();
	const auto document = media ? media->document() : nullptr;
	if (!document) {
		Error(socket, 400, media ? u"no_document"_q : u"no_media"_q);
		return;
	} else if (document->forbidsFileSave() || !item->allowsMediaDownloadControls()) {
		Error(socket, 403, u"save_forbidden"_q);
		return;
	}

	const auto target = QFileInfo(request.path);
	if (!QDir().mkpath(target.absolutePath())) {
		Error(socket, 500, u"directory_creation_failed"_q);
		return;
	}
	const auto parent = target.absoluteDir().canonicalPath();
	if (parent.isEmpty() || target.isSymLink()) {
		Error(socket, 400, u"invalid_path"_q);
		return;
	}
	const auto path = QDir(parent).filePath(target.fileName());
	const auto sensitivity = Platform::IsWindows()
		? Qt::CaseInsensitive
		: Qt::CaseSensitive;
	for (const auto &[id, entry] : _downloads) {
		if (entry.state != State::Downloading || !entry.session) {
			continue;
		}
		if (entry.path.compare(path, sensitivity) == 0) {
			if (entry.session.get() == request.session.get()
				&& entry.documentId == document->id) {
				Reply(socket, 200, { { "id", id } });
			} else {
				Error(socket, 409, u"path_in_use"_q);
			}
			return;
		}
	}
	const auto exists = target.exists();
	if (exists && (!target.isFile()
		|| target.size() != document->size
		|| QFileInfo(document->filepath(true)) != target)) {
		Error(socket, 409, u"file_exists"_q);
		return;
	} else if (!exists
		&& document->loading()
		&& !document->loadingFilePath().isEmpty()) {
		Error(socket, 409, u"document_busy"_q);
		return;
	}

	if (_downloads.size() >= kMaxDownloads) {
		const auto i = std::ranges::find_if(_downloads, [](const auto &pair) {
			return !pair.second.session || pair.second.state != State::Downloading;
		});
		if (i == end(_downloads)) {
			Error(socket, 503, u"too_many_downloads"_q);
			return;
		}
		_downloads.erase(i);
	}
	while (_downloads.contains(_nextId)) {
		_nextId = (_nextId == std::numeric_limits<int>::max()) ? 1 : _nextId + 1;
	}
	const auto id = _nextId;
	auto &entry = _downloads[id];
	entry.session = request.session;
	entry.documentId = document->id;
	entry.path = path;
	if (exists) {
		entry.state = State::Completed;
		entry.ready = document->size;
		entry.total = document->size;
	} else {
		document->save(Data::FileOrigin(request.id), path);
		entry.update(document);
	}
	if (entry.state == State::Downloading) {
		request.session->data().documentLoadProgress(
		) | rpl::on_next([document, &entry](not_null<DocumentData*> changed) {
			if (changed == document) {
				entry.update(changed);
			}
		}, entry.lifetime);
	} else if (entry.state != State::Completed) {
		_downloads.erase(id);
		Error(socket, 500, u"download_failed"_q);
		return;
	}
	Reply(socket, 200, { { "id", id } });
}

void Api::control(QTcpSocket *socket, qint64 id, bool cancel) {
	if (id <= 0 || id > std::numeric_limits<int>::max()) {
		Error(socket, 400, u"missing_id"_q);
		return;
	}
	const auto i = _downloads.find(int(id));
	if (i == end(_downloads)) {
		Error(socket, 404, u"unknown_id"_q);
		return;
	}
	auto &entry = i->second;
	if (entry.state == State::Downloading) {
		if (!entry.session) {
			Error(socket, 400, u"session_not_found"_q);
			return;
		}
		const auto document = entry.session->data().document(entry.documentId);
		entry.update(document);
		if (cancel && entry.state == State::Downloading) {
			document->cancel();
		}
	}

	if (!cancel) {
		const auto completed = (entry.state == State::Completed);
		Reply(socket, 200, {
			{ "state", ProgressState(entry.state) },
			{ "completed", completed },
			{ "ready", entry.ready },
			{ "total", entry.total },
		});
	} else if (entry.state == State::Cancelled) {
		Reply(socket, 200, {
			{ "id", id },
			{ "cancelled", true },
			{ "state", ProgressState(entry.state) },
		});
	} else {
		Error(socket, 409, u"download_not_active"_q);
	}
}

} // namespace

void init() {
	const auto &settings = AyuSettings::getInstance();
	if (!settings.localApiEnabled()) {
		return;
	}

	static Api api;
	const auto port = settings.localApiPort();
	if (api.start(port, settings.localApiKey())) {
		LOG((u"AyuLocalApi: listening on 127.0.0.1:%1"_q.arg(port)));
	} else {
		LOG((u"AyuLocalApi: failed to listen on 127.0.0.1:%1"_q.arg(port)));
	}
}

} // namespace AyuLocalApi
