import 'dart:async';

import 'package:flutter/foundation.dart' show debugPrint;
import 'package:weft_domain/weft_domain.dart';
import 'package:weft_local_bridge/weft_local_bridge.dart';
import 'package:weft_merge/weft_merge.dart';

import '../services/contacts/contact_book.dart';
import 'local_chat_source.dart';

/// An on-device bridge's chats as a [LocalChatSource].
///
/// The bridge (`packages/weft_local_bridge`) runs a mautrix network connector
/// in the app and describes everything as Matrix-shaped rooms and events with
/// `:local` ids. This reads them through [LocalBridgeApi] and listens to the
/// bridge's events, so its chats sit in the inbox and merge like any other.
///
/// Text only for now: other message types show their body, and edits,
/// reactions and redactions are not applied yet.
class LocalBridgeChatSource implements LocalChatSource {
  LocalBridgeChatSource({
    required LocalBridgeApi bridge,
    required Stream<Map<String, Object?>> events,
    this.network = ChatNetwork.telegram,
    this.refreshDelay = const Duration(milliseconds: 300),
    Future<void> Function()? prepare,
    Future<void> Function()? close,
  }) : _bridge = bridge,
       _events = events,
       _prepare = prepare,
       _close = close;

  /// Starts the bridge, before the first read.
  final Future<void> Function()? _prepare;

  /// Stops the bridge, on [dispose].
  final Future<void> Function()? _close;

  final LocalBridgeApi _bridge;
  final Stream<Map<String, Object?>> _events;

  /// The network the bridge connects to.
  final ChatNetwork network;

  /// How long to gather events before re-reading the chat list. A first sync
  /// emits thousands of events in a burst.
  final Duration refreshDelay;

  final _updates = StreamController<void>.broadcast();
  final Map<String, _LocalBridgeTimeline> _timelines = {};
  StreamSubscription<Map<String, Object?>>? _eventSub;
  Timer? _refreshTimer;
  List<Chat> _chats = const [];
  List<NetworkHandle> _handles = const [];
  LocalMessageIndexer? _indexer;
  bool _disposed = false;

  @override
  Stream<void> get updates => _updates.stream;

  @override
  List<Chat> get chats => _chats;

  @override
  List<NetworkHandle> get handles => _handles;

  @override
  bool owns(String roomId) => roomId.endsWith(':local');

  @override
  set indexer(LocalMessageIndexer? indexer) => _indexer = indexer;

  @override
  Future<void> start() async {
    _eventSub ??= _events.listen(_onEvent);
    try {
      await _prepare?.call();
    } on Object catch (error) {
      debugPrint('weft: local bridge did not start: $error');
      return;
    }
    await refresh();
  }

  /// Re-reads the chat list.
  Future<void> refresh() async {
    final Object? result;
    try {
      result = await _bridge.call('list_chats');
    } on LocalBridgeException {
      return; // not started or not signed in: no chats, which is right
    }
    if (_disposed) return;
    final chats = <Chat>[];
    final handles = <NetworkHandle>[];
    for (final json in result is List ? result : const []) {
      if (json is! Map<String, Object?>) continue;
      final handle = handleFromJson(json, network);
      final chat = chatFromJson(json, network, handleId: handle?.id);
      if (chat == null) continue;
      chats.add(chat);
      if (handle != null) handles.add(handle);
    }
    chats.sort(Chat.byActivity);
    _chats = chats;
    _handles = handles;
    _emit();
  }

  @override
  void setContacts(ContactBook contacts) {}

  @override
  Future<TimelineSource?> openTimeline(String roomId) async {
    if (!owns(roomId)) return null;
    return _timelines[roomId] ??= _LocalBridgeTimeline(
      roomId: roomId,
      network: network,
      fetch: (before, limit) => _messages(roomId, before, limit),
    );
  }

  @override
  void closeTimeline(String roomId) => _timelines.remove(roomId);

  @override
  Future<void> send(String roomId, String body) async {
    try {
      await _bridge.call('send_text', {'room_id': roomId, 'text': body});
    } on LocalBridgeException catch (e) {
      throw StateError(e.message);
    }
  }

  @override
  Future<void> markRead(String roomId) async {
    try {
      await _bridge.call('mark_read', {'room_id': roomId});
    } on LocalBridgeException {
      return;
    }
    _scheduleRefresh();
  }

  @override
  Future<void> dispose() async {
    _disposed = true;
    _refreshTimer?.cancel();
    await _eventSub?.cancel();
    await _updates.close();
    await _close?.call();
  }

  Future<List<WeftMessage>> _messages(
    String roomId,
    int before,
    int limit,
  ) async {
    final result = await _bridge.call('list_messages', {
      'room_id': roomId,
      'before': before,
      'limit': limit,
    });
    final messages = [
      for (final json in result is List ? result : const [])
        if (json is Map<String, Object?>) ?messageFromJson(json, network),
    ];
    if (messages.isNotEmpty) {
      final title = _chats.where((c) => c.id == roomId).firstOrNull?.title;
      _indexer?.call(roomId, messages, chatTitle: title ?? '');
    }
    return messages;
  }

  void _onEvent(Map<String, Object?> event) {
    switch (event['kind']) {
      case 'timeline':
        final roomId = event['room_id'];
        final message = messageFromJson(event, network);
        if (roomId is String && message != null && event['backfill'] != true) {
          _timelines[roomId]?.prepend(message);
          _indexer?.call(roomId, [message]);
        }
        _scheduleRefresh();
      case 'room_created' || 'room_deleted' || 'state':
        _scheduleRefresh();
    }
  }

  void _scheduleRefresh() {
    if (_disposed) return;
    _refreshTimer ??= Timer(refreshDelay, () {
      _refreshTimer = null;
      unawaited(refresh());
    });
  }

  void _emit() {
    if (!_updates.isClosed) _updates.add(null);
  }
}

/// A chat from the bridge's `list_chats`, or null when it has no room.
Chat? chatFromJson(
  Map<String, Object?> json,
  ChatNetwork network, {
  String? handleId,
}) {
  final roomId = json['room_id'];
  if (roomId is! String || roomId.isEmpty) return null;
  final last = json['last_message'];
  return Chat(
    id: roomId,
    title: json['name'] as String? ?? roomId,
    sources: [
      ChatSource(
        roomId: roomId,
        network: network,
        handleId: handleId,
        unread: (json['unread'] as num?)?.toInt() ?? 0,
      ),
    ],
    lastMessage: last is Map<String, Object?>
        ? messageFromJson(last, network)
        : null,
    unreadCount: (json['unread'] as num?)?.toInt() ?? 0,
    isGroup: json['is_dm'] != true,
  );
}

/// The other person in a DM from `list_chats`, as the identity graph merges
/// them: a `tel:` identifier becomes [NetworkHandle.phoneE164], which is what
/// lets the chat merge with the same person's SMS or WhatsApp.
NetworkHandle? handleFromJson(Map<String, Object?> json, ChatNetwork network) {
  final userId = json['other_user_id'];
  if (json['is_dm'] != true || userId is! String || userId.isEmpty) {
    return null;
  }
  final identifiers = json['other_user_identifiers'];
  String? phone;
  for (final identifier in identifiers is List ? identifiers : const []) {
    if (identifier is String && identifier.startsWith('tel:')) {
      phone = identifier.substring(4);
      break;
    }
  }
  return NetworkHandle(
    id: userId,
    network: network,
    remoteId: userId,
    matrixUserId: userId,
    roomId: json['room_id'] as String?,
    displayName:
        (json['other_user_name'] as String?) ?? json['name'] as String?,
    phoneE164: phone,
  );
}

/// A message from a bridge event or `list_messages` row, or null for what the
/// inbox does not show yet: anything but `m.room.message`, and edits.
WeftMessage? messageFromJson(Map<String, Object?> json, ChatNetwork network) {
  if (json['type'] != 'm.room.message') return null;
  final content = json['content'];
  if (content is! Map) return null;
  final relates = content['m.relates_to'];
  if (relates is Map && relates['rel_type'] == 'm.replace') return null;
  final eventId = json['event_id'];
  final roomId = json['room_id'];
  final sender = json['sender'];
  if (eventId is! String || roomId is! String || sender is! String) return null;
  return WeftMessage(
    eventId: eventId,
    roomId: roomId,
    network: network,
    senderId: sender,
    senderName: json['sender_name'] as String? ?? sender,
    timestamp: DateTime.fromMillisecondsSinceEpoch(
      (json['ts'] as num?)?.toInt() ?? 0,
    ),
    kind: switch (content['msgtype']) {
      'm.image' => MessageKind.image,
      'm.video' => MessageKind.video,
      'm.audio' => MessageKind.audio,
      'm.file' => MessageKind.file,
      'm.location' => MessageKind.location,
      _ => MessageKind.text,
    },
    isOwn: json['is_own'] == true || sender == '@me:local',
    body: content['body'] as String? ?? '',
  );
}

/// One chat's history, read from the bridge's store a page at a time.
class _LocalBridgeTimeline extends TimelineSource {
  _LocalBridgeTimeline({
    required this.roomId,
    required this.network,
    required Future<List<WeftMessage>> Function(int before, int limit) fetch,
  }) : _fetch = fetch;

  @override
  final String roomId;

  @override
  final ChatNetwork network;

  final Future<List<WeftMessage>> Function(int before, int limit) _fetch;
  final List<WeftMessage> _loaded = [];
  bool _hasMore = true;

  @override
  List<WeftMessage> get loaded => List.unmodifiable(_loaded);

  @override
  bool get hasMore => _hasMore;

  @override
  Future<int> loadMore({int count = 30}) async {
    final before = _loaded.isEmpty
        ? 0
        : _loaded.last.timestamp.millisecondsSinceEpoch;
    final page = await _fetch(before, count);
    final known = {for (final m in _loaded) m.eventId};
    final added = [
      for (final m in page)
        if (!known.contains(m.eventId)) m,
    ];
    _loaded.addAll(added);
    if (added.isEmpty || page.length < count) _hasMore = false;
    return added.length;
  }

  void prepend(WeftMessage message) {
    if (_loaded.any((m) => m.eventId == message.eventId)) return;
    _loaded.insert(0, message);
  }
}
