import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:weft/data/local_bridge_chat_source.dart';
import 'package:weft_domain/weft_domain.dart';
import 'package:weft_local_bridge/weft_local_bridge.dart';

/// Answers the bridge's methods from memory.
class _FakeBridge implements LocalBridgeApi {
  final calls = <(String, Map<String, Object?>)>[];
  List<Object?> chats = [];
  List<Object?> messages = [];

  @override
  Future<Object?> call(
    String method, [
    Map<String, Object?> params = const {},
  ]) async {
    calls.add((method, params));
    return switch (method) {
      'list_chats' => chats,
      'list_messages' => messages,
      _ => null,
    };
  }
}

Map<String, Object?> _message(String id, int ts, {bool own = false}) => {
  'event_id': id,
  'room_id': '!dm:local',
  'sender': own ? '@me:local' : '@telegram_42:local',
  'sender_name': own ? 'me' : 'Anna',
  'is_own': own,
  'type': 'm.room.message',
  'content': {'msgtype': 'm.text', 'body': 'message $id'},
  'ts': ts,
};

void main() {
  test('chats, handles and history come from the bridge', () async {
    final bridge = _FakeBridge()
      ..chats = [
        {
          'room_id': '!dm:local',
          'name': 'Anna',
          'is_dm': true,
          'other_user_id': '@telegram_42:local',
          'other_user_name': 'Anna Maven',
          'other_user_identifiers': ['telegram:anna', 'tel:+4917012345'],
          'last_message': _message(r'$2', 2000),
          'unread': 1,
        },
        {'room_id': '!group:local', 'name': 'Climbing', 'is_dm': false},
      ]
      ..messages = [_message(r'$2', 2000), _message(r'$1', 1000, own: true)];
    final events = StreamController<Map<String, Object?>>.broadcast();
    final source = LocalBridgeChatSource(
      bridge: bridge,
      events: events.stream,
      refreshDelay: Duration.zero,
    );
    addTearDown(() async {
      await source.dispose();
      await events.close();
    });
    final indexed = <String>[];
    source.indexer = (roomId, messages, {String chatTitle = ''}) =>
        indexed.addAll(messages.map((m) => m.eventId));

    await source.start();
    expect(source.chats.map((c) => c.title), ['Anna', 'Climbing']);
    final dm = source.chats.first;
    expect(dm.isGroup, isFalse);
    expect(dm.unreadCount, 1);
    expect(dm.lastMessage?.body, r'message $2');
    expect(dm.sources.single.network, ChatNetwork.telegram);
    expect(dm.sources.single.handleId, '@telegram_42:local');
    final handle = source.handles.single;
    expect(handle.phoneE164, '+4917012345');
    expect(handle.displayName, 'Anna Maven');
    expect(source.owns('!dm:local'), isTrue);
    expect(source.owns('!room:example.org'), isFalse);

    final timeline = (await source.openTimeline('!dm:local'))!;
    await timeline.loadMore(count: 2);
    expect(timeline.loaded.map((m) => m.eventId), [r'$2', r'$1']);
    expect(timeline.loaded.last.isOwn, isTrue);
    expect(indexed, [r'$2', r'$1']);

    // A live message lands at the head of the open timeline.
    events.add({..._message(r'$3', 3000), 'kind': 'timeline'});
    await pumpEventQueue();
    expect(timeline.loaded.first.eventId, r'$3');

    await source.send('!dm:local', 'hi');
    await source.markRead('!dm:local');
    expect(
      bridge.calls.map((c) => c.$1),
      containsAllInOrder(['send_text', 'mark_read']),
    );
  });

  test('edits and non-message events are not shown as messages', () {
    expect(
      messageFromJson({
        ..._message(r'$e', 1),
        'content': {
          'body': '* fixed',
          'm.relates_to': {'rel_type': 'm.replace', 'event_id': r'$1'},
        },
      }, ChatNetwork.telegram),
      isNull,
    );
    expect(
      messageFromJson({
        ..._message(r'$r', 1),
        'type': 'm.reaction',
      }, ChatNetwork.telegram),
      isNull,
    );
  });
}
