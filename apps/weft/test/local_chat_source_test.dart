// ignore_for_file: invalid_use_of_visible_for_testing_member

import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:matrix/matrix.dart' as sdk;
import 'package:weft/data/local_chat_source.dart';
import 'package:weft/data/matrix_chat_repository.dart';
import 'package:weft/services/contacts/contact_book.dart';
import 'package:weft_domain/weft_domain.dart';
import 'package:weft_matrix/weft_matrix.dart';
import 'package:weft_merge/weft_merge.dart';

/// A chat that lives on this device, such as an on-device bridge's, goes
/// through the same inbox, timeline and send paths as a Matrix room, without
/// the repository knowing which kind of local source it came from.
class _OfflineSession extends WeftMatrixSession {
  _OfflineSession(this._client);

  final sdk.Client _client;

  @override
  sdk.Client get client => _client;

  @override
  bool get isInitialized => true;
}

class _FakeLocalSource implements LocalChatSource {
  static const roomId = '!chat:local';

  final updatesController = StreamController<void>.broadcast();
  final sent = <(String, String)>[];
  final read = <String>[];
  final closed = <String>[];
  bool started = false;
  LocalMessageIndexer? _indexer;

  @override
  Stream<void> get updates => updatesController.stream;

  @override
  List<Chat> get chats => [
    Chat(
      id: roomId,
      title: 'Anna',
      sources: const [
        ChatSource(roomId: roomId, network: ChatNetwork.telegram),
      ],
    ),
  ];

  @override
  List<NetworkHandle> get handles => const [];

  @override
  bool owns(String roomId) => roomId.endsWith(':local');

  @override
  set indexer(LocalMessageIndexer? indexer) => _indexer = indexer;

  @override
  Future<void> start() async => started = true;

  @override
  void setContacts(ContactBook contacts) {}

  @override
  Future<TimelineSource?> openTimeline(String roomId) async =>
      InMemoryTimelineSource(
        roomId: roomId,
        network: ChatNetwork.telegram,
        history: const [],
      );

  @override
  void closeTimeline(String roomId) => closed.add(roomId);

  @override
  Future<void> send(String roomId, String body) async =>
      sent.add((roomId, body));

  @override
  Future<void> markRead(String roomId) async => read.add(roomId);

  @override
  Future<void> dispose() => updatesController.close();
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  test(
    'a local source is folded in and gets what is addressed to it',
    () async {
      final client = sdk.Client(
        'local-chat-source',
        database: await sdk.MatrixSdkDatabase.init(
          'local-chat-source',
          database: await openWeftSqfliteDatabase(inMemoryDatabasePath),
        ),
      );
      final local = _FakeLocalSource();
      addTearDown(local.dispose);
      final repository = MatrixChatRepository(
        _OfflineSession(client),
        localSources: [local],
      );
      addTearDown(repository.dispose);

      expect(local.started, isTrue);
      expect(local._indexer, isNotNull);
      final chat = repository.chatForRoom(_FakeLocalSource.roomId);
      expect(chat?.title, 'Anna');
      expect(repository.availableNetworks, contains(ChatNetwork.telegram));

      final timeline = await repository.timelineFor(chat!.id);
      expect(timeline, isNotNull);
      repository.closeTimeline(chat.id);
      expect(local.closed, [_FakeLocalSource.roomId]);

      await repository.send(chat.id, 'hello');
      expect(local.sent, [(_FakeLocalSource.roomId, 'hello')]);

      await repository.markRead(chat.id);
      expect(local.read, [_FakeLocalSource.roomId]);

      await expectLater(
        repository.createPoll(chat.id, question: 'Lunch?', options: ['Yes']),
        throwsStateError,
      );
      await expectLater(
        repository.sendLocation(chat.id, latitude: 1, longitude: 2),
        throwsStateError,
      );
      // Nothing a local leg cannot do is attempted against the homeserver.
      await repository.setTyping(chat.id, typing: true);
      expect(await repository.membersOf(chat.id), isEmpty);
    },
  );
}
