import 'package:weft_domain/weft_domain.dart';
import 'package:weft_merge/weft_merge.dart';

import '../services/contacts/contact_book.dart';

/// Hands loaded message bodies to the search index.
///
/// The same signature as `ChatRepository.indexMessages`, so the composing
/// repository can pass its own method straight in: a local source's text goes
/// through the one index every other network's text goes through, rather than
/// into a second one that a hybrid query would have to remember to ask.
typedef LocalMessageIndexer =
    void Function(
      String roomId,
      List<WeftMessage> messages, {
      String chatTitle,
    });

/// Chats that live on this device rather than on the homeserver.
///
/// SMS is one: its threads come from the system provider. An on-device bridge
/// is another: its chats come from a network connector running in the app. The
/// Matrix repository folds each source's chats into the same inbox, so they
/// merge with bridged chats through the identity graph like any other room,
/// and hands back to the source anything addressed to a room it [owns].
///
/// A source carries text only. Polls, locations, calendar invitations,
/// attachments, typing, receipts and blocking are Matrix events, so the
/// repository refuses or skips them for a local leg.
abstract interface class LocalChatSource {
  /// Fires whenever [chats] or [handles] may have changed.
  Stream<void> get updates;

  /// One chat per conversation, each with a single source on a room id this
  /// source [owns].
  List<Chat> get chats;

  /// The people in [chats], as the identity graph merges them.
  List<NetworkHandle> get handles;

  /// Whether [roomId] is one of this source's. Room ids must not collide with
  /// Matrix ones or with another source's.
  bool owns(String roomId);

  /// Where loaded messages go to be searchable.
  set indexer(LocalMessageIndexer? indexer);

  /// Begins reading. Called once, not awaited: the inbox draws meanwhile.
  Future<void> start();

  /// The address book the user opted into, for chat titles.
  void setContacts(ContactBook contacts);

  /// [roomId]'s history, or null when it is gone.
  Future<TimelineSource?> openTimeline(String roomId);

  /// Drops whatever [openTimeline] holds for [roomId].
  void closeTimeline(String roomId);

  Future<void> send(String roomId, String body);

  Future<void> markRead(String roomId);

  Future<void> dispose();
}
