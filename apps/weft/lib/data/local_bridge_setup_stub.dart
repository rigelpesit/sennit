import 'local_chat_source.dart';

/// No on-device bridge without `dart:ffi` (the browser build).
LocalChatSource? openLocalBridgeSource() => null;
