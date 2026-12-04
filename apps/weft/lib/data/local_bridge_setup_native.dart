import 'dart:io';

import 'package:flutter/foundation.dart' show debugPrint;
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';
import 'package:weft_local_bridge/weft_local_bridge.dart';

import 'local_bridge_chat_source.dart';
import 'local_chat_source.dart';

LocalChatSource? openLocalBridgeSource() {
  final library = Platform.environment['WEFT_LOCAL_BRIDGE_LIB'];
  if (library == null || library.isEmpty) return null;
  final LocalBridge bridge;
  try {
    bridge = LocalBridge.open(library);
  } on Object catch (error) {
    debugPrint('weft: local bridge library not loaded: $error');
    return null;
  }
  return LocalBridgeChatSource(
    bridge: bridge,
    events: bridge.events,
    prepare: () async {
      final dataDir =
          Platform.environment['WEFT_LOCAL_BRIDGE_DATA'] ??
          p.join((await getApplicationSupportDirectory()).path, 'local_bridge');
      await bridge.start(dataDir: dataDir);
    },
    close: bridge.close,
  );
}
