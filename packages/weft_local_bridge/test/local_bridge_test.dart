import 'dart:io';

import 'package:test/test.dart';
import 'package:weft_bridges/weft_bridges.dart';
import 'package:weft_local_bridge/weft_local_bridge.dart';

/// Runs against the real library when `go/build.command` has built it. Uses
/// made-up credentials and never signs in, so it does not reach Telegram.
void main() {
  final library = File('go/${LocalBridge.defaultLibraryName}').absolute;

  test(
    'starts, answers and stops',
    () async {
      final dir = await Directory.systemTemp.createTemp('weft_local_bridge');
      addTearDown(() => dir.delete(recursive: true));
      final bridge = LocalBridge.open(library.path);
      final backend = LocalBridgeLoginBackend(bridge);

      await expectLater(
        backend.whoami(),
        throwsA(
          isA<BridgeException>().having(
            (e) => e.failure,
            'failure',
            BridgeFailure.unavailable,
          ),
        ),
      );

      await bridge.start(
        dataDir: dir.path,
        telegramApiId: 1,
        telegramApiHash: 'not-a-real-hash',
      );
      final whoami = await backend.whoami();
      expect(whoami.networkId, 'telegram');
      expect(whoami.logins, isEmpty);
      expect(whoami.flows.map((f) => f.id), containsAll(['phone', 'qr']));

      // The phone flow's first step asks for the number before connecting.
      final step = await backend.startLogin('phone');
      expect(step.type, LoginStepType.userInput);
      expect(step.fields.single.type, 'phone_number');
      await backend.cancelLogin(step.loginId!);
      await expectLater(
        backend.waitForStep(loginId: step.loginId!, stepId: step.stepId),
        throwsA(
          isA<BridgeException>().having(
            (e) => e.errorCode,
            'errorCode',
            'UNKNOWN_LOGIN',
          ),
        ),
      );

      // History and read markers work before anything has been synced.
      expect(await bridge.call('list_chats'), isEmpty);
      expect(
        await bridge.call('list_messages', {'room_id': '!none:local'}),
        isEmpty,
      );
      await bridge.call('mark_read', {'room_id': '!none:local'});

      await bridge.close();
      expect(() => bridge.call('whoami'), throwsStateError);
    },
    skip: library.existsSync() ? false : 'libweftbridge is not built',
  );
}
