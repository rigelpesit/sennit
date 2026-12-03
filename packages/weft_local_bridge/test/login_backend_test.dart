import 'dart:convert';

import 'package:test/test.dart';
import 'package:weft_bridges/weft_bridges.dart';
import 'package:weft_local_bridge/weft_local_bridge.dart';

/// Answers each method with a canned response in the library's own envelope.
class _FakeBridge implements LocalBridgeApi {
  _FakeBridge(this.responses);

  final Map<String, Object?> responses;
  final calls = <(String, Map<String, Object?>)>[];

  @override
  Future<Object?> call(
    String method, [
    Map<String, Object?> params = const {},
  ]) async {
    calls.add((method, params));
    return decodeResponse(jsonEncode(responses[method] ?? {'result': null}));
  }
}

void main() {
  test('whoami parses network, logins and flows', () async {
    final backend = LocalBridgeLoginBackend(
      _FakeBridge({
        'whoami': {
          'result': {
            'network': {'displayname': 'Telegram', 'network_id': 'telegram'},
            'login_flows': [
              {'id': 'qr', 'name': 'QR code', 'description': 'Scan it'},
            ],
            'logins': [
              {
                'id': '42',
                'name': 'Anna',
                'state': {'state_event': 'CONNECTED'},
              },
            ],
          },
        },
      }),
    );

    final whoami = await backend.whoami();
    expect(whoami.networkId, 'telegram');
    expect(whoami.networkName, 'Telegram');
    expect(whoami.hasActiveLogin, isTrue);
    expect((await backend.loginFlows()).single.id, 'qr');
  });

  test('a login session runs from phone number to completion', () async {
    final bridge = _FakeBridge({
      'start_login': {
        'result': {
          'login_id': 'proc',
          'type': 'user_input',
          'step_id': 'phone',
          'user_input': {
            'fields': [
              {'id': 'phone', 'type': 'phone_number', 'name': 'Phone'},
            ],
          },
        },
      },
      'submit_step': {
        'result': {
          'login_id': 'proc',
          'type': 'complete',
          'step_id': 'done',
          'complete': {'user_login_id': '42'},
        },
      },
    });
    final session = BridgeLoginSession(
      client: LocalBridgeLoginBackend(bridge),
      flowId: 'phone',
      reloginId: '41',
    );
    addTearDown(session.dispose);

    await session.start();
    expect(session.status, BridgeLoginStatus.waitingForUser);
    await session.submitInput({'phone': '+49 170 1234567'});

    expect(session.isComplete, isTrue);
    expect(session.userLoginId, '42');
    expect(bridge.calls.first.$2, {'flow_id': 'phone', 'relogin_id': '41'});
    expect(bridge.calls.last.$2, {
      'login_id': 'proc',
      'step_id': 'phone',
      'input': {'phone': '+491701234567'},
    });
  });

  test('errors become bridge exceptions', () async {
    final backend = LocalBridgeLoginBackend(
      _FakeBridge({
        'start_login': {
          'error': {'message': 'Too many tries', 'code': 'M_LIMIT_EXCEEDED'},
        },
        'whoami': {
          'error': {'message': 'bridge not started', 'code': 'NOT_STARTED'},
        },
        'logout': {
          'error': {'message': 'boom', 'code': 'ERROR'},
        },
        'cancel_login': {
          'error': {'message': 'bridge not started', 'code': 'NOT_STARTED'},
        },
      }),
    );

    await expectLater(
      backend.startLogin('phone'),
      throwsA(
        isA<BridgeException>()
            .having((e) => e.errorCode, 'errorCode', 'M_LIMIT_EXCEEDED')
            .having((e) => e.failure, 'failure', isNull),
      ),
    );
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
    await expectLater(
      backend.logout('x'),
      throwsA(
        isA<BridgeException>().having((e) => e.errorCode, 'errorCode', isNull),
      ),
    );
    await backend.cancelLogin('proc');
  });
}
