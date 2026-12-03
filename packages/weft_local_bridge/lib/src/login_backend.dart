import 'package:weft_bridges/weft_bridges.dart';

import 'local_bridge.dart';

/// Signs in to a network through the on-device bridge.
///
/// The library answers in the provisioning API's v3 JSON, so the steps are
/// parsed by the same code as a server-side bridge's and the login screen
/// cannot tell the two apart. The bridge has to be started already.
class LocalBridgeLoginBackend implements BridgeLoginBackend {
  LocalBridgeLoginBackend(this._bridge);

  final LocalBridgeApi _bridge;

  @override
  Future<BridgeWhoami> whoami() async {
    final json = await _call('whoami');
    final network = json['network'];
    final logins = json['logins'];
    final flows = json['login_flows'];
    return BridgeWhoami(
      networkId: network is Map ? network['network_id'] as String? : null,
      networkName: network is Map ? network['displayname'] as String? : null,
      logins: [
        if (logins is List)
          for (final login in logins.whereType<Map<Object?, Object?>>())
            BridgeLogin.fromJson(login),
      ],
      flows: [
        if (flows is List)
          for (final flow in flows.whereType<Map<Object?, Object?>>())
            if (flow['id'] case final String id)
              BridgeLoginFlow(
                id: id,
                name: flow['name'] as String? ?? id,
                description: flow['description'] as String?,
              ),
      ],
    );
  }

  @override
  Future<List<BridgeLoginFlow>> loginFlows() async => (await whoami()).flows;

  @override
  Future<LoginStep> startLogin(String flowId, {String? reloginId}) =>
      _step('start_login', {'flow_id': flowId, 'relogin_id': ?reloginId});

  /// [stepType] is not sent: the library knows what its current step takes.
  @override
  Future<LoginStep> submitStep({
    required String loginId,
    required String stepId,
    required String stepType,
    Map<String, Object?>? body,
  }) => _step('submit_step', {
    'login_id': loginId,
    'step_id': stepId,
    'input': {
      for (final MapEntry(:key, :value) in (body ?? const {}).entries)
        if (value != null) key: '$value',
    },
  });

  @override
  Future<LoginStep> waitForStep({
    required String loginId,
    required String stepId,
  }) => _step('wait_step', {'login_id': loginId, 'step_id': stepId});

  @override
  Future<void> cancelLogin(String loginId) async {
    try {
      await _call('cancel_login', {'login_id': loginId});
    } on BridgeException {
      // Best effort: the bridge is stopped, and the attempt went with it.
    }
  }

  @override
  Future<void> logout(String loginId) => _call('logout', {'login_id': loginId});

  @override
  bool get supportsCookies => true;

  @override
  bool get acceptsUnlistedFlows => true;

  /// Nothing to release: the bridge outlives the login screen.
  @override
  void dispose() {}

  Future<LoginStep> _step(String method, Map<String, Object?> params) async =>
      LoginStep.fromJson(await _call(method, params));

  Future<Map<String, Object?>> _call(
    String method, [
    Map<String, Object?> params = const {},
  ]) async {
    try {
      final result = await _bridge.call(method, params);
      return result is Map<String, Object?> ? result : const {};
    } on LocalBridgeException catch (e) {
      throw BridgeException(
        e.message,
        errorCode: e.code,
        failure: e.code == LocalBridgeException.notStarted
            ? BridgeFailure.unavailable
            : null,
      );
    }
  }
}
