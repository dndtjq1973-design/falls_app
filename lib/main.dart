// ============================================================
// 낙상 감지 IoT 모바일 앱 - 전체 통합 코드
// Flutter + Riverpod + MQTT + fl_chart + Hive + FCM
// VS Code에서 바로 실행 가능 (안드로이드 에뮬레이터)
// ============================================================

import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:fl_chart/fl_chart.dart';
import 'package:hive_flutter/hive_flutter.dart';
import 'package:url_launcher/url_launcher.dart';
import 'package:intl/intl.dart';
import 'package:video_player/video_player.dart';
import 'package:chewie/chewie.dart';

// ============================================================
// 1. 데이터 모델
// ============================================================

/// MQTT에서 수신하는 낙상 감지 데이터 모델
class FallData {
  final int timestamp;
  final double fallProb;
  final String status; // "NORMAL", "WARNING", "FALL"
  final List<dynamic> poseData;
  final String? videoClipUrl;

  FallData({
    required this.timestamp,
    required this.fallProb,
    required this.status,
    required this.poseData,
    this.videoClipUrl,
  });

  factory FallData.fromJson(Map<String, dynamic> json) {
    double prob = (json['fall_prob'] as num?)?.toDouble() ?? 0.0;
    String st = json['status'] as String? ?? 'NORMAL';
    // 확률 기반으로 status 보정
    if (prob >= 0.7) st = 'FALL';
    else if (prob >= 0.4) st = 'WARNING';
    else st = 'NORMAL';

    return FallData(
      timestamp: json['timestamp'] as int? ?? DateTime.now().millisecondsSinceEpoch ~/ 1000,
      fallProb: prob,
      status: st,
      poseData: json['pose_data'] as List<dynamic>? ?? [],
      videoClipUrl: json['video_clip_url'] as String?,
    );
  }

  Map<String, dynamic> toJson() => {
    'timestamp': timestamp,
    'fall_prob': fallProb,
    'status': status,
    'pose_data': poseData,
    'video_clip_url': videoClipUrl,
  };

  DateTime get dateTime => DateTime.fromMillisecondsSinceEpoch(timestamp * 1000);
}

/// Hive에 저장하는 히스토리 이벤트 모델
class FallEvent {
  final int timestamp;
  final double fallProb;
  final String status;
  final String? videoClipUrl;

  FallEvent({
    required this.timestamp,
    required this.fallProb,
    required this.status,
    this.videoClipUrl,
  });

  Map<String, dynamic> toJson() => {
    'timestamp': timestamp,
    'fall_prob': fallProb,
    'status': status,
    'video_clip_url': videoClipUrl,
  };

  factory FallEvent.fromJson(Map<String, dynamic> json) => FallEvent(
    timestamp: json['timestamp'] as int,
    fallProb: (json['fall_prob'] as num).toDouble(),
    status: json['status'] as String,
    videoClipUrl: json['video_clip_url'] as String?,
  );

  DateTime get dateTime => DateTime.fromMillisecondsSinceEpoch(timestamp * 1000);
}

/// 긴급 연락처 모델
class EmergencyContact {
  final String name;
  final String phone;
  final String relation;

  EmergencyContact({required this.name, required this.phone, required this.relation});

  Map<String, dynamic> toJson() => {'name': name, 'phone': phone, 'relation': relation};
  factory EmergencyContact.fromJson(Map<String, dynamic> json) => EmergencyContact(
    name: json['name'] as String,
    phone: json['phone'] as String,
    relation: json['relation'] as String,
  );
}

// ============================================================
// 2. MQTT 서비스 (+ 테스트용 가짜 데이터 시뮬레이터)
// ============================================================

/// MQTT 연결 상태
enum MqttConnectionState { disconnected, connecting, connected, error }

/// MQTT 서비스 - 실제 연결 + 테스트 시뮬레이터 통합
class MqttService {
  static final MqttService _instance = MqttService._internal();
  factory MqttService() => _instance;
  MqttService._internal();

  // 실제 MQTT 연결 시 사용할 설정값
  static const String _brokerHost = '192.168.1.100'; // 라즈베리파이 IP
  static const int _brokerPort = 1883;
  static const String _topic = 'fall/detection';

  final StreamController<FallData> _dataController = StreamController<FallData>.broadcast();
  Stream<FallData> get dataStream => _dataController.stream;

  MqttConnectionState _connectionState = MqttConnectionState.disconnected;
  MqttConnectionState get connectionState => _connectionState;

  Timer? _simulatorTimer;
  bool _isSimulatorMode = true; // true = 테스트 모드, false = 실제 MQTT

  // 테스트용 랜덤 데이터 생성기
  final Random _random = Random();
  double _currentProb = 0.1;
  bool _simulatingFall = false;
  int _fallCountdown = 0;

  void startSimulator() {
    _isSimulatorMode = true;
    _connectionState = MqttConnectionState.connected;
    _simulatorTimer?.cancel();

    // 2초마다 데이터 생성 (실제 환경에서는 MQTT 실시간 수신)
    _simulatorTimer = Timer.periodic(const Duration(seconds: 2), (_) {
      _generateSimulatedData();
    });
  }

  void _generateSimulatedData() {
    // 랜덤하게 낙상 시뮬레이션 트리거
    if (!_simulatingFall && _random.nextDouble() < 0.03) {
      _simulatingFall = true;
      _fallCountdown = 5; // 5번 데이터 동안 높은 확률 유지
    }

    if (_simulatingFall) {
      _currentProb = 0.65 + _random.nextDouble() * 0.3; // 0.65~0.95
      _fallCountdown--;
      if (_fallCountdown <= 0) {
        _simulatingFall = false;
      }
    } else {
      // 정상 상태: 0.0~0.35 사이 랜덤
      double target = _random.nextDouble() * 0.35;
      _currentProb = (_currentProb * 0.7 + target * 0.3).clamp(0.0, 1.0);
    }

    String status;
    if (_currentProb >= 0.7) status = 'FALL';
    else if (_currentProb >= 0.4) status = 'WARNING';
    else status = 'NORMAL';

    final data = FallData(
      timestamp: DateTime.now().millisecondsSinceEpoch ~/ 1000,
      fallProb: _currentProb,
      status: status,
      poseData: [],
      videoClipUrl: status == 'FALL'
          ? 'https://commondatastorage.googleapis.com/gtv-videos-bucket/sample/BigBuckBunny.mp4'
          : null,
    );

    _dataController.add(data);
  }

  // 실제 MQTT 연결 코드 (현재는 주석 처리 - 실제 환경에서 활성화)
  /*
  mqtt.MqttServerClient? _client;

  Future<void> connectMqtt() async {
    _isSimulatorMode = false;
    _connectionState = MqttConnectionState.connecting;
    
    _client = mqtt.MqttServerClient(_brokerHost, 'flutter_fall_app_${DateTime.now().millisecondsSinceEpoch}');
    _client!.port = _brokerPort;
    _client!.keepAlivePeriod = 20;
    _client!.onDisconnected = _onDisconnected;
    _client!.onConnected = _onConnected;

    final connMessage = mqtt.MqttConnectMessage()
        .withClientIdentifier('flutter_fall_detector')
        .startClean();
    _client!.connectionMessage = connMessage;

    try {
      await _client!.connect();
      _client!.subscribe(_topic, mqtt.MqttQos.atLeastOnce);
      _client!.updates!.listen((List<mqtt.MqttReceivedMessage<mqtt.MqttMessage>> messages) {
        final recMess = messages[0].payload as mqtt.MqttPublishMessage;
        final payload = mqtt.MqttPublishPayload.bytesToStringAsString(recMess.payload.message);
        final json = jsonDecode(payload) as Map<String, dynamic>;
        _dataController.add(FallData.fromJson(json));
      });
    } catch (e) {
      _connectionState = MqttConnectionState.error;
    }
  }

  void _onConnected() => _connectionState = MqttConnectionState.connected;
  void _onDisconnected() => _connectionState = MqttConnectionState.disconnected;
  */

  void stopSimulator() {
    _simulatorTimer?.cancel();
    _connectionState = MqttConnectionState.disconnected;
  }

  void dispose() {
    _simulatorTimer?.cancel();
    _dataController.close();
  }
}

// ============================================================
// 3. Hive 로컬 저장소 서비스
// ============================================================

class StorageService {
  static const String _eventsBox = 'fall_events';
  static const String _contactsBox = 'emergency_contacts';
  static const double fallThreshold = 0.6; // 이 값 이상이면 히스토리 저장

  static Future<void> init() async {
    await Hive.initFlutter();
    await Hive.openBox<String>(_eventsBox);
    await Hive.openBox<String>(_contactsBox);
    await _initDefaultContacts();
  }

  static Future<void> _initDefaultContacts() async {
    final box = Hive.box<String>(_contactsBox);
    if (box.isEmpty) {
      final defaultContact = EmergencyContact(
        name: '보호자 (아들/딸)',
        phone: '010-0000-0000',
        relation: '가족',
      );
      await box.add(jsonEncode(defaultContact.toJson()));
    }
  }

  // 낙상 이벤트 저장
  static Future<void> saveFallEvent(FallData data) async {
    if (data.fallProb < fallThreshold) return;
    final box = Hive.box<String>(_eventsBox);
    final event = FallEvent(
      timestamp: data.timestamp,
      fallProb: data.fallProb,
      status: data.status,
      videoClipUrl: data.videoClipUrl,
    );
    await box.add(jsonEncode(event.toJson()));
  }

  // 낙상 이벤트 조회 (최신순)
  static List<FallEvent> getFallEvents() {
    final box = Hive.box<String>(_eventsBox);
    return box.values
        .map((s) => FallEvent.fromJson(jsonDecode(s) as Map<String, dynamic>))
        .toList()
        ..sort((a, b) => b.timestamp.compareTo(a.timestamp));
  }

  // 연락처 조회
  static List<EmergencyContact> getContacts() {
    final box = Hive.box<String>(_contactsBox);
    return box.values
        .map((s) => EmergencyContact.fromJson(jsonDecode(s) as Map<String, dynamic>))
        .toList();
  }

  // 연락처 추가
  static Future<void> addContact(EmergencyContact contact) async {
    final box = Hive.box<String>(_contactsBox);
    await box.add(jsonEncode(contact.toJson()));
  }

  // 연락처 삭제
  static Future<void> deleteContact(int index) async {
    final box = Hive.box<String>(_contactsBox);
    final keys = box.keys.toList();
    if (index < keys.length) {
      await box.delete(keys[index]);
    }
  }
}

// ============================================================
// 4. Riverpod 상태 관리 Providers
// ============================================================

final mqttServiceProvider = Provider<MqttService>((ref) {
  final service = MqttService();
  service.startSimulator();
  ref.onDispose(() => service.dispose());
  return service;
});

/// 현재 실시간 낙상 데이터
final currentFallDataProvider = StreamProvider<FallData>((ref) {
  final service = ref.watch(mqttServiceProvider);
  return service.dataStream;
});

/// 최근 1시간 데이터 (그래프용, 5분 단위)
final graphDataProvider = StateNotifierProvider<GraphDataNotifier, List<FallData>>((ref) {
  return GraphDataNotifier();
});

class GraphDataNotifier extends StateNotifier<List<FallData>> {
  GraphDataNotifier() : super([]);

  void addData(FallData data) {
    final now = DateTime.now();
    final oneHourAgo = now.subtract(const Duration(hours: 1));

    final newList = [...state, data]
        .where((d) => d.dateTime.isAfter(oneHourAgo))
        .toList();
    state = newList;
  }
}

/// 현재 탭 인덱스
final currentTabProvider = StateProvider<int>((ref) => 0);

/// 알림 뱃지 (긴급상황 탭)
final emergencyBadgeProvider = StateProvider<bool>((ref) => false);

/// 히스토리 목록
final fallHistoryProvider = StateProvider<List<FallEvent>>((ref) {
  return StorageService.getFallEvents();
});

/// 긴급 연락처 목록
final contactsProvider = StateProvider<List<EmergencyContact>>((ref) {
  return StorageService.getContacts();
});

/// 최신 긴급 이벤트
final latestEmergencyProvider = StateProvider<FallData?>((ref) => null);

// ============================================================
// 5. 알림 서비스 (로컬 알림 - FCM 없이도 작동)
// ============================================================

class NotificationService {
  static final NotificationService _instance = NotificationService._internal();
  factory NotificationService() => _instance;
  NotificationService._internal();

  // FCM은 google-services.json 없이 실행 불가 → 로컬 오버레이로 대체
  // 실제 배포 시 firebase_messaging 패키지와 함께 아래 코드 활성화
  /*
  Future<void> initFCM() async {
    FirebaseMessaging messaging = FirebaseMessaging.instance;
    await messaging.requestPermission();
    String? token = await messaging.getToken();
    print('FCM Token: $token');
    
    FirebaseMessaging.onMessage.listen((RemoteMessage message) {
      showLocalNotification(message.notification?.title ?? '낙상 감지!',
          message.notification?.body ?? '즉시 확인하세요');
    });
    
    FirebaseMessaging.onMessageOpenedApp.listen((RemoteMessage message) {
      // 알림 클릭 시 긴급 탭으로 이동
    });
  }
  */

  void showFallAlert(BuildContext context, FallData data, WidgetRef ref) {
    ref.read(emergencyBadgeProvider.notifier).state = true;
    ref.read(latestEmergencyProvider.notifier).state = data;

    if (!context.mounted) return;

    // 오버레이 알림 표시
    showDialog(
      context: context,
      barrierDismissible: false,
      builder: (ctx) => _FallAlertDialog(data: data, ref: ref),
    );
  }
}

class _FallAlertDialog extends ConsumerWidget {
  final FallData data;
  final WidgetRef ref;

  const _FallAlertDialog({required this.data, required this.ref});

  @override
  Widget build(BuildContext context, WidgetRef watchRef) {
    return AlertDialog(
      backgroundColor: AppColors.danger,
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(20)),
      title: const Row(
        children: [
          Icon(Icons.warning_rounded, color: Colors.white, size: 36),
          SizedBox(width: 8),
          Text('낙상 감지!', style: TextStyle(color: Colors.white, fontSize: 28, fontWeight: FontWeight.bold)),
        ],
      ),
      content: Column(
        mainAxisSize: MainAxisSize.min,
        children: [
          Text(
            '낙상 확률: ${(data.fallProb * 100).toStringAsFixed(0)}%',
            style: const TextStyle(color: Colors.white, fontSize: 22),
          ),
          const SizedBox(height: 8),
          Text(
            DateFormat('MM월 dd일 HH:mm:ss').format(data.dateTime),
            style: const TextStyle(color: Colors.white70, fontSize: 16),
          ),
        ],
      ),
      actions: [
        TextButton(
          onPressed: () => Navigator.pop(context),
          child: const Text('확인', style: TextStyle(color: Colors.white, fontSize: 20)),
        ),
        ElevatedButton(
          style: ElevatedButton.styleFrom(backgroundColor: Colors.white),
          onPressed: () {
            Navigator.pop(context);
            ref.read(currentTabProvider.notifier).state = 1;
          },
          child: Text('긴급상황 보기', style: TextStyle(color: AppColors.danger, fontSize: 20)),
        ),
      ],
    );
  }
}

// ============================================================
// 6. 색상 & 테마 상수
// ============================================================

class AppColors {
  static const Color safe = Color(0xFF2ECC71);
  static const Color warning = Color(0xFFF39C12);
  static const Color danger = Color(0xFFE74C3C);
  static const Color background = Color(0xFF1A1A2E);
  static const Color surface = Color(0xFF16213E);
  static const Color cardBg = Color(0xFF0F3460);
  static const Color textPrimary = Color(0xFFECF0F1);
  static const Color textSecondary = Color(0xFFBDC3C7);

  static Color statusColor(String status) {
    switch (status) {
      case 'FALL': return danger;
      case 'WARNING': return warning;
      default: return safe;
    }
  }

  static Color probColor(double prob) {
    if (prob >= 0.7) return danger;
    if (prob >= 0.4) return warning;
    return safe;
  }
}

// ============================================================
// 7. 앱 진입점 & 초기화
// ============================================================

void main() async {
  WidgetsFlutterBinding.ensureInitialized();

  // Firebase 초기화 (google-services.json 없이 테스트 시 주석 처리)
  // await Firebase.initializeApp(options: DefaultFirebaseOptions.currentPlatform);

  await StorageService.init();

  SystemChrome.setSystemUIOverlayStyle(const SystemUiOverlayStyle(
    statusBarColor: Colors.transparent,
    statusBarIconBrightness: Brightness.light,
  ));

  runApp(const ProviderScope(child: FallDetectionApp()));
}

class FallDetectionApp extends StatelessWidget {
  const FallDetectionApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: '낙상 감지 시스템',
      debugShowCheckedModeBanner: false,
      theme: ThemeData(
        colorScheme: ColorScheme.dark(
          primary: AppColors.safe,
          surface: AppColors.surface,
          background: AppColors.background,
        ),
        scaffoldBackgroundColor: AppColors.background,
        fontFamily: 'NotoSansKR',
        textTheme: const TextTheme(
          bodyLarge: TextStyle(color: AppColors.textPrimary),
          bodyMedium: TextStyle(color: AppColors.textPrimary),
        ),
      ),
      home: const MainShell(),
    );
  }
}

// ============================================================
// 8. 메인 셸 (하단 탭 네비게이션)
// ============================================================

class MainShell extends ConsumerStatefulWidget {
  const MainShell({super.key});

  @override
  ConsumerState<MainShell> createState() => _MainShellState();
}

class _MainShellState extends ConsumerState<MainShell> {
  final List<Widget> _pages = const [
    DashboardPage(),
    EmergencyPage(),
    HistoryPage(),
    ContactsPage(),
  ];

  bool _lastWasFall = false;

  @override
  Widget build(BuildContext context) {
    final tabIndex = ref.watch(currentTabProvider);
    final hasBadge = ref.watch(emergencyBadgeProvider);

    // MQTT 데이터 구독 → 알림 트리거
    ref.listen(currentFallDataProvider, (prev, next) {
      next.whenData((data) {
        // 그래프 데이터 추가
        ref.read(graphDataProvider.notifier).addData(data);

        // 히스토리 저장 (임계값 초과 시)
        if (data.fallProb >= StorageService.fallThreshold) {
          StorageService.saveFallEvent(data).then((_) {
            ref.read(fallHistoryProvider.notifier).state =
                StorageService.getFallEvents();
          });
        }

        // 낙상 감지 알림 (NORMAL→FALL 전환 시 1회만)
        final isFall = data.status == 'FALL';
        if (isFall && !_lastWasFall) {
          NotificationService().showFallAlert(context, data, ref);
        }
        _lastWasFall = isFall;
      });
    });

    return Scaffold(
      body: IndexedStack(
        index: tabIndex,
        children: _pages,
      ),
      bottomNavigationBar: _buildBottomNav(tabIndex, hasBadge),
    );
  }

  Widget _buildBottomNav(int tabIndex, bool hasBadge) {
    return Container(
      decoration: BoxDecoration(
        color: AppColors.surface,
        boxShadow: [BoxShadow(color: Colors.black.withOpacity(0.3), blurRadius: 10)],
      ),
      child: SafeArea(
        child: Padding(
          padding: const EdgeInsets.symmetric(vertical: 8),
          child: Row(
            mainAxisAlignment: MainAxisAlignment.spaceAround,
            children: [
              _NavItem(icon: Icons.monitor_heart, label: '대시보드', index: 0, current: tabIndex),
              _NavItemWithBadge(
                icon: Icons.warning_rounded,
                label: '긴급상황',
                index: 1,
                current: tabIndex,
                hasBadge: hasBadge,
                onTap: () {
                  ref.read(currentTabProvider.notifier).state = 1;
                  ref.read(emergencyBadgeProvider.notifier).state = false;
                },
              ),
              _NavItem(icon: Icons.history, label: '히스토리', index: 2, current: tabIndex),
              _NavItem(icon: Icons.contacts, label: '연락처', index: 3, current: tabIndex),
            ],
          ),
        ),
      ),
    );
  }
}

class _NavItem extends ConsumerWidget {
  final IconData icon;
  final String label;
  final int index;
  final int current;

  const _NavItem({required this.icon, required this.label, required this.index, required this.current});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final isSelected = index == current;
    return GestureDetector(
      onTap: () => ref.read(currentTabProvider.notifier).state = index,
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 20, vertical: 8),
        decoration: BoxDecoration(
          color: isSelected ? AppColors.safe.withOpacity(0.15) : Colors.transparent,
          borderRadius: BorderRadius.circular(16),
        ),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Icon(icon, color: isSelected ? AppColors.safe : AppColors.textSecondary, size: 28),
            const SizedBox(height: 4),
            Text(
              label,
              style: TextStyle(
                color: isSelected ? AppColors.safe : AppColors.textSecondary,
                fontSize: 13,
                fontWeight: isSelected ? FontWeight.bold : FontWeight.normal,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _NavItemWithBadge extends StatelessWidget {
  final IconData icon;
  final String label;
  final int index;
  final int current;
  final bool hasBadge;
  final VoidCallback onTap;

  const _NavItemWithBadge({
    required this.icon, required this.label, required this.index,
    required this.current, required this.hasBadge, required this.onTap,
  });

  @override
  Widget build(BuildContext context) {
    final isSelected = index == current;
    return GestureDetector(
      onTap: onTap,
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 20, vertical: 8),
        decoration: BoxDecoration(
          color: isSelected ? AppColors.danger.withOpacity(0.15) : Colors.transparent,
          borderRadius: BorderRadius.circular(16),
        ),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Stack(
              clipBehavior: Clip.none,
              children: [
                Icon(icon, color: isSelected ? AppColors.danger : AppColors.textSecondary, size: 28),
                if (hasBadge)
                  Positioned(
                    top: -4, right: -4,
                    child: Container(
                      width: 12, height: 12,
                      decoration: const BoxDecoration(color: AppColors.danger, shape: BoxShape.circle),
                    ),
                  ),
              ],
            ),
            const SizedBox(height: 4),
            Text(
              label,
              style: TextStyle(
                color: isSelected ? AppColors.danger : AppColors.textSecondary,
                fontSize: 13,
                fontWeight: isSelected ? FontWeight.bold : FontWeight.normal,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

// ============================================================
// 9. 대시보드 페이지 (메인 화면)
// ============================================================

class DashboardPage extends ConsumerWidget {
  const DashboardPage({super.key});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final dataAsync = ref.watch(currentFallDataProvider);

    return SafeArea(
      child: CustomScrollView(
        slivers: [
          // 앱바
          SliverAppBar(
            backgroundColor: AppColors.background,
            floating: true,
            title: const Text('부모님 안전 모니터',
                style: TextStyle(color: AppColors.textPrimary, fontSize: 22, fontWeight: FontWeight.bold)),
            actions: [
              dataAsync.when(
                data: (_) => const Padding(
                  padding: EdgeInsets.only(right: 16),
                  child: Row(children: [
                    Icon(Icons.circle, color: AppColors.safe, size: 10),
                    SizedBox(width: 4),
                    Text('연결됨', style: TextStyle(color: AppColors.safe, fontSize: 14)),
                  ]),
                ),
                loading: () => const Padding(
                  padding: EdgeInsets.only(right: 16),
                  child: Row(children: [
                    SizedBox(width: 12, height: 12, child: CircularProgressIndicator(strokeWidth: 2)),
                    SizedBox(width: 4),
                    Text('연결 중...', style: TextStyle(color: AppColors.textSecondary, fontSize: 14)),
                  ]),
                ),
                error: (_, __) => const Padding(
                  padding: EdgeInsets.only(right: 16),
                  child: Row(children: [
                    Icon(Icons.circle, color: AppColors.danger, size: 10),
                    SizedBox(width: 4),
                    Text('연결 오류', style: TextStyle(color: AppColors.danger, fontSize: 14)),
                  ]),
                ),
              ),
            ],
          ),

          SliverToBoxAdapter(
            child: dataAsync.when(
              loading: () => const SizedBox(
                height: 300,
                child: Center(child: CircularProgressIndicator(color: AppColors.safe)),
              ),
              error: (e, _) => Center(child: Text('오류: $e', style: const TextStyle(color: AppColors.danger))),
              data: (data) => Column(
                children: [
                  const SizedBox(height: 16),
                  // 현재 상태 카드 (가장 크게)
                  _StatusCard(data: data),
                  const SizedBox(height: 16),
                  // 낙상 확률 게이지
                  _ProbabilityGauge(prob: data.fallProb),
                  const SizedBox(height: 16),
                  // 실시간 그래프
                  const _RealTimeGraph(),
                  const SizedBox(height: 16),
                  // 마지막 업데이트
                  Padding(
                    padding: const EdgeInsets.symmetric(horizontal: 16),
                    child: Text(
                      '마지막 업데이트: ${DateFormat('HH:mm:ss').format(data.dateTime)}',
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 14),
                    ),
                  ),
                  const SizedBox(height: 24),
                ],
              ),
            ),
          ),
        ],
      ),
    );
  }
}

/// 현재 상태 대형 카드
class _StatusCard extends StatelessWidget {
  final FallData data;
  const _StatusCard({required this.data});

  @override
  Widget build(BuildContext context) {
    final color = AppColors.statusColor(data.status);
    final statusText = data.status == 'FALL' ? '낙상 감지!'
        : data.status == 'WARNING' ? '주의'
        : '안전';
    final statusEmoji = data.status == 'FALL' ? '🚨'
        : data.status == 'WARNING' ? '⚠️'
        : '✅';
    final desc = data.status == 'FALL' ? '즉시 확인이 필요합니다'
        : data.status == 'WARNING' ? '상태를 확인해 주세요'
        : '정상적으로 활동 중입니다';

    return Padding(
      padding: const EdgeInsets.symmetric(horizontal: 16),
      child: AnimatedContainer(
        duration: const Duration(milliseconds: 500),
        width: double.infinity,
        padding: const EdgeInsets.all(32),
        decoration: BoxDecoration(
          color: color.withOpacity(0.15),
          borderRadius: BorderRadius.circular(24),
          border: Border.all(color: color, width: 3),
          boxShadow: [BoxShadow(color: color.withOpacity(0.3), blurRadius: 20, spreadRadius: 2)],
        ),
        child: Column(
          children: [
            Text(statusEmoji, style: const TextStyle(fontSize: 64)),
            const SizedBox(height: 12),
            Text(statusText,
                style: TextStyle(color: color, fontSize: 40, fontWeight: FontWeight.bold)),
            const SizedBox(height: 8),
            Text(desc,
                style: const TextStyle(color: AppColors.textSecondary, fontSize: 18)),
          ],
        ),
      ),
    );
  }
}

/// 낙상 확률 게이지 바
class _ProbabilityGauge extends StatelessWidget {
  final double prob;
  const _ProbabilityGauge({required this.prob});

  @override
  Widget build(BuildContext context) {
    final color = AppColors.probColor(prob);
    return Padding(
      padding: const EdgeInsets.symmetric(horizontal: 16),
      child: Container(
        padding: const EdgeInsets.all(20),
        decoration: BoxDecoration(
          color: AppColors.cardBg,
          borderRadius: BorderRadius.circular(20),
        ),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                const Text('낙상 위험도', style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
                Text(
                  '${(prob * 100).toStringAsFixed(1)}%',
                  style: TextStyle(color: color, fontSize: 28, fontWeight: FontWeight.bold),
                ),
              ],
            ),
            const SizedBox(height: 12),
            ClipRRect(
              borderRadius: BorderRadius.circular(8),
              child: LinearProgressIndicator(
                value: prob,
                minHeight: 20,
                backgroundColor: Colors.white12,
                valueColor: AlwaysStoppedAnimation<Color>(color),
              ),
            ),
            const SizedBox(height: 8),
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text('0%', style: TextStyle(color: AppColors.textSecondary, fontSize: 12)),
                _ProbLabel(prob: 0.4, label: '주의', color: AppColors.warning),
                _ProbLabel(prob: 0.7, label: '위험', color: AppColors.danger),
                Text('100%', style: TextStyle(color: AppColors.textSecondary, fontSize: 12)),
              ],
            ),
          ],
        ),
      ),
    );
  }
}

class _ProbLabel extends StatelessWidget {
  final double prob;
  final String label;
  final Color color;
  const _ProbLabel({required this.prob, required this.label, required this.color});

  @override
  Widget build(BuildContext context) {
    return Text('$label ${(prob * 100).toInt()}%',
        style: TextStyle(color: color, fontSize: 12, fontWeight: FontWeight.bold));
  }
}

// ============================================================
// 10. 실시간 그래프 (fl_chart)
// ============================================================

class _RealTimeGraph extends ConsumerWidget {
  const _RealTimeGraph();

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final graphData = ref.watch(graphDataProvider);

    return Padding(
      padding: const EdgeInsets.symmetric(horizontal: 16),
      child: Container(
        padding: const EdgeInsets.all(20),
        decoration: BoxDecoration(
          color: AppColors.cardBg,
          borderRadius: BorderRadius.circular(20),
        ),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text('낙상 확률 추이 (최근 1시간)',
                style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
            const SizedBox(height: 4),
            const Text('5분 단위 데이터',
                style: TextStyle(color: AppColors.textSecondary, fontSize: 12)),
            const SizedBox(height: 20),
            SizedBox(
              height: 200,
              child: graphData.isEmpty
                  ? const Center(
                      child: Text('데이터 수집 중...',
                          style: TextStyle(color: AppColors.textSecondary, fontSize: 16)))
                  : _buildChart(graphData),
            ),
            const SizedBox(height: 12),
            // 범례
            Row(
              mainAxisAlignment: MainAxisAlignment.center,
              children: [
                _Legend(color: AppColors.safe, label: '안전 (<40%)'),
                const SizedBox(width: 16),
                _Legend(color: AppColors.warning, label: '주의 (40-70%)'),
                const SizedBox(width: 16),
                _Legend(color: AppColors.danger, label: '위험 (>70%)'),
              ],
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildChart(List<FallData> data) {
    // 최근 30개 포인트만 표시 (그래프 가독성)
    final displayData = data.length > 30 ? data.sublist(data.length - 30) : data;

    final spots = displayData.asMap().entries.map((e) {
      return FlSpot(e.key.toDouble(), e.value.fallProb);
    }).toList();

    // 위험 구간 표시용 horizontal lines
    return LineChart(
      LineChartData(
        minY: 0,
        maxY: 1,
        gridData: FlGridData(
          show: true,
          drawVerticalLine: false,
          horizontalInterval: 0.1,
          getDrawingHorizontalLine: (_) => FlLine(
            color: Colors.white.withOpacity(0.05),
            strokeWidth: 1,
          ),
        ),
        borderData: FlBorderData(show: false),
        titlesData: FlTitlesData(
          rightTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          topTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          bottomTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              interval: 0.2,
              reservedSize: 36,
              getTitlesWidget: (value, _) => Text(
                '${(value * 100).toInt()}%',
                style: const TextStyle(color: AppColors.textSecondary, fontSize: 10),
              ),
            ),
          ),
        ),
        // 위험 구간 배경 표시
        extraLinesData: ExtraLinesData(
          horizontalLines: [
            HorizontalLine(y: 0.4,
                color: AppColors.warning.withOpacity(0.5),
                strokeWidth: 1,
                dashArray: [6, 3]),
            HorizontalLine(y: 0.7,
                color: AppColors.danger.withOpacity(0.5),
                strokeWidth: 1,
                dashArray: [6, 3]),
          ],
        ),
        lineBarsData: [
          LineChartBarData(
            spots: spots,
            isCurved: true,
            curveSmoothness: 0.3,
            color: AppColors.safe,
            barWidth: 3,
            isStrokeCapRound: true,
            dotData: FlDotData(
              show: true,
              getDotPainter: (spot, _, __, ___) {
                final color = AppColors.probColor(spot.y);
                return FlDotCirclePainter(
                  radius: spot.y >= 0.6 ? 6 : 3,
                  color: color,
                  strokeWidth: 2,
                  strokeColor: Colors.white,
                );
              },
            ),
            belowBarData: BarAreaData(
              show: true,
              gradient: LinearGradient(
                colors: [
                  AppColors.safe.withOpacity(0.3),
                  AppColors.safe.withOpacity(0.0),
                ],
                begin: Alignment.topCenter,
                end: Alignment.bottomCenter,
              ),
            ),
          ),
        ],
        lineTouchData: LineTouchData(
          touchTooltipData: LineTouchTooltipData(
            tooltipBgColor: AppColors.surface,
            getTooltipItems: (spots) => spots.map((s) {
              return LineTooltipItem(
                '${(s.y * 100).toStringAsFixed(1)}%',
                TextStyle(color: AppColors.probColor(s.y), fontWeight: FontWeight.bold),
              );
            }).toList(),
          ),
        ),
      ),
      duration: const Duration(milliseconds: 300),
      curve: Curves.easeInOut,
    );
  }
}

class _Legend extends StatelessWidget {
  final Color color;
  final String label;
  const _Legend({required this.color, required this.label});

  @override
  Widget build(BuildContext context) {
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Container(width: 12, height: 12, decoration: BoxDecoration(color: color, shape: BoxShape.circle)),
        const SizedBox(width: 4),
        Text(label, style: const TextStyle(color: AppColors.textSecondary, fontSize: 10)),
      ],
    );
  }
}

// ============================================================
// 11. 긴급상황 페이지
// ============================================================

class EmergencyPage extends ConsumerWidget {
  const EmergencyPage({super.key});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final latestEmergency = ref.watch(latestEmergencyProvider);
    final currentData = ref.watch(currentFallDataProvider).valueOrNull;
    final contacts = ref.watch(contactsProvider);
    final isFall = currentData?.status == 'FALL';

    return Scaffold(
      backgroundColor: isFall ? AppColors.danger.withOpacity(0.15) : AppColors.background,
      body: SafeArea(
        child: SingleChildScrollView(
          padding: const EdgeInsets.all(16),
          child: Column(
            children: [
              const SizedBox(height: 16),
              // 헤더
              Row(
                children: [
                  Icon(Icons.warning_rounded,
                      color: isFall ? AppColors.danger : AppColors.textSecondary, size: 32),
                  const SizedBox(width: 8),
                  const Text('긴급상황', style: TextStyle(color: AppColors.textPrimary, fontSize: 28, fontWeight: FontWeight.bold)),
                ],
              ),
              const SizedBox(height: 24),

              // 현재 상태
              if (latestEmergency != null) _EmergencyStatusCard(data: latestEmergency),
              if (latestEmergency == null)
                Container(
                  width: double.infinity,
                  padding: const EdgeInsets.all(32),
                  decoration: BoxDecoration(
                    color: AppColors.safe.withOpacity(0.1),
                    borderRadius: BorderRadius.circular(20),
                    border: Border.all(color: AppColors.safe),
                  ),
                  child: const Column(
                    children: [
                      Icon(Icons.check_circle_rounded, color: AppColors.safe, size: 64),
                      SizedBox(height: 12),
                      Text('낙상 이벤트 없음', style: TextStyle(color: AppColors.safe, fontSize: 24, fontWeight: FontWeight.bold)),
                      SizedBox(height: 8),
                      Text('현재 안전한 상태입니다', style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
                    ],
                  ),
                ),

              const SizedBox(height: 32),

              // 긴급 전화 버튼 섹션
              const Align(
                alignment: Alignment.centerLeft,
                child: Text('긴급 신고', style: TextStyle(color: AppColors.textSecondary, fontSize: 18, fontWeight: FontWeight.bold)),
              ),
              const SizedBox(height: 12),

              // 119, 112 버튼
              Row(
                children: [
                  Expanded(child: _EmergencyCallButton(
                    icon: Icons.local_hospital_rounded,
                    label: '119',
                    sublabel: '구급대',
                    color: AppColors.danger,
                    phone: '119',
                  )),
                  const SizedBox(width: 12),
                  Expanded(child: _EmergencyCallButton(
                    icon: Icons.local_police_rounded,
                    label: '112',
                    sublabel: '경찰',
                    color: const Color(0xFF2980B9),
                    phone: '112',
                  )),
                ],
              ),
              const SizedBox(height: 12),

              // 보호자 전화 버튼
              const Align(
                alignment: Alignment.centerLeft,
                child: Text('보호자 연락', style: TextStyle(color: AppColors.textSecondary, fontSize: 18, fontWeight: FontWeight.bold)),
              ),
              const SizedBox(height: 12),

              ...contacts.map((contact) => Padding(
                padding: const EdgeInsets.only(bottom: 12),
                child: _ContactCallButton(contact: contact),
              )),

              if (contacts.isEmpty)
                Text('연락처 탭에서 보호자를 추가하세요',
                    style: TextStyle(color: AppColors.textSecondary)),

              const SizedBox(height: 24),

              // 영상 재생 (있을 경우)
              if (latestEmergency?.videoClipUrl != null) ...[
                const Align(
                  alignment: Alignment.centerLeft,
                  child: Text('사고 당시 영상', style: TextStyle(color: AppColors.textSecondary, fontSize: 18, fontWeight: FontWeight.bold)),
                ),
                const SizedBox(height: 12),
                
              ],

              const SizedBox(height: 24),
            ],
          ),
        ),
      ),
    );
  }
}

class _EmergencyStatusCard extends StatelessWidget {
  final FallData data;
  const _EmergencyStatusCard({required this.data});

  @override
  Widget build(BuildContext context) {
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.all(24),
      decoration: BoxDecoration(
        color: AppColors.danger.withOpacity(0.2),
        borderRadius: BorderRadius.circular(20),
        border: Border.all(color: AppColors.danger, width: 2),
      ),
      child: Column(
        children: [
          const Icon(Icons.person_off_rounded, color: AppColors.danger, size: 56),
          const SizedBox(height: 12),
          const Text('낙상 감지됨!',
              style: TextStyle(color: AppColors.danger, fontSize: 28, fontWeight: FontWeight.bold)),
          const SizedBox(height: 8),
          Text(
            '낙상 확률: ${(data.fallProb * 100).toStringAsFixed(0)}%',
            style: const TextStyle(color: AppColors.textPrimary, fontSize: 20),
          ),
          const SizedBox(height: 4),
          Text(
            '감지 시각: ${DateFormat('MM월 dd일 HH시 mm분 ss초').format(data.dateTime)}',
            style: const TextStyle(color: AppColors.textSecondary, fontSize: 15),
          ),
        ],
      ),
    );
  }
}

class _EmergencyCallButton extends StatelessWidget {
  final IconData icon;
  final String label;
  final String sublabel;
  final Color color;
  final String phone;

  const _EmergencyCallButton({
    required this.icon, required this.label, required this.sublabel,
    required this.color, required this.phone,
  });

  @override
  Widget build(BuildContext context) {
    return GestureDetector(
      onTap: () => _makeCall(context, phone),
      child: Container(
        padding: const EdgeInsets.symmetric(vertical: 24),
        decoration: BoxDecoration(
          color: color.withOpacity(0.15),
          borderRadius: BorderRadius.circular(20),
          border: Border.all(color: color, width: 2),
        ),
        child: Column(
          children: [
            Icon(icon, color: color, size: 44),
            const SizedBox(height: 8),
            Text(label, style: TextStyle(color: color, fontSize: 32, fontWeight: FontWeight.bold)),
            Text(sublabel, style: TextStyle(color: color.withOpacity(0.7), fontSize: 14)),
          ],
        ),
      ),
    );
  }

  void _makeCall(BuildContext context, String phone) async {
    // 전화 확인 다이얼로그
    final confirmed = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: AppColors.surface,
        title: Text('$label에 전화하시겠습니까?',
            style: const TextStyle(color: AppColors.textPrimary, fontSize: 20)),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('취소', style: TextStyle(fontSize: 18)),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: AppColors.danger),
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('전화하기', style: TextStyle(fontSize: 18)),
          ),
        ],
      ),
    );

    if (confirmed == true) {
      final uri = Uri(scheme: 'tel', path: phone);
      if (await canLaunchUrl(uri)) {
        await launchUrl(uri);
      }
    }
  }
}

class _ContactCallButton extends StatelessWidget {
  final EmergencyContact contact;
  const _ContactCallButton({required this.contact});

  @override
  Widget build(BuildContext context) {
    return GestureDetector(
      onTap: () => _call(context),
      child: Container(
        width: double.infinity,
        padding: const EdgeInsets.symmetric(horizontal: 24, vertical: 20),
        decoration: BoxDecoration(
          color: const Color(0xFF8E44AD).withOpacity(0.15),
          borderRadius: BorderRadius.circular(20),
          border: Border.all(color: const Color(0xFF8E44AD), width: 2),
        ),
        child: Row(
          children: [
            const Icon(Icons.person_rounded, color: Color(0xFF8E44AD), size: 36),
            const SizedBox(width: 16),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(contact.name,
                      style: const TextStyle(color: AppColors.textPrimary, fontSize: 20, fontWeight: FontWeight.bold)),
                  Text(contact.phone,
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 16)),
                  Text(contact.relation,
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 14)),
                ],
              ),
            ),
            const Icon(Icons.call_rounded, color: Color(0xFF8E44AD), size: 36),
          ],
        ),
      ),
    );
  }

  void _call(BuildContext context) async {
    final confirmed = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: AppColors.surface,
        title: Text('${contact.name}에게 전화하시겠습니까?',
            style: const TextStyle(color: AppColors.textPrimary, fontSize: 18)),
        content: Text(contact.phone, style: const TextStyle(color: AppColors.textSecondary, fontSize: 22)),
        actions: [
          TextButton(onPressed: () => Navigator.pop(ctx, false),
              child: const Text('취소', style: TextStyle(fontSize: 18))),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: const Color(0xFF8E44AD)),
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('전화하기', style: TextStyle(fontSize: 18)),
          ),
        ],
      ),
    );
    if (confirmed == true) {
      final uri = Uri(scheme: 'tel', path: contact.phone);
      if (await canLaunchUrl(uri)) await launchUrl(uri);
    }
  }
}

// ============================================================
// 12. 히스토리 페이지 (7일 낙상 기록 + 영상 조회)
// ============================================================

class HistoryPage extends ConsumerWidget {
  const HistoryPage({super.key});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final events = ref.watch(fallHistoryProvider);

    return SafeArea(
      child: Column(
        children: [
          // 헤더
          Padding(
            padding: const EdgeInsets.fromLTRB(16, 16, 16, 8),
            child: Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                const Text('낙상 기록',
                    style: TextStyle(color: AppColors.textPrimary, fontSize: 28, fontWeight: FontWeight.bold)),
                Container(
                  padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
                  decoration: BoxDecoration(
                    color: AppColors.danger.withOpacity(0.15),
                    borderRadius: BorderRadius.circular(12),
                    border: Border.all(color: AppColors.danger),
                  ),
                  child: Text('총 ${events.length}건',
                      style: const TextStyle(color: AppColors.danger, fontSize: 16)),
                ),
              ],
            ),
          ),
          // 임계값 안내
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
            child: Container(
              padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
              decoration: BoxDecoration(
                color: AppColors.warning.withOpacity(0.1),
                borderRadius: BorderRadius.circular(8),
              ),
              child: Row(
                children: [
                  const Icon(Icons.info_outline, color: AppColors.warning, size: 16),
                  const SizedBox(width: 8),
                  Text(
                    '낙상 확률 ${(StorageService.fallThreshold * 100).toInt()}% 이상 기록만 표시됩니다',
                    style: const TextStyle(color: AppColors.warning, fontSize: 13),
                  ),
                ],
              ),
            ),
          ),
          const SizedBox(height: 8),

          // 리스트
          Expanded(
            child: events.isEmpty
                ? const Center(
                    child: Column(
                      mainAxisAlignment: MainAxisAlignment.center,
                      children: [
                        Icon(Icons.check_circle_rounded, color: AppColors.safe, size: 72),
                        SizedBox(height: 16),
                        Text('낙상 기록 없음', style: TextStyle(color: AppColors.textPrimary, fontSize: 24)),
                        SizedBox(height: 8),
                        Text('안전한 상태가 유지되고 있습니다', style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
                      ],
                    ),
                  )
                : ListView.builder(
                    padding: const EdgeInsets.symmetric(horizontal: 16),
                    itemCount: events.length,
                    itemBuilder: (ctx, i) => _HistoryItem(event: events[i]),
                  ),
          ),
        ],
      ),
    );
  }
}

class _HistoryItem extends StatelessWidget {
  final FallEvent event;
  const _HistoryItem({required this.event});

  @override
  Widget build(BuildContext context) {
    final color = AppColors.probColor(event.fallProb);
    return Card(
      color: AppColors.cardBg,
      margin: const EdgeInsets.only(bottom: 12),
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(16)),
      child: InkWell(
        borderRadius: BorderRadius.circular(16),
        onTap: event.videoClipUrl != null
            ? () => _openVideo(context, event)
            : null,
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Row(
            children: [
              // 확률 원형 표시
              Container(
                width: 64,
                height: 64,
                decoration: BoxDecoration(
                  color: color.withOpacity(0.15),
                  shape: BoxShape.circle,
                  border: Border.all(color: color, width: 2),
                ),
                child: Center(
                  child: Text(
                    '${(event.fallProb * 100).toStringAsFixed(0)}%',
                    style: TextStyle(color: color, fontSize: 15, fontWeight: FontWeight.bold),
                  ),
                ),
              ),
              const SizedBox(width: 16),
              // 날짜/시간 정보
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      DateFormat('yyyy년 MM월 dd일').format(event.dateTime),
                      style: const TextStyle(color: AppColors.textPrimary, fontSize: 16, fontWeight: FontWeight.bold),
                    ),
                    Text(
                      DateFormat('HH시 mm분 ss초').format(event.dateTime),
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 14),
                    ),
                    const SizedBox(height: 4),
                    Container(
                      padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 2),
                      decoration: BoxDecoration(
                        color: color.withOpacity(0.15),
                        borderRadius: BorderRadius.circular(6),
                      ),
                      child: Text(
                        event.status == 'FALL' ? '낙상 감지' : '위험 수준',
                        style: TextStyle(color: color, fontSize: 12),
                      ),
                    ),
                  ],
                ),
              ),
              // 영상 버튼
              if (event.videoClipUrl != null)
                Container(
                  padding: const EdgeInsets.all(12),
                  decoration: BoxDecoration(
                    color: AppColors.danger.withOpacity(0.15),
                    borderRadius: BorderRadius.circular(12),
                  ),
                  child: Column(
                    mainAxisSize: MainAxisSize.min,
                    children: [
                      const Icon(Icons.play_circle_rounded, color: AppColors.danger, size: 32),
                      const SizedBox(height: 2),
                      const Text('영상\n보기', textAlign: TextAlign.center,
                          style: TextStyle(color: AppColors.danger, fontSize: 11)),
                    ],
                  ),
                ),
            ],
          ),
        ),
      ),
    );
  }

  void _openVideo(BuildContext context, FallEvent event) {
    Navigator.push(context, MaterialPageRoute(
      builder: (_) => VideoPlayerPage(event: event),
    ));
  }
}

// ============================================================
// 13. 영상 재생 페이지 (±20초 클립 조회)
// ============================================================

class VideoPlayerPage extends StatefulWidget {
  final FallEvent event;
  const VideoPlayerPage({super.key, required this.event});

  @override
  State<VideoPlayerPage> createState() => _VideoPlayerPageState();
}

class _VideoPlayerPageState extends State<VideoPlayerPage> {
  VideoPlayerController? _videoController;
  ChewieController? _chewieController;
  bool _isLoading = true;
  String? _error;

  // ±20초 클립 범위 (실제 CCTV 시스템에서는 서버에 시간 범위 요청)
  static const int clipWindowSeconds = 20;

  @override
  void initState() {
    super.initState();
    _initVideo();
  }

  Future<void> _initVideo() async {
    try {
      _videoController = VideoPlayerController.networkUrl(
        Uri.parse(widget.event.videoClipUrl!),
      );
      await _videoController!.initialize();

      // ±20초: 실제 시스템에서는 timestamp - 20초부터 + 20초까지 클립 URL 요청
      // 데모에서는 전체 영상을 20초 지점부터 시작
      await _videoController!.seekTo(const Duration(seconds: 10));

      _chewieController = ChewieController(
        videoPlayerController: _videoController!,
        autoPlay: true,
        looping: false,
        aspectRatio: 16 / 9,
        materialProgressColors: ChewieProgressColors(
          playedColor: AppColors.danger,
          handleColor: AppColors.danger,
        ),
        placeholder: Container(color: Colors.black),
        errorBuilder: (ctx, error) => Center(
          child: Text(error, style: const TextStyle(color: Colors.white)),
        ),
      );

      setState(() => _isLoading = false);
    } catch (e) {
      setState(() {
        _isLoading = false;
        _error = e.toString();
      });
    }
  }

  @override
  void dispose() {
    _videoController?.dispose();
    _chewieController?.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      backgroundColor: Colors.black,
      appBar: AppBar(
        backgroundColor: Colors.black,
        leading: IconButton(
          icon: const Icon(Icons.arrow_back, color: Colors.white),
          onPressed: () => Navigator.pop(context),
        ),
        title: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text('사고 영상', style: TextStyle(color: Colors.white, fontSize: 18)),
            Text(
              DateFormat('MM월 dd일 HH:mm:ss').format(widget.event.dateTime),
              style: const TextStyle(color: Colors.white60, fontSize: 13),
            ),
          ],
        ),
      ),
      body: Column(
        children: [
          // 클립 범위 안내
          Container(
            width: double.infinity,
            color: AppColors.danger.withOpacity(0.2),
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 10),
            child: Row(
              children: [
                const Icon(Icons.access_time, color: AppColors.danger, size: 18),
                const SizedBox(width: 8),
                Text(
                  '낙상 감지 ±${clipWindowSeconds}초 영상 클립',
                  style: const TextStyle(color: AppColors.danger, fontSize: 14, fontWeight: FontWeight.bold),
                ),
                const SizedBox(width: 8),
                Text(
                  '(${DateFormat('HH:mm:ss').format(widget.event.dateTime.subtract(const Duration(seconds: clipWindowSeconds)))} ~ '
                  '${DateFormat('HH:mm:ss').format(widget.event.dateTime.add(const Duration(seconds: clipWindowSeconds)))})',
                  style: const TextStyle(color: Colors.white60, fontSize: 12),
                ),
              ],
            ),
          ),

          // 비디오 플레이어
          Expanded(
            child: _isLoading
                ? const Center(child: CircularProgressIndicator(color: AppColors.danger))
                : _error != null
                    ? Center(
                        child: Column(
                          mainAxisAlignment: MainAxisAlignment.center,
                          children: [
                            const Icon(Icons.error_rounded, color: AppColors.danger, size: 56),
                            const SizedBox(height: 16),
                            const Text('영상을 불러올 수 없습니다',
                                style: TextStyle(color: Colors.white, fontSize: 18)),
                            const SizedBox(height: 8),
                            Text(_error!, style: const TextStyle(color: Colors.white54, fontSize: 12)),
                          ],
                        ),
                      )
                    : Chewie(controller: _chewieController!),
          ),

          // 낙상 정보
          Container(
            width: double.infinity,
            color: AppColors.surface,
            padding: const EdgeInsets.all(16),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text('감지 정보', style: TextStyle(color: AppColors.textSecondary, fontSize: 14)),
                const SizedBox(height: 8),
                Row(
                  children: [
                    _InfoChip(label: '낙상 확률', value: '${(widget.event.fallProb * 100).toStringAsFixed(1)}%', color: AppColors.danger),
                    const SizedBox(width: 12),
                    _InfoChip(label: '상태', value: widget.event.status, color: AppColors.probColor(widget.event.fallProb)),
                  ],
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}

class _InfoChip extends StatelessWidget {
  final String label;
  final String value;
  final Color color;
  const _InfoChip({required this.label, required this.value, required this.color});

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
      decoration: BoxDecoration(
        color: color.withOpacity(0.15),
        borderRadius: BorderRadius.circular(8),
        border: Border.all(color: color),
      ),
      child: Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          Text('$label: ', style: const TextStyle(color: AppColors.textSecondary, fontSize: 13)),
          Text(value, style: TextStyle(color: color, fontSize: 13, fontWeight: FontWeight.bold)),
        ],
      ),
    );
  }
}

// ============================================================
// 14. 연락처 관리 페이지
// ============================================================

class ContactsPage extends ConsumerWidget {
  const ContactsPage({super.key});

  @override
  Widget build(BuildContext context, WidgetRef ref) {
    final contacts = ref.watch(contactsProvider);

    return SafeArea(
      child: Column(
        children: [
          // 헤더
          Padding(
            padding: const EdgeInsets.fromLTRB(16, 16, 16, 0),
            child: Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                const Text('긴급 연락처',
                    style: TextStyle(color: AppColors.textPrimary, fontSize: 28, fontWeight: FontWeight.bold)),
                ElevatedButton.icon(
                  style: ElevatedButton.styleFrom(
                    backgroundColor: AppColors.safe,
                    foregroundColor: Colors.black,
                    padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 12),
                    shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
                  ),
                  icon: const Icon(Icons.add, size: 22),
                  label: const Text('추가', style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
                  onPressed: () => _showAddContactDialog(context, ref),
                ),
              ],
            ),
          ),

          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
            child: Container(
              padding: const EdgeInsets.all(12),
              decoration: BoxDecoration(
                color: AppColors.warning.withOpacity(0.1),
                borderRadius: BorderRadius.circular(10),
              ),
              child: const Row(
                children: [
                  Icon(Icons.info_outline, color: AppColors.warning, size: 18),
                  SizedBox(width: 8),
                  Expanded(
                    child: Text(
                      '최소 1명의 보호자 연락처를 저장해 주세요',
                      style: TextStyle(color: AppColors.warning, fontSize: 14),
                    ),
                  ),
                ],
              ),
            ),
          ),

          Expanded(
            child: contacts.isEmpty
                ? const Center(
                    child: Column(
                      mainAxisAlignment: MainAxisAlignment.center,
                      children: [
                        Icon(Icons.person_add_alt_1_rounded, color: AppColors.textSecondary, size: 72),
                        SizedBox(height: 16),
                        Text('연락처가 없습니다', style: TextStyle(color: AppColors.textSecondary, fontSize: 22)),
                        SizedBox(height: 8),
                        Text('위의 추가 버튼을 눌러 보호자를\n등록해 주세요',
                            textAlign: TextAlign.center,
                            style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
                      ],
                    ),
                  )
                : ListView.builder(
                    padding: const EdgeInsets.symmetric(horizontal: 16),
                    itemCount: contacts.length,
                    itemBuilder: (ctx, i) => _ContactCard(
                      contact: contacts[i],
                      onDelete: () async {
                        await StorageService.deleteContact(i);
                        ref.read(contactsProvider.notifier).state =
                            StorageService.getContacts();
                      },
                    ),
                  ),
          ),
        ],
      ),
    );
  }

  void _showAddContactDialog(BuildContext context, WidgetRef ref) {
    final nameCtrl = TextEditingController();
    final phoneCtrl = TextEditingController();
    final relationCtrl = TextEditingController();

    showDialog(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: AppColors.surface,
        title: const Text('연락처 추가', style: TextStyle(color: AppColors.textPrimary, fontSize: 22)),
        content: SingleChildScrollView(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              _DialogField(controller: nameCtrl, label: '이름', hint: '예: 홍길동'),
              const SizedBox(height: 12),
              _DialogField(controller: phoneCtrl, label: '전화번호', hint: '예: 010-1234-5678',
                  keyboardType: TextInputType.phone),
              const SizedBox(height: 12),
              _DialogField(controller: relationCtrl, label: '관계', hint: '예: 아들, 딸, 배우자'),
            ],
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('취소', style: TextStyle(fontSize: 18)),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: AppColors.safe),
            onPressed: () async {
              if (nameCtrl.text.isEmpty || phoneCtrl.text.isEmpty) return;
              final contact = EmergencyContact(
                name: nameCtrl.text,
                phone: phoneCtrl.text,
                relation: relationCtrl.text.isEmpty ? '가족' : relationCtrl.text,
              );
              await StorageService.addContact(contact);
              ref.read(contactsProvider.notifier).state = StorageService.getContacts();
              if (ctx.mounted) Navigator.pop(ctx);
            },
            child: const Text('저장', style: TextStyle(fontSize: 18, color: Colors.black)),
          ),
        ],
      ),
    );
  }
}

class _DialogField extends StatelessWidget {
  final TextEditingController controller;
  final String label;
  final String hint;
  final TextInputType? keyboardType;

  const _DialogField({
    required this.controller, required this.label, required this.hint, this.keyboardType,
  });

  @override
  Widget build(BuildContext context) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Text(label, style: const TextStyle(color: AppColors.textSecondary, fontSize: 15)),
        const SizedBox(height: 6),
        TextField(
          controller: controller,
          keyboardType: keyboardType,
          style: const TextStyle(color: AppColors.textPrimary, fontSize: 18),
          decoration: InputDecoration(
            hintText: hint,
            hintStyle: const TextStyle(color: AppColors.textSecondary),
            filled: true,
            fillColor: AppColors.cardBg,
            border: OutlineInputBorder(
              borderRadius: BorderRadius.circular(12),
              borderSide: BorderSide.none,
            ),
            contentPadding: const EdgeInsets.symmetric(horizontal: 16, vertical: 14),
          ),
        ),
      ],
    );
  }
}

class _ContactCard extends StatelessWidget {
  final EmergencyContact contact;
  final VoidCallback onDelete;

  const _ContactCard({required this.contact, required this.onDelete});

  @override
  Widget build(BuildContext context) {
    return Card(
      color: AppColors.cardBg,
      margin: const EdgeInsets.only(bottom: 12),
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(16)),
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Row(
          children: [
            Container(
              width: 56,
              height: 56,
              decoration: const BoxDecoration(
                color: Color(0xFF8E44AD),
                shape: BoxShape.circle,
              ),
              child: const Icon(Icons.person_rounded, color: Colors.white, size: 32),
            ),
            const SizedBox(width: 16),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(contact.name,
                      style: const TextStyle(color: AppColors.textPrimary, fontSize: 20, fontWeight: FontWeight.bold)),
                  Text(contact.phone,
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 17)),
                  Text(contact.relation,
                      style: const TextStyle(color: AppColors.textSecondary, fontSize: 14)),
                ],
              ),
            ),
            Column(
              children: [
                IconButton(
                  icon: const Icon(Icons.call_rounded, color: AppColors.safe, size: 30),
                  onPressed: () async {
                    final uri = Uri(scheme: 'tel', path: contact.phone);
                    if (await canLaunchUrl(uri)) await launchUrl(uri);
                  },
                ),
                IconButton(
                  icon: const Icon(Icons.delete_rounded, color: AppColors.danger, size: 26),
                  onPressed: () => _confirmDelete(context),
                ),
              ],
            ),
          ],
        ),
      ),
    );
  }

  void _confirmDelete(BuildContext context) {
    showDialog(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: AppColors.surface,
        title: Text('${contact.name} 삭제',
            style: const TextStyle(color: AppColors.textPrimary, fontSize: 20)),
        content: const Text('이 연락처를 삭제하시겠습니까?',
            style: TextStyle(color: AppColors.textSecondary, fontSize: 16)),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('취소', style: TextStyle(fontSize: 18)),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: AppColors.danger),
            onPressed: () {
              onDelete();
              Navigator.pop(ctx);
            },
            child: const Text('삭제', style: TextStyle(fontSize: 18)),
          ),
        ],
      ),
    );
  }
}

// ============================================================
// 15. 비디오 조회 (히스토리에서 직접 접근)
// ============================================================

/// 히스토리에서 ±20초 영상 클립 URL을 생성하는 유틸
/// 실제 CCTV/라즈베리파이 시스템에서는:
/// GET http://[raspi-ip]:8080/clip?start=[timestamp-20]&end=[timestamp+20]
/// 형태로 요청하면 해당 구간 영상 클립을 반환받음
class VideoClipUtil {
  static String buildClipUrl(String baseUrl, int timestamp) {
    final start = timestamp - 20;
    final end = timestamp + 20;
    // 실제 구현 시 아래 URL로 교체
    // return 'http://raspberrypi.local:8080/clip?start=$start&end=$end';
    return baseUrl; // 데모에서는 base URL 사용
  }
}