package com.vilk.autoclaw2api;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.net.ConnectivityManager;
import android.net.LinkProperties;
import android.net.Network;
import android.os.Build;
import android.os.Handler;
import android.os.IBinder;
import android.os.Looper;
import android.util.Log;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;

/**
 * 前台保活 Service：拉起并守护内嵌 Go 核心网关进程（libautoclaw2api.so），
 * 挂起常驻通知防止切到其他 AI 客户端时被系统回收。
 */
public class GatewayService extends Service {
    private static final String TAG = "AutoClaw2APIService";

    public static final String ACTION_START = "com.vilk.autoclaw2api.ACTION_START";
    public static final String ACTION_STOP = "com.vilk.autoclaw2api.ACTION_STOP";

    public static final String LISTEN_HOST = "127.0.0.1";
    public static final int LISTEN_PORT = 8080;
    public static final String LISTEN_ADDR = LISTEN_HOST + ":" + LISTEN_PORT;
    public static final String BASE_URL = "http://" + LISTEN_ADDR;
    public static final String API_V1_URL = BASE_URL + "/v1";

    public static final int STATE_STOPPED = 0;
    public static final int STATE_STARTING = 1;
    public static final int STATE_RUNNING = 2;
    public static final int STATE_ERROR = 3;

    private static final String CHANNEL_ID = "autoclaw2api_gateway";
    private static final int NOTIFICATION_ID = 8080;

    public interface StateListener {
        void onGatewayStateChanged(int state, String message);
    }

    private static final CopyOnWriteArraySet<StateListener> LISTENERS = new CopyOnWriteArraySet<>();
    private static final Handler MAIN_HANDLER = new Handler(Looper.getMainLooper());

    private static volatile int currentState = STATE_STOPPED;
    private static volatile String currentMessage = "网关未运行";

    private final Object procLock = new Object();
    private Process gatewayProcess;
    private volatile boolean stopping = false;

    public static int getState() {
        return currentState;
    }

    public static String getMessage() {
        return currentMessage;
    }

    public static void addListener(StateListener listener) {
        if (listener != null) {
            LISTENERS.add(listener);
        }
    }

    public static void removeListener(StateListener listener) {
        if (listener != null) {
            LISTENERS.remove(listener);
        }
    }

    public static void startGateway(Context context) {
        Intent intent = new Intent(context, GatewayService.class);
        intent.setAction(ACTION_START);
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            context.startForegroundService(intent);
        } else {
            context.startService(intent);
        }
    }

    public static void stopGateway(Context context) {
        Intent intent = new Intent(context, GatewayService.class);
        intent.setAction(ACTION_STOP);
        context.startService(intent);
    }

    @Override
    public void onCreate() {
        super.onCreate();
        ensureNotificationChannel();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent != null ? intent.getAction() : ACTION_START;
        if (ACTION_STOP.equals(action)) {
            stopGatewayInternal();
            stopForegroundCompat();
            stopSelf();
            return START_NOT_STICKY;
        }

        stopping = false;
        promoteToForeground(buildNotification("AutoClaw2API 启动中...", "正在拉起本地核心网关 " + LISTEN_ADDR));
        startGatewayAsync();
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        stopGatewayInternal();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private void startGatewayAsync() {
        synchronized (procLock) {
            if (gatewayProcess != null && gatewayProcess.isAlive()) {
                if (currentState == STATE_RUNNING) {
                    updateNotification("AutoClaw2API 运行中 · " + LISTEN_ADDR,
                            "点击打开控制台 · API 地址 " + API_V1_URL);
                }
                return;
            }
        }
        publishState(STATE_STARTING, "正在启动本地核心网关...");

        Thread worker = new Thread(() -> {
            try {
                File binFile = new File(getApplicationInfo().nativeLibraryDir, "libautoclaw2api.so");
                if (!binFile.exists()) {
                    publishState(STATE_ERROR, "未找到核心二进制: " + binFile.getAbsolutePath());
                    stopForegroundCompat();
                    stopSelf();
                    return;
                }
                if (!binFile.canExecute()) {
                    binFile.setExecutable(true, false);
                }

                File workDir = getFilesDir();
                File configFile = new File(workDir, "config.json");
                File authDir = new File(workDir, "auths");
                File dataDir = new File(workDir, "data");
                if (!authDir.exists() && !authDir.mkdirs()) {
                    Log.w(TAG, "mkdirs failed for " + authDir.getAbsolutePath());
                }
                if (!dataDir.exists() && !dataDir.mkdirs()) {
                    Log.w(TAG, "mkdirs failed for " + dataDir.getAbsolutePath());
                }

                List<String> cmd = new ArrayList<>();
                cmd.add(binFile.getAbsolutePath());
                cmd.add("-config");
                cmd.add(configFile.getAbsolutePath());
                cmd.add("-listen");
                cmd.add(LISTEN_ADDR);

                ProcessBuilder pb = new ProcessBuilder(cmd);
                pb.directory(workDir);
                pb.redirectErrorStream(true);

                Map<String, String> env = pb.environment();
                env.put("HOME", workDir.getAbsolutePath());
                env.put("TMPDIR", getCacheDir().getAbsolutePath());

                String dnsServers = resolveActiveDnsServers();
                if (!dnsServers.isEmpty()) {
                    env.put("AUTOCLAW_DNS_SERVERS", dnsServers);
                }

                Process proc;
                synchronized (procLock) {
                    if (stopping) {
                        return;
                    }
                    proc = pb.start();
                    gatewayProcess = proc;
                }

                final String[] lastLine = new String[]{""};
                Thread logDrainer = new Thread(() -> {
                    try (BufferedReader br = new BufferedReader(
                            new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = br.readLine()) != null) {
                            lastLine[0] = line;
                            Log.d(TAG, "[go] " + line);
                        }
                    } catch (Exception ignored) {
                    }
                }, "autoclaw2api-log-drain");
                logDrainer.setDaemon(true);
                logDrainer.start();

                boolean ready = waitUntilHealthy(proc, 60, 150);
                if (stopping) {
                    return;
                }
                if (ready) {
                    publishState(STATE_RUNNING, "运行中 · " + LISTEN_ADDR);
                    updateNotification("AutoClaw2API 运行中 · " + LISTEN_ADDR,
                            "点击打开控制台 · API 地址 " + API_V1_URL);
                    watchProcessExit(proc, lastLine);
                } else {
                    String errDetail = lastLine[0] != null && !lastLine[0].isEmpty()
                            ? lastLine[0]
                            : "核心进程启动超时或异常退出";
                    publishState(STATE_ERROR, errDetail);
                    stopGatewayInternal();
                    stopForegroundCompat();
                    stopSelf();
                }
            } catch (Exception e) {
                Log.e(TAG, "failed to start gateway", e);
                publishState(STATE_ERROR, "启动失败: " + e.getMessage());
                stopForegroundCompat();
                stopSelf();
            }
        }, "autoclaw2api-launcher");
        worker.setDaemon(true);
        worker.start();
    }

    private void watchProcessExit(Process proc, String[] lastLine) {
        try {
            int code = proc.waitFor();
            if (!stopping) {
                String msg = "网关进程意外退出 (code=" + code + ")";
                if (lastLine[0] != null && !lastLine[0].isEmpty()) {
                    msg = msg + ": " + lastLine[0];
                }
                publishState(STATE_ERROR, msg);
                stopForegroundCompat();
                stopSelf();
            }
        } catch (InterruptedException ignored) {
        }
    }

    private boolean waitUntilHealthy(Process proc, int attempts, long sleepMs) {
        for (int i = 0; i < attempts; i++) {
            if (stopping || !proc.isAlive()) {
                return false;
            }
            if (probeHealth()) {
                return true;
            }
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                return false;
            }
        }
        return false;
    }

    private boolean probeHealth() {
        HttpURLConnection conn = null;
        try {
            URL url = new URL(BASE_URL + "/health");
            conn = (HttpURLConnection) url.openConnection();
            conn.setConnectTimeout(600);
            conn.setReadTimeout(600);
            conn.setRequestMethod("GET");
            return conn.getResponseCode() == 200;
        } catch (Exception ignored) {
            return false;
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private void stopGatewayInternal() {
        stopping = true;
        Process proc;
        synchronized (procLock) {
            proc = gatewayProcess;
            gatewayProcess = null;
        }
        if (proc != null) {
            try {
                proc.destroy();
                if (!proc.waitFor(1500, TimeUnit.MILLISECONDS)) {
                    proc.destroyForcibly();
                }
            } catch (Exception e) {
                try {
                    proc.destroyForcibly();
                } catch (Exception ignored) {
                }
            }
        }
        if (currentState != STATE_ERROR) {
            publishState(STATE_STOPPED, "网关已停止");
        }
    }

    private String resolveActiveDnsServers() {
        try {
            ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm == null) {
                return "";
            }
            Network active = cm.getActiveNetwork();
            if (active == null) {
                return "";
            }
            LinkProperties lp = cm.getLinkProperties(active);
            if (lp == null || lp.getDnsServers() == null) {
                return "";
            }
            StringBuilder sb = new StringBuilder();
            for (InetAddress addr : lp.getDnsServers()) {
                String host = addr.getHostAddress();
                if (host != null && !host.isEmpty()) {
                    if (sb.length() > 0) {
                        sb.append(',');
                    }
                    sb.append(host);
                }
            }
            return sb.toString();
        } catch (Exception e) {
            Log.w(TAG, "resolveActiveDnsServers error", e);
            return "";
        }
    }

    private void ensureNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm != null) {
                NotificationChannel ch = new NotificationChannel(
                        CHANNEL_ID,
                        "AutoClaw2API 本地网关保活",
                        NotificationManager.IMPORTANCE_LOW
                );
                ch.setDescription("保持 AutoClaw2API 本地 AI 网关在后台持续运行");
                ch.setShowBadge(false);
                nm.createNotificationChannel(ch);
            }
        }
    }

    private Notification buildNotification(String title, String content) {
        Intent openIntent = new Intent(this, MainActivity.class);
        openIntent.setFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP | Intent.FLAG_ACTIVITY_CLEAR_TOP);
        int piFlags = PendingIntent.FLAG_UPDATE_CURRENT | PendingIntent.FLAG_IMMUTABLE;
        PendingIntent openPending = PendingIntent.getActivity(this, 1, openIntent, piFlags);

        Intent stopIntent = new Intent(this, GatewayService.class);
        stopIntent.setAction(ACTION_STOP);
        PendingIntent stopPending = PendingIntent.getService(this, 2, stopIntent, piFlags);

        Notification.Builder builder;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            builder = new Notification.Builder(this, CHANNEL_ID);
        } else {
            builder = new Notification.Builder(this);
        }
        builder.setSmallIcon(R.drawable.ic_stat_autoclaw)
                .setContentTitle(title)
                .setContentText(content)
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .setContentIntent(openPending)
                .addAction(new Notification.Action.Builder(null, "停止服务", stopPending).build());

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            builder.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE);
        }
        return builder.build();
    }

    private void promoteToForeground(Notification notif) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(NOTIFICATION_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC);
        } else {
            startForeground(NOTIFICATION_ID, notif);
        }
    }

    private void updateNotification(String title, String content) {
        NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) {
            nm.notify(NOTIFICATION_ID, buildNotification(title, content));
        }
    }

    private void stopForegroundCompat() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
            stopForeground(STOP_FOREGROUND_REMOVE);
        } else {
            stopForeground(true);
        }
    }

    private static void publishState(int state, String msg) {
        currentState = state;
        currentMessage = msg != null ? msg : "";
        MAIN_HANDLER.post(() -> {
            for (StateListener l : LISTENERS) {
                l.onGatewayStateChanged(currentState, currentMessage);
            }
        });
    }
}
