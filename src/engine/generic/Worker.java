package engine.generic;

import engine.tools.Logger;
import engine.tools.HTTP;

public class Worker {
    private static final Logger logger = Logger.getLogger(Worker.class);

    // HW6 Flame Worker uses: startPingThread(coordinatorAddr, id, port)
    public static void startPingThread(String coordinatorAddr, String id, int port) {
        Thread t = new Thread(() -> {
            int failures = 0;
            while (true) {
                try {
                    String url = "http://" + coordinatorAddr + "/ping?id=" + id + "&port=" + port;
                    HTTP.doRequest("GET", url, null);
                    failures = 0;
                } catch (Exception e) {
                    if (++failures > 3) logger.warn("Ping failed: " + e.getMessage());
                }
                try { Thread.sleep(5000); } catch (InterruptedException e) { break; }
            }
        });
        t.setDaemon(true);
        t.start();
    }
}
