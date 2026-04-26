package engine.generic;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import engine.webserver.Server;
import engine.tools.Logger;

public class Coordinator {
    private static final Logger logger = Logger.getLogger(Coordinator.class);

    static class WorkerEntry {
        final String id;
        String ip;
        int port;
        volatile long lastPing;
        WorkerEntry(String id, String ip, int port) {
            this.id = id; this.ip = ip; this.port = port;
            lastPing = System.currentTimeMillis();
        }
    }

    private static final ConcurrentHashMap<String, WorkerEntry> workers = new ConcurrentHashMap<>();

    public static Vector<String> getWorkers() {
        long now = System.currentTimeMillis();
        List<WorkerEntry> active = new ArrayList<>();
        workers.values().forEach(w -> { if (now - w.lastPing <= 15000) active.add(w); });
        active.sort(Comparator.comparing(w -> w.id));
        Vector<String> result = new Vector<>();
        for (WorkerEntry w : active) result.add(w.ip + ":" + w.port);
        return result;
    }

    public static String clientTable() {
        Vector<String> ws = getWorkers();
        StringBuilder sb = new StringBuilder("<table border='1'><tr><th>Worker</th></tr>");
        for (String w : ws) sb.append("<tr><td><a href='http://").append(w).append("'>").append(w).append("</a></td></tr>");
        sb.append("</table>");
        return sb.toString();
    }

    // Also expose workerTable() for KVS coordinator compatibility
    public static String workerTable() { return clientTable(); }

    public static void registerRoutes() {
        Server.get("/ping", (req, res) -> {
            String id = req.queryParams("id");
            String portStr = req.queryParams("port");
            if (id == null || portStr == null) { res.status(400, "Bad Request"); return "Missing id or port"; }
            int port = Integer.parseInt(portStr);
            String ip = req.ip();
            workers.compute(id, (k, existing) -> {
                if (existing == null) return new WorkerEntry(id, ip, port);
                existing.ip = ip; existing.port = port; existing.lastPing = System.currentTimeMillis();
                return existing;
            });
            return "OK";
        });

        Server.get("/workers", (req, res) -> {
            Vector<String> ws = getWorkers();
            StringBuilder sb = new StringBuilder().append(ws.size()).append("\n");
            for (String w : ws) { String[] parts = w.split(":"); sb.append("worker,").append(parts[0]).append(":").append(parts[1]).append("\n"); }
            res.type("text/plain");
            return sb.toString();
        });
    }
}
