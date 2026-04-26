package engine.webserver;

import java.io.*;
import java.net.*;
import java.util.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import javax.net.ssl.*;

import engine.tools.Logger;

public class Server {
    private static final Logger logger = Logger.getLogger(Server.class);

    private static int portNum = 80;
    private static int securePortNum = -1;
    private static String staticDir = null;
    private static boolean started = false;
    private static final List<RouteEntry> routes = new ArrayList<>();

    // Session store: session ID -> SessionImpl
    private static final Map<String, SessionImpl> sessions = new java.util.concurrent.ConcurrentHashMap<>();

    // Session cleanup thread
    static {
        Thread cleanup = new Thread(() -> {
            while (true) {
                try { Thread.sleep(5000); } catch (InterruptedException e) { break; }
                long now = System.currentTimeMillis();
                sessions.entrySet().removeIf(e -> {
                    SessionImpl s = e.getValue();
                    return now - s.lastAccessed > (long) s.maxInterval * 1000;
                });
            }
        });
        cleanup.setDaemon(true);
        cleanup.start();
    }

    public static void port(int p) { portNum = p; }

    public static void securePort(int p) {
        securePortNum = p;
    }

    public static void get(String path, Route h) { routes.add(new RouteEntry("GET", path, h)); ensureStarted(); }
    public static void post(String path, Route h) { routes.add(new RouteEntry("POST", path, h)); ensureStarted(); }
    public static void put(String path, Route h) { routes.add(new RouteEntry("PUT", path, h)); ensureStarted(); }

    public static class staticFiles {
        public static void location(String dir) { staticDir = dir; ensureStarted(); }
    }

    private static synchronized void ensureStarted() {
        if (!started) {
            started = true;
            Thread t = new Thread(() -> {
                try { startListening(); } catch (Exception e) { logger.error("Server: " + e); }
            });
            t.setDaemon(false);
            t.start();
        }
    }

    private static void startListening() throws Exception {
        ServerSocket httpSock = new ServerSocket(portNum);
        logger.info("HTTP server on port " + portNum);

        if (securePortNum > 0) {
            try {
                KeyStore ks = KeyStore.getInstance("JKS");
                char[] pwd = "secret".toCharArray();
                ks.load(new FileInputStream("keystore.jks"), pwd);
                KeyManagerFactory kmf = KeyManagerFactory.getInstance("SunX509");
                kmf.init(ks, pwd);
                SSLContext ctx = SSLContext.getInstance("TLS");
                ctx.init(kmf.getKeyManagers(), null, null);
                ServerSocket tlsSock = ctx.getServerSocketFactory().createServerSocket(securePortNum);
                logger.info("HTTPS server on port " + securePortNum);
                Thread tls = new Thread(() -> serverLoop(tlsSock));
                tls.setDaemon(false);
                tls.start();
            } catch (Exception e) {
                logger.error("TLS setup failed: " + e);
            }
        }

        serverLoop(httpSock);
    }

    private static void serverLoop(ServerSocket ss) {
        while (true) {
            try {
                Socket sock = ss.accept();
                Thread worker = new Thread(() -> handleConnection(sock));
                worker.start();
            } catch (IOException e) {
                logger.error("Accept failed: " + e);
            }
        }
    }

    private static void handleConnection(Socket socket) {
        try {
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 65536);
            OutputStream out = socket.getOutputStream();

            while (!socket.isClosed()) {
                byte[] headerBytes = readUntilDoubleCRLF(in);
                if (headerBytes == null) break;

                String headerStr = new String(headerBytes, "US-ASCII");
                String[] lines = headerStr.split("\r\n");
                if (lines.length == 0 || lines[0].isEmpty()) break;

                String[] parts = lines[0].split(" ", 3);

                Map<String, String> headers = new LinkedHashMap<>();
                for (int i = 1; i < lines.length; i++) {
                    int colon = lines[i].indexOf(':');
                    if (colon >= 0) {
                        String name = lines[i].substring(0, colon).trim().toLowerCase();
                        String value = lines[i].substring(colon + 1).trim();
                        headers.merge(name, value, (a, b) -> a + ";" + b);
                    }
                }

                if (parts.length < 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
                    sendError(out, 400, "Bad Request"); break;
                }

                String method = parts[0], rawUrl = parts[1], protocol = parts[2];

                if (!headers.containsKey("host")) {
                    sendError(out, 400, "Bad Request"); consumeBody(in, headers); break;
                }
                if (!protocol.equals("HTTP/1.1")) {
                    sendError(out, 505, "HTTP Version Not Supported"); consumeBody(in, headers); break;
                }

                String urlPath = rawUrl;
                String queryString = null;
                int qmark = rawUrl.indexOf('?');
                if (qmark >= 0) { urlPath = rawUrl.substring(0, qmark); queryString = rawUrl.substring(qmark + 1); }

                byte[] body = readBody(in, headers);

                Map<String, String> queryParams = new LinkedHashMap<>();
                if (queryString != null) parseQueryParams(queryString, queryParams);
                String ct = headers.get("content-type");
                if (ct != null && ct.toLowerCase().contains("application/x-www-form-urlencoded") && body.length > 0)
                    parseQueryParams(new String(body, StandardCharsets.UTF_8), queryParams);

                // Parse session ID from Cookie header
                String existingSessionId = parseSessionId(headers.get("cookie"));

                InetSocketAddress remote = (InetSocketAddress) socket.getRemoteSocketAddress();
                ResponseImpl res = new ResponseImpl(out);

                // Look up existing session
                SessionImpl existingSession = null;
                if (existingSessionId != null) {
                    SessionImpl s = sessions.get(existingSessionId);
                    if (s != null) {
                        long now = System.currentTimeMillis();
                        if (now - s.lastAccessed <= (long) s.maxInterval * 1000) {
                            s.lastAccessed = now;
                            existingSession = s;
                        }
                    }
                }

                RequestImpl req = new RequestImpl(method, urlPath, protocol, headers, queryParams,
                        new LinkedHashMap<>(), remote, body, res, existingSession);

                // Find matching route
                RouteEntry matched = null;
                Map<String, String> pathParams = null;
                for (RouteEntry entry : routes) {
                    if (!entry.method.equals(method)) continue;
                    Map<String, String> pp = matchPath(entry.path, urlPath);
                    if (pp != null) { matched = entry; pathParams = pp; break; }
                }

                if (matched != null) {
                    req.setParams(pathParams);
                    Object result;
                    try {
                        result = matched.handler.handle(req, res);
                    } catch (Exception e) {
                        if (!res.writeCommitted) sendError(out, 500, "Internal Server Error");
                        break;
                    }

                    // If session was created, register and prepare Set-Cookie
                    if (req.newSession != null) {
                        sessions.put(req.newSession.id, req.newSession);
                        res.setCookieHeader = "SessionID=" + req.newSession.id;
                    }

                    if (!res.writeCommitted) {
                        byte[] bodyBytes;
                        if (result != null) bodyBytes = result.toString().getBytes(StandardCharsets.UTF_8);
                        else if (res.bodyBytes != null) bodyBytes = res.bodyBytes;
                        else bodyBytes = null;

                        String contentType = res.contentType != null ? res.contentType : "text/html";
                        StringBuilder sb = new StringBuilder();
                        sb.append("HTTP/1.1 ").append(res.statusCode).append(" ").append(res.reasonPhrase).append("\r\n");
                        sb.append("Content-Type: ").append(contentType).append("\r\n");
                        sb.append("Content-Length: ").append(bodyBytes != null ? bodyBytes.length : 0).append("\r\n");
                        sb.append("Server: DistributedSearchEngine\r\n");
                        if (res.setCookieHeader != null)
                            sb.append("Set-Cookie: ").append(res.setCookieHeader).append("\r\n");
                        for (Map.Entry<String, List<String>> e : res.extraHeaders.entrySet())
                            for (String v : e.getValue())
                                sb.append(e.getKey()).append(": ").append(v).append("\r\n");
                        sb.append("\r\n");
                        out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
                        if (bodyBytes != null) out.write(bodyBytes);
                        out.flush();
                    } else {
                        break; // write() was used, connection closes
                    }
                    continue;
                }

                // Static files fallback
                if (staticDir != null && method.equals("GET")) {
                    if (urlPath.contains("..")) { sendError(out, 403, "Forbidden"); continue; }
                    File file = new File(staticDir + urlPath);
                    if (file.exists() && file.canRead()) {
                        long size = file.length();
                        String fileType = getContentType(urlPath);
                        out.write(("HTTP/1.1 200 OK\r\nContent-Type: " + fileType + "\r\nContent-Length: " + size
                                + "\r\nServer: DistributedSearchEngine\r\n\r\n").getBytes("US-ASCII"));
                        FileInputStream fis = new FileInputStream(file);
                        byte[] buf = new byte[65536]; int n;
                        while ((n = fis.read(buf)) != -1) out.write(buf, 0, n);
                        fis.close(); out.flush(); continue;
                    }
                    sendError(out, 404, "Not Found"); continue;
                }

                sendError(out, 404, "Not Found");
            }
        } catch (IOException e) {
            logger.debug("Connection closed: " + e);
        } finally {
            try { socket.close(); } catch (IOException e) {}
        }
    }

    private static String parseSessionId(String cookieHeader) {
        if (cookieHeader == null) return null;
        for (String part : cookieHeader.split(";")) {
            String[] kv = part.trim().split("=", 2);
            if (kv.length == 2 && kv[0].trim().equals("SessionID"))
                return kv[1].trim();
        }
        return null;
    }

    private static byte[] readUntilDoubleCRLF(BufferedInputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(4096);
        int state = 0, b;
        while ((b = in.read()) != -1) {
            buf.write(b);
            if (b == '\r') state = (state == 0 || state == 2) ? state + 1 : 1;
            else if (b == '\n') {
                if (state == 1) state = 2;
                else if (state == 3) {
                    byte[] data = buf.toByteArray();
                    return Arrays.copyOf(data, data.length - 4);
                } else state = 0;
            } else state = 0;
        }
        return null;
    }

    private static byte[] readBody(BufferedInputStream in, Map<String, String> headers) throws IOException {
        String cl = headers.get("content-length");
        if (cl == null) return new byte[0];
        try {
            int len = Integer.parseInt(cl.trim());
            if (len <= 0) return new byte[0];
            byte[] buf = new byte[len]; int off = 0;
            while (off < len) { int n = in.read(buf, off, len - off); if (n == -1) break; off += n; }
            return Arrays.copyOf(buf, off);
        } catch (NumberFormatException e) { return new byte[0]; }
    }

    private static void consumeBody(BufferedInputStream in, Map<String, String> headers) throws IOException {
        String cl = headers.get("content-length");
        if (cl != null) {
            try {
                int len = Integer.parseInt(cl.trim()); long sk = 0;
                while (sk < len) { long n = in.skip(len - sk); if (n <= 0) { if (in.read() == -1) break; sk++; } else sk += n; }
            } catch (NumberFormatException ignored) {}
        }
    }

    private static void parseQueryParams(String qs, Map<String, String> params) {
        for (String pair : qs.split("&")) {
            if (pair.isEmpty()) continue;
            String[] kv = pair.split("=", 2);
            try {
                String key = URLDecoder.decode(kv[0], "UTF-8");
                String val = kv.length > 1 ? URLDecoder.decode(kv[1], "UTF-8") : "";
                params.merge(key, val, (a, b) -> a + "," + b);
            } catch (Exception ignored) {}
        }
    }

    private static Map<String, String> matchPath(String pattern, String url) {
        // KVSClient appends a trailing slash to delete/rename URLs — strip it
        if (url.length() > 1 && url.endsWith("/")) url = url.substring(0, url.length() - 1);
        String[] pp = pattern.split("/", -1), up = url.split("/", -1);
        if (pp.length != up.length) return null;
        Map<String, String> params = new LinkedHashMap<>();
        for (int i = 0; i < pp.length; i++) {
            if (pp[i].startsWith(":")) params.put(pp[i].substring(1), up[i]);
            else if (!pp[i].equals(up[i])) return null;
        }
        return params;
    }

    private static void sendError(OutputStream out, int code, String msg) throws IOException {
        String body = code + " " + msg;
        byte[] b = body.getBytes("US-ASCII");
        out.write(("HTTP/1.1 " + code + " " + msg + "\r\nContent-Type: text/plain\r\nContent-Length: "
                + b.length + "\r\nServer: DistributedSearchEngine\r\n\r\n" + body).getBytes("US-ASCII"));
        out.flush();
    }

    private static String getContentType(String path) {
        String l = path.toLowerCase();
        if (l.endsWith(".jpg") || l.endsWith(".jpeg")) return "image/jpeg";
        if (l.endsWith(".png")) return "image/png";
        if (l.endsWith(".gif")) return "image/gif";
        if (l.endsWith(".svg")) return "image/svg+xml";
        if (l.endsWith(".txt")) return "text/plain";
        if (l.endsWith(".html") || l.endsWith(".htm")) return "text/html";
        if (l.endsWith(".css")) return "text/css";
        if (l.endsWith(".js")) return "application/javascript";
        if (l.endsWith(".json")) return "application/json";
        if (l.endsWith(".ico")) return "image/x-icon";
        return "application/octet-stream";
    }

    // ---- Inner classes ----

    private static class RouteEntry {
        final String method, path; final Route handler;
        RouteEntry(String m, String p, Route h) { method = m; path = p; handler = h; }
    }

    static class RequestImpl implements Request {
        final String method, urlPath, protocol;
        final Map<String, String> headers, queryParams;
        Map<String, String> params;
        final InetSocketAddress remote;
        final byte[] body;
        final ResponseImpl res;
        final SessionImpl existingSession;
        SessionImpl newSession; // set when session() creates a new session

        RequestImpl(String m, String u, String p, Map<String, String> h, Map<String, String> qp,
                    Map<String, String> pp, InetSocketAddress r, byte[] b, ResponseImpl res, SessionImpl es) {
            method = m; urlPath = u; protocol = p; headers = h; queryParams = qp;
            params = pp; remote = r; body = b; this.res = res; existingSession = es;
        }

        public String requestMethod() { return method; }
        public String url() { return urlPath; }
        public String protocol() { return protocol; }
        public String ip() { return remote.getAddress().getHostAddress(); }
        public int port() { return remote.getPort(); }
        public Set<String> headers() { return headers.keySet(); }
        public String headers(String name) { return headers.get(name.toLowerCase()); }
        public String contentType() { return headers.get("content-type"); }
        public String body() { return new String(body, StandardCharsets.UTF_8); }
        public byte[] bodyAsBytes() { return body; }
        public int contentLength() { return body.length; }
        public Set<String> queryParams() { return queryParams.keySet(); }
        public String queryParams(String p) { return queryParams.get(p); }
        public Map<String, String> params() { return params; }
        public String params(String p) { return params.get(p); }
        public void setParams(Map<String, String> pp) { params = pp; }

        public Session session() {
            if (existingSession != null) return existingSession;
            if (newSession != null) return newSession;
            // Create new session
            newSession = new SessionImpl(generateSessionId());
            return newSession;
        }

        private static String generateSessionId() {
            String chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
            Random rng = new Random();
            StringBuilder sb = new StringBuilder(20);
            for (int i = 0; i < 20; i++) sb.append(chars.charAt(rng.nextInt(chars.length())));
            return sb.toString();
        }
    }

    static class SessionImpl implements Session {
        final String id;
        final long created;
        volatile long lastAccessed;
        volatile int maxInterval = 300;
        private final Map<String, Object> attrs = new java.util.concurrent.ConcurrentHashMap<>();

        SessionImpl(String id) {
            this.id = id;
            created = System.currentTimeMillis();
            lastAccessed = created;
        }

        public String id() { return id; }
        public long creationTime() { return created; }
        public long lastAccessedTime() { return lastAccessed; }
        public void maxActiveInterval(int s) { maxInterval = s; }
        public void invalidate() { sessions.remove(id); }
        public Object attribute(String name) { return attrs.get(name); }
        public void attribute(String name, Object value) { attrs.put(name, value); }
    }

    static class ResponseImpl implements Response {
        private final OutputStream out;
        int statusCode = 200;
        String reasonPhrase = "OK";
        String contentType = null;
        byte[] bodyBytes = null;
        boolean writeCommitted = false;
        String setCookieHeader = null;
        final Map<String, List<String>> extraHeaders = new LinkedHashMap<>();

        ResponseImpl(OutputStream out) { this.out = out; }

        public void body(String body) { if (!writeCommitted) bodyBytes = body.getBytes(StandardCharsets.UTF_8); }
        public void bodyAsBytes(byte[] b) { if (!writeCommitted) bodyBytes = b; }
        public void header(String name, String value) {
            if (!writeCommitted) extraHeaders.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
        }
        public void type(String ct) { if (!writeCommitted) contentType = ct; }
        public void status(int code, String phrase) {
            if (!writeCommitted) { statusCode = code; reasonPhrase = phrase; }
        }
        public void write(byte[] b) throws Exception {
            if (!writeCommitted) {
                writeCommitted = true;
                String ct = contentType != null ? contentType : "text/html";
                StringBuilder sb = new StringBuilder();
                sb.append("HTTP/1.1 ").append(statusCode).append(" ").append(reasonPhrase).append("\r\n");
                sb.append("Content-Type: ").append(ct).append("\r\n");
                sb.append("Server: DistributedSearchEngine\r\n");
                sb.append("Connection: close\r\n");
                if (setCookieHeader != null)
                    sb.append("Set-Cookie: ").append(setCookieHeader).append("\r\n");
                for (Map.Entry<String, List<String>> e : extraHeaders.entrySet())
                    for (String v : e.getValue())
                        sb.append(e.getKey()).append(": ").append(v).append("\r\n");
                sb.append("\r\n");
                out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            }
            out.write(b); out.flush();
        }
        public void redirect(String url, int code) {}
        public void halt(int code, String phrase) {}
    }
}
