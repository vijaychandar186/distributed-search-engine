package engine.jobs;

import java.util.*;
import java.util.concurrent.*;
import java.net.*;
import java.io.*;
import engine.flame.*;
import engine.kvs.*;
import engine.tools.Hasher;
import engine.tools.URLParser;

public class Crawler {
    static final String CRAWL_TABLE        = "pt-crawl";
    static final String HOSTS_TABLE        = "pt-hosts";
    static final String FRONTIER_TABLE     = "pt-frontier";
    static final String FRONTIER_NEXT_TABLE = "pt-frontier-next";
    static final String USER_AGENT         = "engine-crawler";
    static final int    MAX_LINKS_PER_PAGE = 20;
    static final int    DIRECT_THREADS     = 32;

    public static void run(FlameContext ctx, String[] args) throws Exception {
        boolean direct = args.length > 0 && args[args.length - 1].equals("direct");
        List<String> seeds = parseSeeds(args, direct ? args.length - 1 : args.length);
        if (seeds.isEmpty()) return;
        if (direct) runDirect(ctx, seeds);
        else        runFlame(ctx, seeds);
    }

    private static List<String> parseSeeds(String[] args, int count) {
        List<String> seeds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String arg = args[i];
            if (arg.startsWith("http://") || arg.startsWith("https://")) {
                String n = normalizeUrl(arg);
                if (n != null) seeds.add(n);
            } else {
                try (BufferedReader br = new BufferedReader(new FileReader(arg))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        line = line.trim();
                        if (line.isEmpty() || line.startsWith("#")) continue;
                        String n = normalizeUrl(line);
                        if (n != null) seeds.add(n);
                    }
                } catch (Exception e) {}
            }
        }
        return seeds;
    }

    // ── In-memory mode: thread pool + in-memory visited set, no per-URL existsRow ──

    private static void runDirect(FlameContext ctx, List<String> seeds) throws Exception {
        KVSClient kvs = ctx.getKVS();

        // Pre-populate visited from existing pt-crawl so resuming works
        Set<String> visited = ConcurrentHashMap.newKeySet();
        Iterator<Row> existing = kvs.scan(CRAWL_TABLE, null, null);
        while (existing.hasNext()) visited.add(existing.next().key());

        // In-memory robots cache: hostPort → robots text (backed by HOSTS_TABLE for persistence)
        Map<String, String> robotsCache = new ConcurrentHashMap<>();

        Queue<String> frontier = new ConcurrentLinkedQueue<>();
        for (String seed : seeds)
            if (visited.add(Hasher.hash(seed))) frontier.add(seed);

        ExecutorService pool = Executors.newFixedThreadPool(DIRECT_THREADS);
        try {
            while (!frontier.isEmpty()) {
                List<String> batch = new ArrayList<>();
                String u;
                while ((u = frontier.poll()) != null && batch.size() < DIRECT_THREADS * 4)
                    batch.add(u);

                Queue<String> newLinks = new ConcurrentLinkedQueue<>();
                List<Callable<Void>> tasks = new ArrayList<>();
                for (String url : batch)
                    tasks.add(() -> { crawlOne(kvs, url, visited, robotsCache, newLinks); return null; });
                pool.invokeAll(tasks);
                frontier.addAll(newLinks);
            }
        } finally {
            pool.shutdown();
        }
    }

    private static void crawlOne(KVSClient kvs, String url, Set<String> visited,
                                  Map<String, String> robotsCache, Queue<String> newLinks) {
        String rowKey = Hasher.hash(url);
        String[] parsed = URLParser.parseURL(url);
        if (parsed[0] == null || (!parsed[0].equals("http") && !parsed[0].equals("https"))) return;

        String protocol = parsed[0], host = parsed[1], portStr = parsed[2];
        String path = parsed[3] != null ? parsed[3] : "/";
        int port = portStr != null ? Integer.parseInt(portStr) : (protocol.equals("https") ? 443 : 80);
        String hostPort = host + ":" + port;

        // Robots: in-memory cache first, then HOSTS_TABLE, then network
        String robots = robotsCache.computeIfAbsent(hostPort, k -> {
            try {
                Row hostRow = kvs.getRow(HOSTS_TABLE, k);
                if (hostRow != null && hostRow.get("robots") != null) return hostRow.get("robots");
                String r = "";
                try {
                    URL u2 = new URL(protocol, host, port, "/robots.txt");
                    HttpURLConnection c = (HttpURLConnection) u2.openConnection();
                    c.setInstanceFollowRedirects(true);
                    c.setRequestMethod("GET");
                    c.setRequestProperty("User-Agent", USER_AGENT);
                    c.setConnectTimeout(2000);
                    c.setReadTimeout(3000);
                    if (c.getResponseCode() == 200) r = new String(c.getInputStream().readAllBytes());
                    c.disconnect();
                } catch (Exception e) {}
                Row hr = new Row(k);
                hr.put("robots", r);
                try { kvs.putRow(HOSTS_TABLE, hr); } catch (Exception e) {}
                return r;
            } catch (Exception e) { return ""; }
        });

        if (!checkRobots(robots, path)) {
            Row blocked = new Row(rowKey);
            blocked.put("url", url);
            blocked.put("responseCode", "robots");
            try { kvs.putRow(CRAWL_TABLE, blocked); } catch (Exception e) {}
            return;
        }

        HttpURLConnection conn = null;
        try {
            URL u = new URL(protocol, host, port, path);
            conn = (HttpURLConnection) u.openConnection();
            conn.setInstanceFollowRedirects(false);
            conn.setRequestMethod("GET");
            conn.setRequestProperty("User-Agent", USER_AGENT);
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(3000);
            int responseCode = conn.getResponseCode();
            Row row = new Row(rowKey);
            row.put("url", url);
            row.put("responseCode", "" + responseCode);
            if (responseCode == 200) {
                String contentType = conn.getContentType();
                if (contentType != null) {
                    int semi = contentType.indexOf(';');
                    if (semi >= 0) contentType = contentType.substring(0, semi).trim();
                    row.put("contentType", contentType);
                }
                InputStream is = conn.getInputStream();
                byte[] bodyBytes = is.readAllBytes();
                is.close();
                row.put("length", "" + bodyBytes.length);
                String body = new String(bodyBytes);
                row.put("page", body);
                kvs.putRow(CRAWL_TABLE, row);
                if (contentType != null && contentType.contains("text/html")) {
                    int added = 0;
                    for (String link : extractLinks(body, url)) {
                        if (added >= MAX_LINKS_PER_PAGE) break;
                        if (visited.add(Hasher.hash(link))) { newLinks.add(link); added++; }
                    }
                }
            } else if (responseCode >= 300 && responseCode < 400) {
                kvs.putRow(CRAWL_TABLE, row);
                String location = conn.getHeaderField("Location");
                if (location != null) {
                    String target = resolveUrl(location, url);
                    if (target != null && visited.add(Hasher.hash(target))) newLinks.add(target);
                }
            } else {
                kvs.putRow(CRAWL_TABLE, row);
            }
        } catch (Exception e) {
            Row failed = new Row(rowKey);
            failed.put("url", url);
            failed.put("responseCode", "error");
            try { kvs.putRow(CRAWL_TABLE, failed); } catch (Exception e2) {}
        } finally {
            if (conn != null) conn.disconnect();
        }
    }

    // ── Distributed mode: Flame BFS frontier rounds ──

    private static void runFlame(FlameContext ctx, List<String> seeds) throws Exception {
        String kvsAddr = ctx.getKVS().getCoordinator();
        KVSClient kvs = new KVSClient(kvsAddr);

        for (String seed : seeds) {
            String key = Hasher.hash(seed);
            try {
                if (!kvs.existsRow(CRAWL_TABLE, key)) {
                    Row r = new Row(key);
                    r.put("url", seed);
                    kvs.putRow(FRONTIER_TABLE, r);
                }
            } catch (Exception e) {}
        }

        while (true) {
            FlameRDD frontier = ctx.fromTable(FRONTIER_TABLE, row -> row.get("url"));
            if (frontier.count() == 0) { frontier.destroy(); break; }
            kvs.delete(FRONTIER_NEXT_TABLE);

            FlameRDD done = frontier.flatMap(new FlameRDD.StringToIterable() {
                private static final long serialVersionUID = 1L;
                private transient KVSClient localKvs;
                private KVSClient kvs() throws IOException {
                    if (localKvs == null) localKvs = new KVSClient(kvsAddr);
                    return localKvs;
                }
                public Iterable<String> op(String url) throws Exception {
                    KVSClient k = kvs();
                    String rowKey = Hasher.hash(url);
                    if (k.existsRow(CRAWL_TABLE, rowKey)) return Collections.emptyList();

                    String[] parsed = URLParser.parseURL(url);
                    if (parsed[0] == null || (!parsed[0].equals("http") && !parsed[0].equals("https")))
                        return Collections.emptyList();

                    String protocol = parsed[0], host = parsed[1], portStr = parsed[2];
                    String path = parsed[3] != null ? parsed[3] : "/";
                    int port = portStr != null ? Integer.parseInt(portStr) : (protocol.equals("https") ? 443 : 80);
                    String hostPort = host + ":" + port;

                    if (!isAllowedByRobots(k, protocol, host, port, hostPort, path)) {
                        try {
                            Row blocked = new Row(rowKey);
                            blocked.put("url", url);
                            blocked.put("responseCode", "robots");
                            k.putRow(CRAWL_TABLE, blocked);
                        } catch (Exception e) {}
                        return Collections.emptyList();
                    }

                    HttpURLConnection conn = null;
                    try {
                        URL u = new URL(protocol, host, port, path);
                        conn = (HttpURLConnection) u.openConnection();
                        conn.setInstanceFollowRedirects(false);
                        conn.setRequestMethod("GET");
                        conn.setRequestProperty("User-Agent", USER_AGENT);
                        conn.setConnectTimeout(2000);
                        conn.setReadTimeout(3000);
                        int responseCode = conn.getResponseCode();
                        Row row = new Row(rowKey);
                        row.put("url", url);
                        row.put("responseCode", "" + responseCode);
                        if (responseCode == 200) {
                            String contentType = conn.getContentType();
                            if (contentType != null) {
                                int semi = contentType.indexOf(';');
                                if (semi >= 0) contentType = contentType.substring(0, semi).trim();
                                row.put("contentType", contentType);
                            }
                            InputStream is = conn.getInputStream();
                            byte[] bodyBytes = is.readAllBytes();
                            is.close();
                            row.put("length", "" + bodyBytes.length);
                            String body = new String(bodyBytes);
                            row.put("page", body);
                            k.putRow(CRAWL_TABLE, row);
                            if (contentType != null && contentType.contains("text/html")) {
                                int added = 0;
                                for (String link : extractLinks(body, url)) {
                                    if (added >= MAX_LINKS_PER_PAGE) break;
                                    String nk = Hasher.hash(link);
                                    if (!k.existsRow(CRAWL_TABLE, nk)) {
                                        Row fr = new Row(nk);
                                        fr.put("url", link);
                                        try { k.putRow(FRONTIER_NEXT_TABLE, fr); } catch (Exception e) {}
                                        added++;
                                    }
                                }
                            }
                        } else if (responseCode >= 300 && responseCode < 400) {
                            k.putRow(CRAWL_TABLE, row);
                            String location = conn.getHeaderField("Location");
                            if (location != null) {
                                String target = resolveUrl(location, url);
                                if (target != null) {
                                    String nk = Hasher.hash(target);
                                    if (!k.existsRow(CRAWL_TABLE, nk)) {
                                        Row fr = new Row(nk);
                                        fr.put("url", target);
                                        try { k.putRow(FRONTIER_NEXT_TABLE, fr); } catch (Exception e) {}
                                    }
                                }
                            }
                        } else {
                            k.putRow(CRAWL_TABLE, row);
                        }
                    } catch (Exception e) {
                        try {
                            Row failed = new Row(rowKey);
                            failed.put("url", url);
                            failed.put("responseCode", "error");
                            k.putRow(CRAWL_TABLE, failed);
                        } catch (Exception e2) {}
                    } finally {
                        if (conn != null) conn.disconnect();
                    }
                    return Collections.emptyList();
                }
            });
            done.count();
            done.destroy();
            frontier.destroy();

            kvs.delete(FRONTIER_TABLE);
            try { kvs.rename(FRONTIER_NEXT_TABLE, FRONTIER_TABLE); } catch (Exception e) {}
        }
    }

    static boolean isAllowedByRobots(KVSClient kvs, String protocol, String host, int port,
                                     String hostPort, String path) {
        try {
            Row hostRow = kvs.getRow(HOSTS_TABLE, hostPort);
            String robots;
            if (hostRow != null && hostRow.get("robots") != null) {
                robots = hostRow.get("robots");
            } else {
                robots = "";
                try {
                    URL u = new URL(protocol, host, port, "/robots.txt");
                    HttpURLConnection conn = (HttpURLConnection) u.openConnection();
                    conn.setInstanceFollowRedirects(true);
                    conn.setRequestMethod("GET");
                    conn.setRequestProperty("User-Agent", USER_AGENT);
                    conn.setConnectTimeout(2000);
                    conn.setReadTimeout(3000);
                    if (conn.getResponseCode() == 200) {
                        robots = new String(conn.getInputStream().readAllBytes());
                    }
                    conn.disconnect();
                } catch (Exception e) {}
                Row hr = new Row(hostPort);
                hr.put("robots", robots);
                kvs.putRow(HOSTS_TABLE, hr);
            }
            return checkRobots(robots, path);
        } catch (Exception e) {
            return true;
        }
    }

    static boolean checkRobots(String robots, String path) {
        if (robots == null || robots.isEmpty()) return true;
        boolean inRelevantSection = false;
        for (String line : robots.split("\\r?\\n")) {
            int comment = line.indexOf('#');
            if (comment >= 0) line = line.substring(0, comment);
            line = line.trim();
            if (line.isEmpty()) { inRelevantSection = false; continue; }
            if (line.toLowerCase().startsWith("user-agent:")) {
                String ua = line.substring(11).trim();
                inRelevantSection = ua.equals("*") || ua.equalsIgnoreCase(USER_AGENT);
            } else if (inRelevantSection && line.toLowerCase().startsWith("disallow:")) {
                String dis = line.substring(9).trim();
                if (!dis.isEmpty() && path.startsWith(dis)) return false;
            }
        }
        return true;
    }

    static String normalizeUrl(String url) {
        if (url == null) return null;
        int frag = url.indexOf('#');
        if (frag >= 0) url = url.substring(0, frag);
        url = url.trim();
        if (url.isEmpty()) return null;
        String[] parsed = URLParser.parseURL(url);
        if (parsed[0] == null) return null;
        String protocol = parsed[0].toLowerCase();
        if (!protocol.equals("http") && !protocol.equals("https")) return null;
        String host = parsed[1].toLowerCase();
        int port = parsed[2] != null ? Integer.parseInt(parsed[2]) : (protocol.equals("https") ? 443 : 80);
        String path = parsed[3] != null ? parsed[3] : "/";
        return protocol + "://" + host + ":" + port + path;
    }

    static String resolveUrl(String href, String base) {
        if (href == null) return null;
        int frag = href.indexOf('#');
        if (frag >= 0) href = href.substring(0, frag);
        href = href.trim();
        if (href.isEmpty()) return null;
        if (href.startsWith("http://") || href.startsWith("https://")) return normalizeUrl(href);
        String[] parsedBase = URLParser.parseURL(base);
        if (parsedBase[0] == null) return null;
        String protocol = parsedBase[0].toLowerCase(), host = parsedBase[1].toLowerCase();
        int port = parsedBase[2] != null ? Integer.parseInt(parsedBase[2]) : (protocol.equals("https") ? 443 : 80);
        String basePath = parsedBase[3] != null ? parsedBase[3] : "/";
        String fullUrl;
        if (href.startsWith("//")) fullUrl = protocol + ":" + href;
        else if (href.startsWith("/")) fullUrl = protocol + "://" + host + ":" + port + href;
        else {
            String dir = basePath.contains("/") ? basePath.substring(0, basePath.lastIndexOf('/') + 1) : "/";
            fullUrl = protocol + "://" + host + ":" + port + dir + href;
        }
        return normalizeUrl(fullUrl);
    }

    static List<String> extractLinks(String html, String baseUrl) {
        List<String> links = new ArrayList<>();
        String[] parsedBase = URLParser.parseURL(baseUrl);
        if (parsedBase[0] == null) return links;
        String lower = html.toLowerCase();
        int pos = 0;
        while (true) {
            int tagStart = lower.indexOf("<a ", pos);
            if (tagStart < 0) break;
            int tagEnd = lower.indexOf(">", tagStart);
            if (tagEnd < 0) break;
            String tag = html.substring(tagStart, tagEnd + 1);
            String tagLower = tag.toLowerCase();
            int hrefIdx = tagLower.indexOf("href");
            if (hrefIdx >= 0) {
                int eq = tagLower.indexOf('=', hrefIdx);
                if (eq >= 0) {
                    int valStart = eq + 1;
                    while (valStart < tag.length() && tag.charAt(valStart) == ' ') valStart++;
                    if (valStart < tag.length()) {
                        char q = tag.charAt(valStart);
                        if (q == '"' || q == '\'') {
                            int valEnd = tag.indexOf(q, valStart + 1);
                            if (valEnd >= 0) {
                                String href = tag.substring(valStart + 1, valEnd).trim();
                                String resolved = resolveUrl(href, baseUrl);
                                if (resolved != null) links.add(resolved);
                            }
                        }
                    }
                }
            }
            pos = tagStart + 1;
        }
        return links;
    }
}
