package engine.jobs;

import java.util.*;
import engine.flame.*;
import engine.kvs.*;
import engine.tools.Hasher;
import engine.tools.URLParser;

public class PageRank {
    public static void run(FlameContext ctx, String[] args) throws Exception {
        boolean direct = args.length > 0 && args[args.length - 1].equals("direct");
        int nArgs = direct ? args.length - 1 : args.length;
        double threshold = nArgs > 0 ? Double.parseDouble(args[0]) : 0.001;
        int raw = nArgs > 1 ? Integer.parseInt(args[1]) : 0;
        int maxLinks = (raw <= 0) ? Integer.MAX_VALUE : raw;
        if (direct) runDirect(ctx, threshold, maxLinks);
        else        runFlame(ctx, threshold, maxLinks);
    }

    // ── In-memory mode: single KVS scan, pure Java HashMap, fastest for <500k pages ──

    private static void runDirect(FlameContext ctx, double threshold, int maxLinks) throws Exception {
        KVSClient kvs = ctx.getKVS();

        Map<String, List<String>> linksMap = new HashMap<>();
        Iterator<Row> it = kvs.scan("pt-crawl", null, null);
        while (it.hasNext()) {
            Row row = it.next();
            String url  = row.get("url");
            String page = row.get("page");
            if (url == null) continue;
            String srcHash = Hasher.hash(url);
            List<String> outs = new ArrayList<>();
            if (page != null) {
                int count = 0;
                for (String link : extractLinks(page, url)) {
                    if (count++ >= maxLinks) break;
                    outs.add(Hasher.hash(link));
                }
            }
            linksMap.put(srcHash, outs);
        }

        Map<String, Double> ranks = new HashMap<>();
        for (String h : linksMap.keySet()) ranks.put(h, 1.0);

        double maxChange;
        do {
            Map<String, Double> contrib = new HashMap<>();
            for (String h : linksMap.keySet()) contrib.put(h, 0.0);
            for (Map.Entry<String, List<String>> e : linksMap.entrySet()) {
                List<String> outs = e.getValue();
                if (outs.isEmpty()) continue;
                double share = ranks.getOrDefault(e.getKey(), 1.0) / outs.size();
                for (String dst : outs) contrib.merge(dst, share, Double::sum);
            }
            maxChange = 0;
            for (String h : linksMap.keySet()) {
                double nr = 0.15 + 0.85 * contrib.getOrDefault(h, 0.0);
                maxChange = Math.max(maxChange, Math.abs(nr - ranks.getOrDefault(h, 1.0)));
                ranks.put(h, nr);
            }
        } while (maxChange > threshold);

        for (Map.Entry<String, Double> e : ranks.entrySet()) {
            Row r = new Row(e.getKey());
            r.put("rank", String.valueOf(e.getValue()));
            kvs.putRow("pt-pageranks", r);
        }
    }

    // ── Distributed mode: Flame link extraction → pt-links → in-memory convergence ──

    private static void runFlame(FlameContext ctx, double threshold, int maxLinks) throws Exception {
        KVSClient kvs = ctx.getKVS();
        final String kvsAddr = kvs.getCoordinator();
        final int maxLinksF = maxLinks;

        // Phase 1: extract link graph in parallel via Flame → pt-links (srcHash → csv dstHashes)
        FlamePairRDD linkPairs = ctx.fromTable("pt-crawl", new FlameContext.RowToString() {
            private static final long serialVersionUID = 1L;
            public String op(Row row) {
                String url  = row.get("url");
                String page = row.get("page");
                if (url == null) return null;
                String srcHash = Hasher.hash(url);
                StringBuilder sb = new StringBuilder(srcHash);
                if (page != null) {
                    int count = 0;
                    for (String link : PageRank.extractLinks(page, url)) {
                        if (count++ >= maxLinksF) break;
                        sb.append('\t').append(Hasher.hash(link));
                    }
                }
                return sb.toString();
            }
        }).flatMapToPair(new FlameRDD.StringToPairIterable() {
            private static final long serialVersionUID = 1L;
            public Iterable<FlamePair> op(String entry) {
                if (entry == null || entry.isEmpty()) return Collections.emptyList();
                int tab = entry.indexOf('\t');
                String src = tab < 0 ? entry : entry.substring(0, tab);
                if (tab < 0) return Collections.singletonList(new FlamePair(src, ""));
                List<FlamePair> pairs = new ArrayList<>();
                for (String dst : entry.substring(tab + 1).split("\t"))
                    if (!dst.isEmpty()) pairs.add(new FlamePair(src, dst));
                return pairs;
            }
        });

        FlamePairRDD linksByKey = linkPairs.foldByKey("", (a, b) -> {
            if (a.isEmpty()) return b;
            if (b.isEmpty()) return a;
            return a + "," + b;
        });
        linkPairs.destroy();

        linksByKey.flatMap(new FlamePairRDD.PairToStringIterable() {
            private static final long serialVersionUID = 1L;
            private transient KVSClient localKvs;
            private KVSClient kvs() throws Exception {
                if (localKvs == null) localKvs = new KVSClient(kvsAddr);
                return localKvs;
            }
            public Iterable<String> op(FlamePair pair) throws Exception {
                kvs().put("pt-links", pair._1(), "dsts", pair._2());
                return Collections.emptyList();
            }
        }).count();
        linksByKey.destroy();

        // Phase 2: load pt-links and run iterative convergence in memory
        Map<String, List<String>> linksMap = new HashMap<>();
        Iterator<Row> it = kvs.scan("pt-links", null, null);
        while (it.hasNext()) {
            Row row = it.next();
            String dsts = row.get("dsts");
            List<String> outs = new ArrayList<>();
            if (dsts != null && !dsts.isEmpty())
                for (String d : dsts.split(",")) if (!d.isEmpty()) outs.add(d);
            linksMap.put(row.key(), outs);
        }

        Map<String, Double> ranks = new HashMap<>();
        for (String h : linksMap.keySet()) ranks.put(h, 1.0);

        double maxChange;
        do {
            Map<String, Double> contrib = new HashMap<>();
            for (String h : linksMap.keySet()) contrib.put(h, 0.0);
            for (Map.Entry<String, List<String>> e : linksMap.entrySet()) {
                List<String> outs = e.getValue();
                if (outs.isEmpty()) continue;
                double share = ranks.getOrDefault(e.getKey(), 1.0) / outs.size();
                for (String dst : outs) contrib.merge(dst, share, Double::sum);
            }
            maxChange = 0;
            for (String h : linksMap.keySet()) {
                double nr = 0.15 + 0.85 * contrib.getOrDefault(h, 0.0);
                maxChange = Math.max(maxChange, Math.abs(nr - ranks.getOrDefault(h, 1.0)));
                ranks.put(h, nr);
            }
        } while (maxChange > threshold);

        // Phase 3: write final ranks to pt-pageranks
        for (Map.Entry<String, Double> e : ranks.entrySet()) {
            Row r = new Row(e.getKey());
            r.put("rank", String.valueOf(e.getValue()));
            kvs.putRow("pt-pageranks", r);
        }
    }

    static List<String> extractLinks(String html, String baseUrl) {
        List<String> links = new ArrayList<>();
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

    static String resolveUrl(String href, String base) {
        if (href == null || href.isEmpty()) return null;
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
}
