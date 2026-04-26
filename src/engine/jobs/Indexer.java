package engine.jobs;

import java.util.*;
import java.util.regex.*;
import engine.flame.*;
import engine.kvs.*;
import engine.external.PorterStemmer;

public class Indexer {
    private static final Set<String> STOP_WORDS = new HashSet<>(Arrays.asList(
        "a","an","the","and","or","but","in","on","at","to","for","of","with",
        "by","from","as","is","was","are","were","be","been","being","have",
        "has","had","do","does","did","will","would","could","should","may",
        "might","shall","can","not","no","nor","so","yet","both","either",
        "neither","each","few","more","most","other","some","such","than",
        "too","very","just","this","that","these","those","it","its","we",
        "our","you","your","he","his","she","her","they","their","i","my",
        "what","which","who","whom","when","where","why","how","all","any",
        "if","into","up","out","about","over","after","before","between"
    ));

    private static final Pattern SCRIPT = Pattern.compile("(?si)<script[^>]*>.*?</script>");
    private static final Pattern STYLE  = Pattern.compile("(?si)<style[^>]*>.*?</style>");
    private static final Pattern TAG    = Pattern.compile("<[^>]*>");
    private static final Pattern ALPHA  = Pattern.compile("[^a-zA-Z]+");

    public static void run(FlameContext ctx, String[] args) throws Exception {
        boolean direct = args.length > 0 && args[args.length - 1].equals("direct");
        if (direct) runDirect(ctx);
        else        runFlame(ctx);
    }

    // ── In-memory mode: single KVS scan, pure Java HashMap, fastest for <500k pages ──

    private static void runDirect(FlameContext ctx) throws Exception {
        KVSClient kvs = ctx.getKVS();
        int N = Math.max(1, kvs.count("pt-crawl"));
        Map<String, Map<String, Integer>> index = new HashMap<>();

        Iterator<Row> it = kvs.scan("pt-crawl", null, null);
        while (it.hasNext()) {
            Row row = it.next();
            String url  = row.get("url");
            String page = row.get("page");
            if (url == null || page == null) continue;

            String text = SCRIPT.matcher(page).replaceAll(" ");
            text = STYLE.matcher(text).replaceAll(" ");
            text = TAG.matcher(text).replaceAll(" ");

            Map<String, Integer> counts = new HashMap<>();
            int docLen = 0;
            for (String token : ALPHA.split(text)) {
                if (token.isEmpty() || token.length() > 40) continue;
                String word = token.toLowerCase();
                if (STOP_WORDS.contains(word)) continue;
                PorterStemmer ps = new PorterStemmer();
                ps.add(word.toCharArray(), word.length());
                ps.stem();
                String stem = ps.toString();
                if (stem.isEmpty()) continue;
                counts.merge(stem, 1, Integer::sum);
                docLen++;
            }
            if (docLen == 0) continue;

            for (Map.Entry<String, Integer> e : counts.entrySet()) {
                int tf = (int) Math.round((double) e.getValue() / docLen * 1_000_000);
                index.computeIfAbsent(e.getKey(), k -> new HashMap<>()).put(url, tf);
            }
        }

        for (Map.Entry<String, Map<String, Integer>> e : index.entrySet()) {
            String stem = e.getKey();
            Map<String, Integer> urlMap = e.getValue();
            int df = urlMap.size();
            double idf = Math.log((double) N / df);
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Integer> ue : urlMap.entrySet()) {
                if (sb.length() > 0) sb.append(',');
                sb.append(ue.getKey()).append(':').append(ue.getValue());
            }
            Row r = new Row(stem);
            r.put("urls", sb.toString());
            r.put("idf",  String.valueOf(idf));
            kvs.putRow("pt-index", r);
        }
    }

    // ── Distributed mode: Flame flatMapToPair → foldByKey → write pt-index ──

    private static void runFlame(FlameContext ctx) throws Exception {
        final String kvsAddr = ctx.getKVS().getCoordinator();
        final int N = Math.max(1, ctx.getKVS().count("pt-crawl"));

        FlamePairRDD termDocs = ctx.fromTable("pt-crawl", new FlameContext.RowToString() {
            private static final long serialVersionUID = 1L;
            public String op(Row row) {
                String url  = row.get("url");
                String page = row.get("page");
                if (url == null || page == null) return null;

                String text = SCRIPT.matcher(page).replaceAll(" ");
                text = STYLE.matcher(text).replaceAll(" ");
                text = TAG.matcher(text).replaceAll(" ");

                Map<String, Integer> counts = new HashMap<>();
                int docLen = 0;
                for (String token : ALPHA.split(text)) {
                    if (token.isEmpty() || token.length() > 40) continue;
                    String word = token.toLowerCase();
                    if (STOP_WORDS.contains(word)) continue;
                    PorterStemmer ps = new PorterStemmer();
                    ps.add(word.toCharArray(), word.length());
                    ps.stem();
                    String stem = ps.toString();
                    if (stem.isEmpty()) continue;
                    counts.merge(stem, 1, Integer::sum);
                    docLen++;
                }
                if (docLen == 0) return null;

                StringBuilder sb = new StringBuilder(url);
                for (Map.Entry<String, Integer> e : counts.entrySet()) {
                    int tf = (int) Math.round((double) e.getValue() / docLen * 1_000_000);
                    sb.append('\t').append(e.getKey()).append(':').append(tf);
                }
                return sb.toString();
            }
        }).flatMapToPair(new FlameRDD.StringToPairIterable() {
            private static final long serialVersionUID = 1L;
            public Iterable<FlamePair> op(String entry) throws Exception {
                if (entry == null || entry.isEmpty()) return Collections.emptyList();
                int tab = entry.indexOf('\t');
                if (tab < 0) return Collections.emptyList();
                String url = entry.substring(0, tab);
                List<FlamePair> pairs = new ArrayList<>();
                for (String kv : entry.substring(tab + 1).split("\t")) {
                    int colon = kv.lastIndexOf(':');
                    if (colon > 0)
                        pairs.add(new FlamePair(kv.substring(0, colon), url + ":" + kv.substring(colon + 1)));
                }
                return pairs;
            }
        });

        FlamePairRDD index = termDocs.foldByKey("", (a, b) -> a.isEmpty() ? b : a + "," + b);
        termDocs.destroy();

        index.flatMap(new FlamePairRDD.PairToStringIterable() {
            private static final long serialVersionUID = 1L;
            private transient KVSClient localKvs;
            private KVSClient kvs() throws Exception {
                if (localKvs == null) localKvs = new KVSClient(kvsAddr);
                return localKvs;
            }
            public Iterable<String> op(FlamePair pair) throws Exception {
                String stem    = pair._1();
                String urlList = pair._2();
                if (urlList == null || urlList.isEmpty()) return Collections.emptyList();
                int df = urlList.split(",").length;
                double idf = Math.log((double) N / df);
                Row row = new Row(stem);
                row.put("urls", urlList);
                row.put("idf",  String.valueOf(idf));
                kvs().putRow("pt-index", row);
                return Collections.emptyList();
            }
        }).count();
        index.destroy();
    }
}
