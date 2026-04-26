package engine.search;

import java.util.*;
import java.io.*;
import java.util.concurrent.*;
import java.util.regex.*;
import engine.webserver.Server;
import engine.kvs.*;
import engine.external.PorterStemmer;
import engine.tools.Hasher;

public class SearchServer {
    private static final int PAGE_SIZE = 10;

    private static final boolean USE_BM25 = !"tfidf".equalsIgnoreCase(System.getProperty("SCORING", "bm25"));
    private static final double BM25_K1 = 1.2;

    private static volatile String cachedIndex;
    private static ExecutorService fetchPool;
    private static volatile List<String> indexedTerms = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: SearchServer <port> <kvsCoordinator>");
            System.exit(1);
        }
        int port = Integer.parseInt(args[0]);
        String kvsAddr = args[1];

        fetchPool = Executors.newFixedThreadPool(12);

        System.out.print("Loading page ranks... ");
        Map<String, Double> ranks = loadRanks(kvsAddr);
        System.out.println(ranks.size() + " entries loaded.");

        System.out.print("Loading index terms... ");
        indexedTerms = loadIndexTerms(kvsAddr);
        System.out.println(indexedTerms.size() + " terms loaded.");

        Server.port(port);
        Server.staticFiles.location("public");

        Server.get("/", (req, res) -> {
            res.type("text/html");
            if (cachedIndex == null) cachedIndex = readFile("public/index.html");
            return cachedIndex;
        });

        Server.get("/autocomplete", (req, res) -> {
            String q = req.queryParams("q");
            res.type("application/json");
            if (q == null || q.trim().length() < 2) return "[]";
            String prefix = stemWord(q.trim().toLowerCase());
            List<String> hits = new ArrayList<>();
            for (String term : indexedTerms) {
                if (term.startsWith(prefix)) hits.add(term);
                if (hits.size() >= 8) break;
            }
            StringBuilder json = new StringBuilder("[");
            for (int i = 0; i < hits.size(); i++) {
                if (i > 0) json.append(",");
                json.append("\"").append(hits.get(i)).append("\"");
            }
            return json.append("]").toString();
        });

        Server.get("/search", (req, res) -> {
            String query = req.queryParams("query");
            if (query == null || query.trim().isEmpty()) {
                res.redirect("/", 302);
                return null;
            }
            int page = 1;
            try { page = Math.max(1, Integer.parseInt(req.queryParams("page"))); }
            catch (Exception ignored) {}

            long t0 = System.currentTimeMillis();
            KVSClient kvs = new KVSClient(kvsAddr);

            // Stem each query word to match the stemmed index
            String[] rawWords = query.trim().toLowerCase().split("\\s+");
            String[] words = new String[rawWords.length];
            for (int i = 0; i < rawWords.length; i++)
                words[i] = stemWord(rawWords[i]);

            Map<String, Double> scores = new LinkedHashMap<>();
            Map<String, Integer> termCoverage = new HashMap<>();
            for (String word : words) {
                try {
                    Row indexRow = kvs.getRow("pt-index", word);
                    if (indexRow == null) continue;
                    String urlList = indexRow.get("urls");
                    String idfStr  = indexRow.get("idf");
                    if (urlList == null || urlList.isEmpty()) continue;
                    double idf = idfStr != null ? Double.parseDouble(idfStr) : 1.0;
                    for (String entry : urlList.split(",")) {
                        entry = entry.trim();
                        if (entry.isEmpty()) continue;
                        int colon = entry.lastIndexOf(':');
                        String url = colon > 0 ? entry.substring(0, colon) : entry;
                        int rawTf  = colon > 0 ? Integer.parseInt(entry.substring(colon + 1)) : 1;
                        double normalTf = rawTf / 1_000_000.0;
                        double tf  = USE_BM25
                            ? normalTf * (BM25_K1 + 1.0) / (normalTf + BM25_K1)
                            : normalTf;
                        double rank = ranks.getOrDefault(Hasher.hash(url), 1.0);
                        double logRank = Math.log(1.0 + rank);
                        double urlBoost = url.toLowerCase().contains(word) ? 1.3 : 1.0;
                        scores.merge(url, tf * idf * logRank * urlBoost, Double::sum);
                        termCoverage.merge(url, 1, Integer::sum);
                    }
                } catch (Exception ignored) {}
            }
            // AND semantics: require all query terms to match; fall back to OR if no results
            if (words.length > 1) {
                Map<String, Double> andScores = new LinkedHashMap<>();
                for (Map.Entry<String, Double> e : scores.entrySet()) {
                    if (termCoverage.getOrDefault(e.getKey(), 0) == words.length)
                        andScores.put(e.getKey(), e.getValue());
                }
                if (!andScores.isEmpty()) {
                    scores = andScores;
                } else {
                    // fall back to OR with steep coverage penalty
                    scores.replaceAll((u, s) -> {
                        double coverage = (double) termCoverage.getOrDefault(u, 0) / words.length;
                        return s * Math.pow(coverage, 3);
                    });
                }
            }

            List<Map.Entry<String, Double>> allResults = new ArrayList<>(scores.entrySet());
            allResults.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
            allResults = diversify(allResults);

            // Title-based re-ranking: fetch top-50 titles in parallel, boost/demote by title match
            int reRankN = Math.min(50, allResults.size());
            List<Future<String[]>> topMetaFutures = new ArrayList<>();
            for (int i = 0; i < reRankN; i++) {
                final String url = allResults.get(i).getKey();
                topMetaFutures.add(fetchPool.submit(() -> fetchMeta(new KVSClient(kvsAddr), url)));
            }
            String[][] topMetas = new String[reRankN][];
            for (int i = 0; i < reRankN; i++) {
                try { topMetas[i] = topMetaFutures.get(i).get(2, TimeUnit.SECONDS); }
                catch (Exception e) { topMetas[i] = new String[]{"", ""}; }
            }
            if (words.length > 1) {
                double[] reScores = new double[reRankN];
                for (int i = 0; i < reRankN; i++) {
                    String title = topMetas[i][0].toLowerCase();
                    double score = allResults.get(i).getValue();
                    int titleMatches = 0;
                    for (String w : words) if (title.contains(w)) titleMatches++;
                    if (titleMatches == words.length)  score *= 5.0;
                    else if (titleMatches == 0)        score *= 0.4;
                    reScores[i] = score;
                }
                Integer[] order = new Integer[reRankN];
                for (int i = 0; i < reRankN; i++) order[i] = i;
                Arrays.sort(order, (a, b) -> Double.compare(reScores[b], reScores[a]));
                List<Map.Entry<String, Double>> newTop = new ArrayList<>();
                String[][] newMetas = new String[reRankN][];
                for (int i = 0; i < reRankN; i++) {
                    newTop.add(allResults.get(order[i]));
                    newMetas[i] = topMetas[order[i]];
                }
                for (int i = 0; i < reRankN; i++) {
                    allResults.set(i, newTop.get(i));
                    topMetas[i] = newMetas[i];
                }
            }

            long elapsed = System.currentTimeMillis() - t0;

            int total = allResults.size();
            int totalPages = (int) Math.ceil((double) total / PAGE_SIZE);
            page = Math.min(page, Math.max(1, totalPages));
            int from = (page - 1) * PAGE_SIZE;
            int to   = Math.min(from + PAGE_SIZE, total);

            // Use pre-fetched metas for page 1; fetch on demand for later pages
            List<String[]> metas = new ArrayList<>();
            if (page == 1 && from < reRankN) {
                for (int i = from; i < to; i++) metas.add(topMetas[i]);
            } else {
                List<Future<String[]>> metaFutures = new ArrayList<>();
                for (int i = from; i < to; i++) {
                    final String url = allResults.get(i).getKey();
                    metaFutures.add(fetchPool.submit(() -> fetchMeta(new KVSClient(kvsAddr), url)));
                }
                for (Future<String[]> f : metaFutures) {
                    try { metas.add(f.get()); }
                    catch (Exception e) { metas.add(new String[]{"", ""}); }
                }
            }

            StringBuilder sb = new StringBuilder();
            sb.append("<!DOCTYPE html><html lang='en' data-theme='notebook'><head><meta charset='UTF-8'>");
            sb.append("<meta name='viewport' content='width=device-width,initial-scale=1.0'>");
            sb.append("<title>Search: ").append(escapeHtml(query)).append("</title>");
            sb.append("<link rel='stylesheet' href='/style.css'></head><body>");

            sb.append("<div class='results-header'><h1>Distributed Search Engine</h1>");
            sb.append("<form class='search-bar' action='/search' method='get'>");
            sb.append("<div class='ac-wrap'>");
            sb.append("<input type='text' name='query' value='").append(escapeHtml(query)).append("' autocomplete='off'>");
            sb.append("<div class='ac-dropdown'></div></div>");
            sb.append("<button type='submit'>Search</button></form></div>");
            sb.append(AUTOCOMPLETE_SCRIPT);

            if (total == 0) {
                sb.append("<p class='no-results'>No results found for <b>").append(escapeHtml(query)).append("</b>.");
                String suggestion = spellSuggest(words, indexedTerms);
                if (suggestion != null)
                    sb.append(" Did you mean: <a class='did-you-mean' href='/search?query=")
                      .append(escapeHtml(suggestion)).append("'>").append(escapeHtml(suggestion)).append("</a>?");
                sb.append("</p>");
            } else {
                sb.append("<p class='result-meta'>About <b>").append(total)
                  .append("</b> results (").append(elapsed).append(" ms)</p>");

                List<String> titles = new ArrayList<>();
                for (int i = from; i < to; i++) {
                    String url     = allResults.get(i).getKey();
                    String[] meta  = metas.get(i - from);
                    String title   = meta[0];
                    String snippet = meta[1];
                    if (title.isEmpty()) title = url;
                    titles.add(title);

                    sb.append("<div class='result'>");
                    sb.append("<div class='result-domain'>").append(escapeHtml(formatBreadcrumb(url))).append("</div>");
                    sb.append("<a class='result-title' href='").append(escapeHtml(url))
                      .append("' target='_blank'>").append(escapeHtml(title)).append("</a>");
                    if (!snippet.isEmpty())
                        sb.append("<div class='result-snippet'>").append(escapeHtml(snippet)).append("</div>");
                    sb.append("</div>");
                }

                // Pagination
                sb.append("<div class='pagination'>");
                if (page > 1)
                    sb.append("<a href='/search?query=").append(escapeHtml(query))
                      .append("&page=").append(page - 1).append("'>&#8249; Prev</a>");
                int startP = Math.max(1, page - 4);
                int endP   = Math.min(totalPages, startP + 9);
                for (int p = startP; p <= endP; p++) {
                    if (p == page)
                        sb.append("<span class='page-current'>").append(p).append("</span>");
                    else
                        sb.append("<a href='/search?query=").append(escapeHtml(query))
                          .append("&page=").append(p).append("'>").append(p).append("</a>");
                }
                if (page < totalPages)
                    sb.append("<a href='/search?query=").append(escapeHtml(query))
                      .append("&page=").append(page + 1).append("'>Next &#8250;</a>");
                sb.append("</div>");

                // People also search for
                List<String> related = buildRelated(query, words, titles);
                if (!related.isEmpty()) {
                    sb.append("<div class='also-search'><h3>People also search for</h3><div class='also-grid'>");
                    for (String r : related) {
                        sb.append("<a class='also-item' href='/search?query=")
                          .append(escapeHtml(r.toLowerCase())).append("'>")
                          .append(escapeHtml(r)).append("</a>");
                    }
                    sb.append("</div></div>");
                }
            }
            sb.append("</body></html>");
            res.type("text/html");
            return sb.toString();
        });

        System.out.println("Search server running on port " + port);
        Thread.currentThread().join();
    }

    private static final String AUTOCOMPLETE_SCRIPT =
        "<script>(function(){" +
        "var inp=document.querySelector('.ac-wrap input');" +
        "var dd=document.querySelector('.ac-dropdown');" +
        "if(!inp||!dd)return;" +
        "var sel=-1,items=[];" +
        "function show(terms){dd.innerHTML='';items=[];sel=-1;" +
        "terms.forEach(function(t,i){var d=document.createElement('div');" +
        "d.className='ac-item';d.textContent=t;" +
        "d.addEventListener('mousedown',function(e){e.preventDefault();inp.value=t;dd.style.display='none';inp.form.submit();});" +
        "dd.appendChild(d);items.push(d);});" +
        "dd.style.display=terms.length?'block':'none';}" +
        "inp.addEventListener('input',function(){sel=-1;var q=this.value.trim();" +
        "if(q.length<2){dd.style.display='none';return;}" +
        "fetch('/autocomplete?q='+encodeURIComponent(q)).then(function(r){return r.json();}).then(show).catch(function(){});});" +
        "inp.addEventListener('keydown',function(e){if(!items.length)return;" +
        "if(e.key==='ArrowDown'){e.preventDefault();sel=Math.min(sel+1,items.length-1);items.forEach(function(d,i){d.classList.toggle('ac-sel',i===sel);});if(sel>=0)inp.value=items[sel].textContent;}" +
        "else if(e.key==='ArrowUp'){e.preventDefault();sel=Math.max(sel-1,-1);items.forEach(function(d,i){d.classList.toggle('ac-sel',i===sel);});if(sel>=0)inp.value=items[sel].textContent;}" +
        "else if(e.key==='Enter'&&sel>=0){e.preventDefault();inp.value=items[sel].textContent;dd.style.display='none';inp.form.submit();}" +
        "else if(e.key==='Escape'){dd.style.display='none';}});" +
        "inp.addEventListener('blur',function(){setTimeout(function(){dd.style.display='none';},200);});" +
        "})();</script>";

    private static String stemWord(String word) {
        PorterStemmer ps = new PorterStemmer();
        ps.add(word.toCharArray(), word.length());
        ps.stem();
        String s = ps.toString();
        return s.isEmpty() ? word : s;
    }

    private static String spellSuggest(String[] words, List<String> terms) {
        if (terms.isEmpty()) return null;
        String best = null;
        int bestDist = 3;
        for (String word : words) {
            if (word.length() < 3) continue;
            for (String term : terms) {
                int dist = editDistance(word, term);
                if (dist > 0 && dist < bestDist) { bestDist = dist; best = term; }
            }
        }
        return best;
    }

    private static int editDistance(String a, String b) {
        if (Math.abs(a.length() - b.length()) >= 3) return 99;
        int m = a.length(), n = b.length();
        int[] prev = new int[n + 1], curr = new int[n + 1];
        for (int j = 0; j <= n; j++) prev[j] = j;
        for (int i = 1; i <= m; i++) {
            curr[0] = i;
            for (int j = 1; j <= n; j++)
                curr[j] = a.charAt(i-1) == b.charAt(j-1) ? prev[j-1]
                    : 1 + Math.min(prev[j-1], Math.min(prev[j], curr[j-1]));
            int[] tmp = prev; prev = curr; curr = tmp;
        }
        return prev[n];
    }

    private static List<String> loadIndexTerms(String kvsAddr) {
        List<String> terms = new ArrayList<>();
        try {
            KVSClient kvs = new KVSClient(kvsAddr);
            Iterator<Row> it = kvs.scan("pt-index", null, null);
            while (it.hasNext()) terms.add(it.next().key());
            Collections.sort(terms);
        } catch (Exception e) {
            System.err.println("Warning: could not load index terms: " + e.getMessage());
        }
        return terms;
    }

    private static final Set<String> SKIP = new HashSet<>(Arrays.asList(
        "a","an","the","and","or","but","in","on","at","to","for","of","with","by",
        "from","is","as","it","its","this","that","are","was","be","--","&amp;"
    ));

    private static List<String> buildRelated(String query, String[] words, List<String> titles) {
        Set<String> querySet = new HashSet<>(Arrays.asList(words));
        Map<String, Integer> freq = new LinkedHashMap<>();
        for (String title : titles) {
            String[] toks = title.replaceAll("[^a-zA-Z0-9 ]", " ").trim().split("\\s+");
            for (int i = 0; i < toks.length - 1; i++) {
                String a = toks[i], b = toks[i + 1];
                if (a.length() < 3 || b.length() < 3) continue;
                if (SKIP.contains(a.toLowerCase()) || SKIP.contains(b.toLowerCase())) continue;
                String phrase = a + " " + b;
                if (!phrase.equalsIgnoreCase(query))
                    freq.merge(phrase, 1, Integer::sum);
            }
            for (String tok : toks) {
                if (tok.length() < 4 || SKIP.contains(tok.toLowerCase())) continue;
                if (querySet.contains(tok.toLowerCase())) continue;
                for (String qw : words) {
                    String phrase = capitalize(qw) + " " + tok;
                    if (!phrase.equalsIgnoreCase(query))
                        freq.merge(phrase, 1, Integer::sum);
                }
            }
        }
        List<Map.Entry<String, Integer>> sorted = new ArrayList<>(freq.entrySet());
        sorted.sort((a, b) -> b.getValue() - a.getValue());
        List<String> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Map.Entry<String, Integer> e : sorted) {
            String lower = e.getKey().toLowerCase();
            if (seen.add(lower)) result.add(e.getKey());
            if (result.size() >= 8) break;
        }
        return result;
    }

    private static String capitalize(String s) {
        return s.isEmpty() ? s : Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }

    private static List<Map.Entry<String, Double>> diversify(List<Map.Entry<String, Double>> sorted) {
        Map<String, Integer> domainCount = new HashMap<>();
        List<Map.Entry<String, Double>> out = new ArrayList<>();
        for (Map.Entry<String, Double> e : sorted) {
            String domain = domain(e.getKey());
            int count = domainCount.getOrDefault(domain, 0);
            if (count >= 3) continue;
            domainCount.put(domain, count + 1);
            out.add(e);
        }
        return out;
    }

    private static String domain(String url) {
        return url.replaceFirst("https?://", "").replaceFirst(":\\d+", "").replaceFirst("/.*", "");
    }

    private static String[] fetchMeta(KVSClient kvs, String url) {
        try {
            Row row = kvs.getRow("pt-crawl", Hasher.hash(url));
            if (row == null) return new String[]{ url, "" };
            String page = row.get("page");
            if (page == null) return new String[]{ url, "" };
            String title = extractTag(page, "title");
            if (title.isEmpty()) title = url;
            String snippet = extractMeta(page, "description");
            if (snippet.isEmpty()) snippet = extractMeta(page, "og:description");
            if (snippet.isEmpty()) snippet = extractFirstParagraph(page);
            if (snippet.length() > 200) snippet = snippet.substring(0, 200).trim() + "…";
            return new String[]{ title, snippet };
        } catch (Exception e) {
            return new String[]{ url, "" };
        }
    }

    private static final Pattern META_PATTERN =
        Pattern.compile("(?si)<meta\\b[^>]*name=['\"]([^'\"]+)['\"][^>]*content=['\"]([^'\"]*)['\"]|" +
                        "<meta\\b[^>]*content=['\"]([^'\"]*)['\"][^>]*name=['\"]([^'\"]+)['\"]");
    private static final Pattern P_PATTERN = Pattern.compile("(?si)<p\\b[^>]*>(.*?)</p>");

    private static String extractTag(String html, String tag) {
        Matcher m = Pattern.compile("(?si)<" + tag + "\\b[^>]*>(.*?)</" + tag + ">").matcher(html);
        if (m.find()) return m.group(1).replaceAll("<[^>]*>", "").replaceAll("\\s+", " ").trim();
        return "";
    }

    private static String extractMeta(String html, String name) {
        Matcher m = META_PATTERN.matcher(html);
        while (m.find()) {
            String n = m.group(1) != null ? m.group(1) : m.group(4);
            String v = m.group(2) != null ? m.group(2) : m.group(3);
            if (n != null && n.equalsIgnoreCase(name) && v != null && !v.isEmpty())
                return v.replaceAll("\\s+", " ").trim();
        }
        return "";
    }

    private static String extractFirstParagraph(String html) {
        Matcher m = P_PATTERN.matcher(html);
        while (m.find()) {
            String text = m.group(1).replaceAll("<[^>]*>", "").replaceAll("\\s+", " ").trim();
            if (text.length() > 40) return text;
        }
        return "";
    }

    private static String formatBreadcrumb(String url) {
        try {
            String s = url.replaceFirst("https?://", "").replaceFirst(":\\d+", "");
            String[] parts = s.split("/");
            if (parts.length <= 1) return parts[0];
            StringBuilder bc = new StringBuilder(parts[0]);
            for (int i = 1; i < Math.min(parts.length, 4); i++) {
                String seg = java.net.URLDecoder.decode(parts[i], "UTF-8");
                if (seg.length() > 30) seg = seg.substring(0, 28) + "…";
                if (!seg.isEmpty()) bc.append(" › ").append(seg);
            }
            return bc.toString();
        } catch (Exception e) { return url; }
    }

    private static Map<String, Double> loadRanks(String kvsAddr) {
        Map<String, Double> ranks = new HashMap<>();
        try {
            KVSClient kvs = new KVSClient(kvsAddr);
            Iterator<Row> it = kvs.scan("pt-pageranks", null, null);
            while (it.hasNext()) {
                Row row = it.next();
                String rankStr = row.get("rank");
                if (rankStr != null) {
                    try { ranks.put(row.key(), Double.parseDouble(rankStr)); }
                    catch (NumberFormatException ignored) {}
                }
            }
        } catch (Exception e) {
            System.err.println("Warning: could not load page ranks: " + e.getMessage());
        }
        return ranks;
    }

    private static String readFile(String path) throws IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader r = new BufferedReader(new FileReader(path))) {
            String line;
            while ((line = r.readLine()) != null) sb.append(line).append('\n');
        }
        return sb.toString();
    }

    static String escapeHtml(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }
}
