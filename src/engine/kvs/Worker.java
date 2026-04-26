package engine.kvs;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import engine.tools.KeyEncoder;
import engine.tools.Logger;
import engine.webserver.Server;

public class Worker extends engine.generic.Worker {
    private static final Logger logger = Logger.getLogger(Worker.class);
    private static final Random RAND = new Random();

    // In-memory tables (non-persistent): tableName -> (rowKey -> Row)
    private static final ConcurrentHashMap<String, ConcurrentHashMap<String, Row>> memTables = new ConcurrentHashMap<>();
    private static final Set<String> initializedDirs = ConcurrentHashMap.newKeySet();
    private static String storageDir;

    // ---- Table helpers ----

    private static boolean isPersistent(String name) { return name.startsWith("pt-"); }

    private static ConcurrentHashMap<String, Row> getMemTable(String name) {
        return memTables.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
    }

    public static void putRow(String tableName, Row row) throws IOException {
        if (isPersistent(tableName)) {
            writeToDisk(tableName, row);
        } else {
            getMemTable(tableName).put(row.key(), row);
        }
    }

    public static Row getRow(String tableName, String rowKey) throws IOException {
        if (isPersistent(tableName)) {
            return readFromDisk(tableName, rowKey);
        }
        ConcurrentHashMap<String, Row> t = memTables.get(tableName);
        return t == null ? null : t.get(rowKey);
    }

    private static File tableDir(String tableName) {
        return new File(storageDir, tableName);
    }

    private static File rowFile(String tableName, String rowKey) {
        return new File(tableDir(tableName), KeyEncoder.encode(rowKey));
    }

    private static void writeToDisk(String tableName, Row row) throws IOException {
        if (initializedDirs.add(tableName)) tableDir(tableName).mkdirs();
        File f = rowFile(tableName, row.key());
        try (FileOutputStream fos = new FileOutputStream(f)) {
            fos.write(row.toByteArray());
        }
    }

    private static Row readFromDisk(String tableName, String rowKey) throws IOException {
        File f = rowFile(tableName, rowKey);
        if (!f.exists()) return null;
        try (FileInputStream fis = new FileInputStream(f)) {
            return Row.readFrom(fis);
        } catch (Exception e) {
            logger.error("Failed to read row: " + e);
            return null;
        }
    }

    // List all known table names (both in-memory and persistent on disk)
    private static Set<String> allTableNames() {
        Set<String> names = new TreeSet<>(memTables.keySet());
        File dir = new File(storageDir);
        File[] subdirs = dir.listFiles(File::isDirectory);
        if (subdirs != null) for (File d : subdirs) names.add(d.getName());
        return names;
    }

    // Count rows in a table
    private static int countRows(String tableName) {
        if (isPersistent(tableName)) {
            File dir = tableDir(tableName);
            String[] files = dir.list((d, n) -> !n.equals("id"));
            return files == null ? 0 : files.length;
        }
        ConcurrentHashMap<String, Row> t = memTables.get(tableName);
        return t == null ? 0 : t.size();
    }

    // Stream all rows in sorted order (optionally filtered by startRow / endRowExclusive)
    private static void streamRows(String tableName, String startRow, String endRow, OutputStream out) throws IOException {
        if (isPersistent(tableName)) {
            File dir = tableDir(tableName);
            File[] files = dir.listFiles();
            if (files == null) return;
            // Sort by decoded key
            List<File> sortedFiles = new ArrayList<>(Arrays.asList(files));
            sortedFiles.sort(Comparator.comparing(f -> KeyEncoder.decode(f.getName())));
            for (File f : sortedFiles) {
                String key = KeyEncoder.decode(f.getName());
                if (startRow != null && key.compareTo(startRow) < 0) continue;
                if (endRow != null && key.compareTo(endRow) >= 0) continue;
                try (FileInputStream fis = new FileInputStream(f)) {
                    Row r = Row.readFrom(fis);
                    if (r != null) { out.write(r.toByteArray()); out.write('\n'); }
                } catch (Exception e) { logger.error("Error reading " + f + ": " + e); }
            }
        } else {
            ConcurrentHashMap<String, Row> t = memTables.get(tableName);
            if (t == null) return;
            List<String> keys = new ArrayList<>(t.keySet());
            Collections.sort(keys);
            for (String key : keys) {
                if (startRow != null && key.compareTo(startRow) < 0) continue;
                if (endRow != null && key.compareTo(endRow) >= 0) continue;
                Row r = t.get(key);
                if (r != null) { out.write(r.toByteArray()); out.write('\n'); }
            }
        }
        out.write('\n'); // final LF to signal end
    }

    // ---- Main ----

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.out.println("Usage: Worker <port> <storageDir> <coordinatorAddr>");
            System.exit(1);
        }
        int port = Integer.parseInt(args[0]);
        storageDir = args[1];
        String coordinatorAddr = args[2];

        File dir = new File(storageDir);
        dir.mkdirs();

        // Read or generate worker ID
        File idFile = new File(storageDir, "id");
        String id;
        if (idFile.exists()) {
            id = new Scanner(idFile).nextLine().trim();
        } else {
            id = randomId();
            try (PrintWriter pw = new PrintWriter(idFile)) { pw.print(id); }
        }

        Server.port(port);

        // PUT /data/<T>/<R>/<C>
        Server.put("/data/:table/:row/:col", (req, res) -> {
            String table = req.params("table");
            String rowKey = req.params("row");
            String col = req.params("col");
            byte[] value = req.bodyAsBytes();
            if (isPersistent(table)) {
                Row r = readFromDisk(table, rowKey);
                if (r == null) r = new Row(rowKey);
                r.put(col, value);
                writeToDisk(table, r);
            } else {
                Row r = getMemTable(table).computeIfAbsent(rowKey, Row::new);
                r.put(col, value);
            }
            return "OK";
        });

        // GET /data/<T>/<R>/<C>
        Server.get("/data/:table/:row/:col", (req, res) -> {
            String table = req.params("table");
            String rowKey = req.params("row");
            String col = req.params("col");
            Row r = getRow(table, rowKey);
            if (r == null) { res.status(404, "Not Found"); return "Not Found"; }
            byte[] value = r.getBytes(col);
            if (value == null) { res.status(404, "Not Found"); return "Not Found"; }
            res.bodyAsBytes(value);
            res.type("application/octet-stream");
            return null;
        });

        // GET /data/<T>/<R> - whole-row read
        Server.get("/data/:table/:row", (req, res) -> {
            String table = req.params("table");
            String rowKey = req.params("row");
            Row r = getRow(table, rowKey);
            if (r == null) { res.status(404, "Not Found"); return "Not Found"; }
            res.bodyAsBytes(r.toByteArray());
            res.type("application/octet-stream");
            return null;
        });

        // GET /data/<T> - streaming read
        Server.get("/data/:table", (req, res) -> {
            String table = req.params("table");
            boolean exists = isPersistent(table) ? tableDir(table).exists() : memTables.containsKey(table);
            if (!exists) { res.status(404, "Not Found"); return "Not Found"; }
            String startRow = req.queryParams("startRow");
            String endRow = req.queryParams("endRowExclusive");
            res.type("text/plain");
            // Use write() for streaming
            streamRows(table, startRow, endRow, new OutputStream() {
                public void write(int b) throws IOException { write(new byte[]{(byte)b}); }
                public void write(byte[] b, int off, int len) throws IOException {
                    try { res.write(Arrays.copyOfRange(b, off, off + len)); }
                    catch (Exception e) { throw new IOException(e); }
                }
                public void write(byte[] b) throws IOException { write(b, 0, b.length); }
            });
            return null;
        });

        // PUT /data/<T> - whole-row put (body is Row.toByteArray())
        Server.put("/data/:table", (req, res) -> {
            String table = req.params("table");
            try {
                Row r = Row.readFrom(new java.io.ByteArrayInputStream(req.bodyAsBytes()));
                if (r == null) { res.status(400, "Bad Request"); return "Bad Request"; }
                if (isPersistent(table)) {
                    writeToDisk(table, r);
                } else {
                    getMemTable(table).put(r.key(), r);
                }
                return "OK";
            } catch (Exception e) {
                res.status(500, "Internal Server Error");
                return "Error: " + e.getMessage();
            }
        });

        // PUT /rename/<T> - rename table
        Server.put("/rename/:table", (req, res) -> {
            String oldName = req.params("table");
            String newName = new String(req.bodyAsBytes());
            boolean oldExists = isPersistent(oldName) ? tableDir(oldName).exists() : memTables.containsKey(oldName);
            if (!oldExists) { res.status(404, "Not Found"); return "Not Found"; }
            boolean newExists = isPersistent(newName) ? tableDir(newName).exists() : memTables.containsKey(newName);
            if (newExists) { res.status(409, "Conflict"); return "Conflict"; }
            if (oldName.startsWith("pt-") && !newName.startsWith("pt-")) { res.status(400, "Bad Request"); return "Bad Request"; }
            if (isPersistent(oldName)) {
                tableDir(oldName).renameTo(tableDir(newName));
            } else {
                ConcurrentHashMap<String, Row> t = memTables.remove(oldName);
                if (t != null) memTables.put(newName, t);
            }
            return "OK";
        });

        // PUT /delete/<T> - delete table
        Server.put("/delete/:table", (req, res) -> {
            String table = req.params("table");
            if (isPersistent(table)) {
                File dir2 = tableDir(table);
                if (!dir2.exists()) { res.status(404, "Not Found"); return "Not Found"; }
                File[] files = dir2.listFiles();
                if (files != null) for (File f : files) f.delete();
                dir2.delete();
            } else {
                if (!memTables.containsKey(table)) { res.status(404, "Not Found"); return "Not Found"; }
                memTables.remove(table);
            }
            return "OK";
        });

        // GET /tables - list all tables
        Server.get("/tables", (req, res) -> {
            res.type("text/plain");
            StringBuilder sb = new StringBuilder();
            for (String name : allTableNames()) sb.append(name).append("\n");
            return sb.toString();
        });

        // GET /count/<T> - row count
        Server.get("/count/:table", (req, res) -> {
            String table = req.params("table");
            boolean exists = isPersistent(table) ? tableDir(table).exists() : memTables.containsKey(table);
            if (!exists) { res.status(404, "Not Found"); return "Not Found"; }
            return String.valueOf(countRows(table));
        });

        // GET / - list all tables
        Server.get("/", (req, res) -> {
            res.type("text/html");
            StringBuilder sb = new StringBuilder("<html><body><h1>KVS Worker: ").append(id).append("</h1>");
            sb.append("<table border='1'><tr><th>Table</th><th>Rows</th></tr>");
            for (String name : allTableNames()) {
                sb.append("<tr><td><a href='/view/").append(name).append("'>").append(name).append("</a></td><td>")
                  .append(countRows(name)).append("</td></tr>");
            }
            sb.append("</table></body></html>");
            return sb.toString();
        });

        // GET /view/<T> - table viewer with pagination
        Server.get("/view/:table", (req, res) -> {
            String table = req.params("table");
            res.type("text/html");
            String fromRow = req.queryParams("fromRow");
            List<Row> rows = getPageRows(table, fromRow, 10);
            String nextKey = getNextKey(table, fromRow, 10);

            // Collect all column names
            Set<String> cols = new TreeSet<>();
            for (Row r : rows) cols.addAll(r.columns());

            StringBuilder sb = new StringBuilder("<html><body><h1>Table: ").append(table).append("</h1>");
            sb.append("<table border='1'><tr><th>Key</th>");
            for (String col : cols) sb.append("<th>").append(col).append("</th>");
            sb.append("</tr>");
            for (Row r : rows) {
                sb.append("<tr><td>").append(r.key()).append("</td>");
                for (String col : cols) {
                    byte[] val = r.getBytes(col);
                    sb.append("<td>").append(val != null ? new String(val) : "").append("</td>");
                }
                sb.append("</tr>");
            }
            sb.append("</table>");
            if (nextKey != null) sb.append("<a href='/view/").append(table).append("?fromRow=").append(nextKey).append("'>Next</a>");
            sb.append("</body></html>");
            return sb.toString();
        });

        startPingThread(coordinatorAddr, id, port);
        logger.info("HW5 Worker started on port " + port);
    }

    private static List<Row> getPageRows(String table, String fromRow, int limit) throws IOException {
        List<Row> result = new ArrayList<>();
        if (isPersistent(table)) {
            File dir2 = tableDir(table);
            File[] files = dir2.listFiles();
            if (files == null) return result;
            List<File> sorted = new ArrayList<>(Arrays.asList(files));
            sorted.sort(Comparator.comparing(f -> KeyEncoder.decode(f.getName())));
            for (File f : sorted) {
                String key = KeyEncoder.decode(f.getName());
                if (fromRow != null && key.compareTo(fromRow) < 0) continue;
                if (result.size() >= limit) break;
                try (FileInputStream fis = new FileInputStream(f)) {
                    Row r = Row.readFrom(fis);
                    if (r != null) result.add(r);
                } catch (Exception e) { logger.error("Error: " + e); }
            }
        } else {
            ConcurrentHashMap<String, Row> t = memTables.get(table);
            if (t == null) return result;
            List<String> keys = new ArrayList<>(t.keySet());
            Collections.sort(keys);
            for (String key : keys) {
                if (fromRow != null && key.compareTo(fromRow) < 0) continue;
                if (result.size() >= limit) break;
                Row r = t.get(key);
                if (r != null) result.add(r);
            }
        }
        return result;
    }

    private static String getNextKey(String table, String fromRow, int limit) throws IOException {
        if (isPersistent(table)) {
            File dir2 = tableDir(table);
            File[] files = dir2.listFiles();
            if (files == null) return null;
            List<File> sorted = new ArrayList<>(Arrays.asList(files));
            sorted.sort(Comparator.comparing(f -> KeyEncoder.decode(f.getName())));
            int count = 0;
            for (File f : sorted) {
                String key = KeyEncoder.decode(f.getName());
                if (fromRow != null && key.compareTo(fromRow) < 0) continue;
                count++;
                if (count > limit) return key;
            }
        } else {
            ConcurrentHashMap<String, Row> t = memTables.get(table);
            if (t == null) return null;
            List<String> keys = new ArrayList<>(t.keySet());
            Collections.sort(keys);
            int count = 0;
            for (String key : keys) {
                if (fromRow != null && key.compareTo(fromRow) < 0) continue;
                count++;
                if (count > limit) return key;
            }
        }
        return null;
    }

    private static String randomId() {
        String chars = "abcdefghijklmnopqrstuvwxyz";
        StringBuilder sb = new StringBuilder(5);
        for (int i = 0; i < 5; i++) sb.append(chars.charAt(RAND.nextInt(chars.length())));
        return sb.toString();
    }
}
