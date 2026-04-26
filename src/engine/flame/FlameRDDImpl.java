package engine.flame;

import java.util.*;
import engine.kvs.*;
import engine.tools.Serializer;

class FlameRDDImpl implements FlameRDD {
    private final String tableName;
    private final FlameContextImpl ctx;

    FlameRDDImpl(String tableName, FlameContextImpl ctx) {
        this.tableName = tableName;
        this.ctx = ctx;
    }

    public List<String> collect() throws Exception {
        KVSClient kvs = ctx.getKVS();
        List<String> result = new ArrayList<>();
        Iterator<Row> iter = kvs.scan(tableName);
        while (iter.hasNext()) {
            Row row = iter.next();
            byte[] val = row.getBytes("value");
            if (val != null) result.add(new String(val));
        }
        return result;
    }

    public int count() throws Exception {
        return ctx.getKVS().count(tableName);
    }

    public void saveAsTable(String tableNameArg) throws Exception {
        ctx.getKVS().rename(tableName, tableNameArg);
    }

    public void destroy() throws Exception {
        ctx.getKVS().delete(tableName);
    }

    public Vector<String> take(int num) throws Exception {
        Vector<String> result = new Vector<>();
        Iterator<Row> iter = ctx.getKVS().scan(tableName);
        while (iter.hasNext() && result.size() < num) {
            Row row = iter.next();
            byte[] val = row.getBytes("value");
            if (val != null) result.add(new String(val));
        }
        return result;
    }

    public String fold(String zeroElement, FlamePairRDD.TwoStringsToString lambda) throws Exception {
        String acc = zeroElement;
        Iterator<Row> iter = ctx.getKVS().scan(tableName);
        while (iter.hasNext()) {
            Row row = iter.next();
            byte[] val = row.getBytes("value");
            if (val != null) acc = lambda.op(acc, new String(val));
        }
        return acc;
    }

    public FlameRDD flatMap(StringToIterable lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = ctx.invokeOperation("/rdd/flatMap", tableName, lambdaBytes, null);
        return new FlameRDDImpl(outputTable, ctx);
    }

    public FlamePairRDD mapToPair(StringToPair lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = ctx.invokeOperation("/rdd/mapToPair", tableName, lambdaBytes, null);
        return new FlamePairRDDImpl(outputTable, ctx);
    }

    public FlamePairRDD flatMapToPair(StringToPairIterable lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = ctx.invokeOperation("/rdd/flatMapToPair", tableName, lambdaBytes, null);
        return new FlamePairRDDImpl(outputTable, ctx);
    }

    public FlameRDD distinct() throws Exception {
        byte[] lambdaBytes = new byte[0];
        String outputTable = ctx.invokeOperation("/rdd/distinct", tableName, lambdaBytes, null);
        return new FlameRDDImpl(outputTable, ctx);
    }

    public FlameRDD intersection(FlameRDD r) throws Exception { return null; }
    public FlameRDD sample(double f) throws Exception { return null; }
    public FlamePairRDD groupBy(StringToString lambda) throws Exception { return null; }
    public FlameRDD filter(StringToBoolean lambda) throws Exception { return null; }
    public FlameRDD mapPartitions(IteratorToIterator lambda) throws Exception { return null; }
}
