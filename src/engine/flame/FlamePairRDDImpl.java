package engine.flame;

import java.util.*;
import java.net.URLEncoder;
import engine.kvs.*;
import engine.tools.Serializer;

class FlamePairRDDImpl implements FlamePairRDD {
    private final String tableName;
    private final FlameContextImpl ctx;

    FlamePairRDDImpl(String tableName, FlameContextImpl ctx) {
        this.tableName = tableName;
        this.ctx = ctx;
    }

    public List<FlamePair> collect() throws Exception {
        KVSClient kvs = ctx.getKVS();
        List<FlamePair> result = new ArrayList<>();
        Iterator<Row> iter = kvs.scan(tableName);
        while (iter.hasNext()) {
            Row row = iter.next();
            for (String col : row.columns()) {
                byte[] val = row.getBytes(col);
                if (val != null) result.add(new FlamePair(row.key(), new String(val)));
            }
        }
        return result;
    }

    public void saveAsTable(String tableNameArg) throws Exception {
        ctx.getKVS().rename(tableName, tableNameArg);
    }

    public void destroy() throws Exception {
        ctx.getKVS().delete(tableName);
    }

    public FlamePairRDD foldByKey(String zeroElement, TwoStringsToString lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String extra = "zero=" + URLEncoder.encode(zeroElement, "UTF-8");
        String outputTable = ctx.invokeOperation("/rdd/foldByKey", tableName, lambdaBytes, extra);
        return new FlamePairRDDImpl(outputTable, ctx);
    }

    public FlameRDD flatMap(PairToStringIterable lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = ctx.invokeOperation("/rdd/pairFlatMap", tableName, lambdaBytes, null);
        return new FlameRDDImpl(outputTable, ctx);
    }

    public FlamePairRDD flatMapToPair(PairToPairIterable lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = ctx.invokeOperation("/rdd/pairFlatMapToPair", tableName, lambdaBytes, null);
        return new FlamePairRDDImpl(outputTable, ctx);
    }

    public FlamePairRDD join(FlamePairRDD other) throws Exception {
        String otherTable = ((FlamePairRDDImpl) other).tableName;
        String outputTable = ctx.invokeJoinOperation(tableName, otherTable);
        return new FlamePairRDDImpl(outputTable, ctx);
    }

    public FlamePairRDD cogroup(FlamePairRDD other) throws Exception { return null; }
}
