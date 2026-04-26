package engine.flame;

import engine.kvs.KVSClient;
import engine.kvs.Row;
import java.lang.reflect.Method;
import java.util.*;

/**
 * Runs a job class directly on this JVM against the KVS, bypassing the Flame
 * coordinator and workers entirely. Used for MODE=memory targets.
 *
 * Usage: DirectRunner <kvsAddr> <jobClass> [args...]
 */
public class DirectRunner {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: DirectRunner <kvsAddr> <jobClass> [args...]");
            System.exit(1);
        }
        String kvsAddr = args[0];
        String jobClass = args[1];
        String[] jobArgs = Arrays.copyOfRange(args, 2, args.length);

        KVSClient kvs = new KVSClient(kvsAddr);
        FlameContext ctx = new DirectContext(kvs);

        Class<?> cls = Class.forName(jobClass);
        Method run = cls.getMethod("run", FlameContext.class, String[].class);
        run.invoke(null, ctx, jobArgs);
    }

    private static class DirectContext implements FlameContext {
        private final KVSClient kvs;
        DirectContext(KVSClient kvs) { this.kvs = kvs; }

        @Override public KVSClient getKVS() { return kvs; }
        @Override public void output(String s) { System.out.println(s); }

        @Override
        public FlameRDD parallelize(List<String> list) {
            throw new UnsupportedOperationException("not supported in direct mode");
        }

        @Override
        public FlameRDD fromTable(String tableName, RowToString lambda) {
            throw new UnsupportedOperationException("not supported in direct mode");
        }
    }
}
