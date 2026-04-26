package engine.flame;

import java.util.*;
import java.net.*;
import java.io.*;
import engine.kvs.*;
import engine.tools.*;

class FlameContextImpl implements FlameContext {
    private final String jarName;
    private final KVSClient kvs;
    private final StringBuilder outputBuffer = new StringBuilder();
    private static int tableCounter = 1;

    FlameContextImpl(String jarName) {
        this.jarName = jarName;
        this.kvs = Coordinator.kvs;
    }

    public KVSClient getKVS() { return kvs; }

    public void output(String s) { outputBuffer.append(s); }

    public String getOutput() {
        return outputBuffer.length() > 0 ? outputBuffer.toString() : "No output";
    }

    static synchronized String nextTable() {
        return "rdd_" + (tableCounter++);
    }

    String getJarName() { return jarName; }

    public FlameRDD parallelize(List<String> list) throws Exception {
        String table = nextTable();
        for (int i = 0; i < list.size(); i++) {
            kvs.put(table, String.format("%010d", i), "value", list.get(i));
        }
        return new FlameRDDImpl(table, this);
    }

    public FlameRDD fromTable(String tableName, RowToString lambda) throws Exception {
        byte[] lambdaBytes = Serializer.objectToByteArray(lambda);
        String outputTable = invokeOperation("/fromTable", tableName, lambdaBytes, null);
        return new FlameRDDImpl(outputTable, this);
    }

    String invokeOperation(String routePath, String inputTable, byte[] lambdaData, String extraParams) throws Exception {
        String outputTable = nextTable();

        Partitioner p = new Partitioner();
        int n = kvs.numWorkers();
        if (n == 1) {
            p.addKVSWorker(kvs.getWorkerAddress(0), null, null);
        } else {
            String firstId = kvs.getWorkerID(0);
            for (int i = 0; i < n - 1; i++) {
                p.addKVSWorker(kvs.getWorkerAddress(i), kvs.getWorkerID(i), kvs.getWorkerID(i + 1));
            }
            String lastAddr = kvs.getWorkerAddress(n - 1);
            String lastId = kvs.getWorkerID(n - 1);
            p.addKVSWorker(lastAddr, lastId, null);
            p.addKVSWorker(lastAddr, null, firstId);
        }

        Vector<String> flameWorkers = engine.generic.Coordinator.getWorkers();
        for (String w : flameWorkers) p.addFlameWorker(w);

        Vector<Partitioner.Partition> partitions = p.assignPartitions();
        if (partitions == null || partitions.isEmpty()) return outputTable;

        Thread[] threads = new Thread[partitions.size()];
        for (int i = 0; i < partitions.size(); i++) {
            final Partitioner.Partition part = partitions.get(i);
            final byte[] lambdaCopy = lambdaData;
            threads[i] = new Thread(() -> {
                try {
                    StringBuilder urlSb = new StringBuilder("http://")
                        .append(part.assignedFlameWorker).append(routePath).append("?")
                        .append("input=").append(URLEncoder.encode(inputTable, "UTF-8"))
                        .append("&output=").append(URLEncoder.encode(outputTable, "UTF-8"))
                        .append("&kvs=").append(URLEncoder.encode(kvs.getCoordinator(), "UTF-8"));
                    if (part.fromKey != null)
                        urlSb.append("&fromKey=").append(URLEncoder.encode(part.fromKey, "UTF-8"));
                    if (part.toKeyExclusive != null)
                        urlSb.append("&toKeyExclusive=").append(URLEncoder.encode(part.toKeyExclusive, "UTF-8"));
                    if (extraParams != null && !extraParams.isEmpty())
                        urlSb.append("&").append(extraParams);
                    HTTP.doRequest("POST", urlSb.toString(), lambdaCopy);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            threads[i].start();
        }

        for (Thread t : threads) t.join();
        return outputTable;
    }

    String invokeJoinOperation(String table1, String table2) throws Exception {
        String outputTable = nextTable();

        Partitioner p = new Partitioner();
        int n = kvs.numWorkers();
        if (n == 1) {
            p.addKVSWorker(kvs.getWorkerAddress(0), null, null);
        } else {
            String firstId = kvs.getWorkerID(0);
            for (int i = 0; i < n - 1; i++) {
                p.addKVSWorker(kvs.getWorkerAddress(i), kvs.getWorkerID(i), kvs.getWorkerID(i + 1));
            }
            String lastAddr = kvs.getWorkerAddress(n - 1);
            String lastId = kvs.getWorkerID(n - 1);
            p.addKVSWorker(lastAddr, lastId, null);
            p.addKVSWorker(lastAddr, null, firstId);
        }

        Vector<String> flameWorkers = engine.generic.Coordinator.getWorkers();
        for (String w : flameWorkers) p.addFlameWorker(w);

        Vector<Partitioner.Partition> partitions = p.assignPartitions();
        if (partitions == null || partitions.isEmpty()) return outputTable;

        Thread[] threads = new Thread[partitions.size()];
        for (int i = 0; i < partitions.size(); i++) {
            final Partitioner.Partition part = partitions.get(i);
            threads[i] = new Thread(() -> {
                try {
                    StringBuilder urlSb = new StringBuilder("http://")
                        .append(part.assignedFlameWorker).append("/rdd/join").append("?")
                        .append("input1=").append(URLEncoder.encode(table1, "UTF-8"))
                        .append("&input2=").append(URLEncoder.encode(table2, "UTF-8"))
                        .append("&output=").append(URLEncoder.encode(outputTable, "UTF-8"))
                        .append("&kvs=").append(URLEncoder.encode(kvs.getCoordinator(), "UTF-8"));
                    if (part.fromKey != null)
                        urlSb.append("&fromKey=").append(URLEncoder.encode(part.fromKey, "UTF-8"));
                    if (part.toKeyExclusive != null)
                        urlSb.append("&toKeyExclusive=").append(URLEncoder.encode(part.toKeyExclusive, "UTF-8"));
                    HTTP.doRequest("POST", urlSb.toString(), new byte[0]);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            threads[i].start();
        }

        for (Thread t : threads) t.join();
        return outputTable;
    }
}
