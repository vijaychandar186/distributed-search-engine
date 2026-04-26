package engine.flame;

import java.util.*;
import java.net.*;
import java.io.*;

import static engine.webserver.Server.*;
import engine.tools.Serializer;
import engine.kvs.*;
import engine.webserver.Request;

class Worker extends engine.generic.Worker {

	public static void main(String args[]) {
    if (args.length != 2) {
    	System.err.println("Syntax: Worker <port> <coordinatorIP:port>");
    	System.exit(1);
    }

    int port = Integer.parseInt(args[0]);
    String server = args[1];
	  startPingThread(server, ""+port, port);
    final File myJAR = new File("__worker"+port+"-current.jar");

  	port(port);

    post("/useJAR", (request, response) -> {
      FileOutputStream fos = new FileOutputStream(myJAR);
      fos.write(request.bodyAsBytes());
      fos.close();
      return "OK";
    });

    post("/rdd/flatMap", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlameRDD.StringToIterable lambda = (FlameRDD.StringToIterable)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      int idx = 0;
      while (iter.hasNext()) {
        Row row = iter.next();
        byte[] val = row.getBytes("value");
        if (val == null) continue;
        Iterable<String> results = lambda.op(new String(val));
        if (results != null)
          for (String s : results)
            kvs.put(outputTable, row.key() + "_" + String.format("%06d", idx++), "value", s);
      }
      return "OK";
    });

    post("/rdd/mapToPair", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlameRDD.StringToPair lambda = (FlameRDD.StringToPair)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      while (iter.hasNext()) {
        Row row = iter.next();
        byte[] val = row.getBytes("value");
        if (val == null) continue;
        FlamePair pair = lambda.op(new String(val));
        if (pair != null) kvs.put(outputTable, pair._1(), row.key(), pair._2());
      }
      return "OK";
    });

    post("/rdd/flatMapToPair", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlameRDD.StringToPairIterable lambda = (FlameRDD.StringToPairIterable)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      int idx = 0;
      while (iter.hasNext()) {
        Row row = iter.next();
        byte[] val = row.getBytes("value");
        if (val == null) continue;
        Iterable<FlamePair> results = lambda.op(new String(val));
        if (results != null)
          for (FlamePair pair : results)
            if (pair != null)
              kvs.put(outputTable, pair._1(), row.key() + "_" + String.format("%06d", idx++), pair._2());
      }
      return "OK";
    });

    post("/rdd/foldByKey", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      String zero = request.queryParams("zero");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlamePairRDD.TwoStringsToString lambda = (FlamePairRDD.TwoStringsToString)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      while (iter.hasNext()) {
        Row row = iter.next();
        String acc = zero;
        for (String col : row.columns()) {
          byte[] val = row.getBytes(col);
          if (val != null) acc = lambda.op(acc, new String(val));
        }
        kvs.put(outputTable, row.key(), "value", acc);
      }
      return "OK";
    });

    post("/rdd/distinct", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      while (iter.hasNext()) {
        Row row = iter.next();
        byte[] val = row.getBytes("value");
        if (val != null) {
          String s = new String(val);
          kvs.put(outputTable, s, "value", s);
        }
      }
      return "OK";
    });

    post("/rdd/pairFlatMap", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlamePairRDD.PairToStringIterable lambda = (FlamePairRDD.PairToStringIterable)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      int idx = 0;
      while (iter.hasNext()) {
        Row row = iter.next();
        for (String col : row.columns()) {
          byte[] val = row.getBytes(col);
          if (val == null) continue;
          FlamePair pair = new FlamePair(row.key(), new String(val));
          Iterable<String> results = lambda.op(pair);
          if (results != null)
            for (String s : results)
              kvs.put(outputTable, row.key() + "_" + col + "_" + String.format("%06d", idx++), "value", s);
        }
      }
      return "OK";
    });

    post("/rdd/pairFlatMapToPair", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlamePairRDD.PairToPairIterable lambda = (FlamePairRDD.PairToPairIterable)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      int idx = 0;
      while (iter.hasNext()) {
        Row row = iter.next();
        for (String col : row.columns()) {
          byte[] val = row.getBytes(col);
          if (val == null) continue;
          FlamePair pair = new FlamePair(row.key(), new String(val));
          Iterable<FlamePair> results = lambda.op(pair);
          if (results != null)
            for (FlamePair out : results)
              if (out != null)
                kvs.put(outputTable, out._1(), row.key() + "_" + col + "_" + String.format("%06d", idx++), out._2());
        }
      }
      return "OK";
    });

    post("/rdd/join", (request, response) -> {
      String table1 = request.queryParams("input1");
      String table2 = request.queryParams("input2");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      Iterator<Row> iter = kvs.scan(table1, fromKey, toKey);
      while (iter.hasNext()) {
        Row row1 = iter.next();
        String rowKey = row1.key();
        Row row2 = kvs.getRow(table2, rowKey);
        if (row2 == null) continue;
        for (String col1 : row1.columns()) {
          byte[] v1 = row1.getBytes(col1);
          if (v1 == null) continue;
          for (String col2 : row2.columns()) {
            byte[] v2 = row2.getBytes(col2);
            if (v2 == null) continue;
            kvs.put(outputTable, rowKey, col1 + "_" + col2, new String(v1) + "," + new String(v2));
          }
        }
      }
      return "OK";
    });

    post("/fromTable", (request, response) -> {
      String inputTable = request.queryParams("input");
      String outputTable = request.queryParams("output");
      String kvsCoord = request.queryParams("kvs");
      String fromKey = request.queryParams("fromKey");
      String toKey = request.queryParams("toKeyExclusive");
      KVSClient kvs = new KVSClient(kvsCoord);
      FlameContext.RowToString lambda = (FlameContext.RowToString)
          Serializer.byteArrayToObject(request.bodyAsBytes(), myJAR);
      Iterator<Row> iter = kvs.scan(inputTable, fromKey, toKey);
      int idx = 0;
      while (iter.hasNext()) {
        Row row = iter.next();
        String result = lambda.op(row);
        if (result != null)
          kvs.put(outputTable, row.key() + "_" + String.format("%06d", idx++), "value", result);
      }
      return "OK";
    });

	}
}
